// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The write timestamp of a claimed put's or update's batch on a TTL table.
//!
//! A put or update on a TTL table takes the row's claim with a lightweight
//! transaction and then writes the item's cells in a logged batch. A
//! TransactWriteItems PREPARE and COMMIT, the claims and releases, and every
//! write to a table without TTL are lightweight transactions too.
//! Cassandra stamps the cells of a lightweight transaction with its Paxos
//! ballot, and the ballots of one partition increase in the order the
//! transactions ran, whatever the coordinators' clocks read.
//!
//! The batch used to carry a reading of the ExtendDB host's clock. A host
//! clock ahead of the coordinator's put the batch above a transaction that
//! committed after it, and a host clock behind put it below a transaction
//! that committed before it: the later write answered 200, and a read
//! returned the earlier one (#1832, #1633). The batch now carries the ballot
//! of its own claim, read back as the claim cell's write time. Every write
//! the row held before the claim ran sits below that ballot, and every
//! lightweight transaction after it sits above, so the batch lands between
//! them.
//!
//! A claimed delete deletes the cells at the later of their write times and
//! its own claim's ballot (`delete_item`), so a put that stalled past its
//! claim, and lands at that claim's ballot, stays below the delete's
//! tombstones, and every later write lands above them.
//!
//! The item's `version` and the index rows the batch writes keep the host
//! clock reading (`data::version`). Index rows are ordered by version, which
//! a transaction's commit also derives from the host clock, so moving them to
//! the ballot would put them below index rows a transaction wrote from a host
//! whose clock leads the coordinator's.

use cdrs_tokio::types::IntoRustByName as _;
use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, parse_sk, sk_column, sk_info};

use crate::CassandraEngine;

/// The two times a claimed write uses.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ClaimedTimes {
    /// The write timestamp of the batch: the ballot of the write's claim, in
    /// microseconds since the epoch.
    pub(crate) batch: i64,
    /// The host clock reading the write takes after its claim, the clock of
    /// its `version` and of its index rows.
    pub(crate) clock: i64,
}

/// The ExtendDB host's clock in microseconds, shifted by the test hook's lead
/// for `account_id`.
pub(crate) fn host_clock(account_id: &str) -> i64 {
    super::version::now_micros() + crate::test_hooks::update_item_timestamp_lead_micros(account_id)
}

impl CassandraEngine {
    /// The times of the write that holds `claim` on `key`'s row, read right
    /// after the claim applied. `None` when the write holds no claim.
    ///
    /// # Errors
    /// [`StorageError::TransactionConflict`], after releasing the claim, when
    /// the row no longer holds `claim`, as when it expired and another writer
    /// claimed the row; the caller's retry loop reads the row again. A failed
    /// read releases the claim and returns its error.
    pub(crate) async fn claimed_times(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        claim: Option<uuid::Uuid>,
    ) -> Result<Option<ClaimedTimes>, StorageError> {
        let Some(claim) = claim else {
            return Ok(None);
        };
        let clock = host_clock(&key_info.account_id);
        crate::test_hooks::claim_clock::before_claim_read(&key_info.account_id).await;
        match self.claim_write_time(key_info, key, claim).await {
            Ok(Some(batch)) => Ok(Some(ClaimedTimes { batch, clock })),
            Ok(None) => {
                self.release_ttl_mutation_claim(key_info, key, Some(claim))
                    .await;
                Err(StorageError::TransactionConflict(
                    "the TTL claim was lost before the write".to_owned(),
                ))
            }
            Err(error) => {
                self.release_ttl_mutation_claim(key_info, key, Some(claim))
                    .await;
                Err(error)
            }
        }
    }

    /// The write time of the row's claim cell when the row holds `claim`. The
    /// claim committed at `LOCAL_QUORUM`, so a read at `LOCAL_QUORUM` sees it.
    async fn claim_write_time(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        claim: uuid::Uuid,
    ) -> Result<Option<i64>, StorageError> {
        if crate::test_hooks::claim_clock::claim_read_fails(&key_info.account_id) {
            return Err(StorageError::Internal(
                "claim write time: failed by a test hook".to_owned(),
            ));
        }
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = super::ddl::data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let columns = "prepared_txn_id, WRITETIME(prepared_txn_id) AS claim_at";
        let row = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            let query = format!(
                "SELECT {columns} FROM {keyspace}.{table} WHERE pk = ? AND {} = ?",
                sk_column(sk_type)
            );
            crate::cassandra_util::query_optional(
                &self.session,
                &query,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                    super::index::sk_to_value(&sk),
                ]),
                "claim write time",
            )
            .await?
        } else {
            let query = format!("SELECT {columns} FROM {keyspace}.{table} WHERE pk = ?");
            crate::cassandra_util::query_optional(
                &self.session,
                &query,
                cdrs_tokio::query_values!(pk.as_str()),
                "claim write time",
            )
            .await?
        };
        let Some(row) = row else {
            return Ok(None);
        };
        let owner: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        let claim_at: Option<i64> = row.get_by_name("claim_at").ok().flatten();
        Ok(claim_at.filter(|_| owner == Some(claim)))
    }
}
