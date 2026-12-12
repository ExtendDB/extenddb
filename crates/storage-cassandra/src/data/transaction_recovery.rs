// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What the recovery worker does to a ledger entry before it commits or
//! rolls it back: take the entry over from its send, and leave out the
//! operations on tables that no longer exist. Also what a send does when the
//! worker took its entry over, and the logged delete of a resolved entry.

use extenddb_core::types::TableKeyInfo;
use extenddb_storage::error::StorageError;
use uuid::Uuid;

use crate::CassandraEngine;
use crate::cassandra_util::{get_column, query_rows, system_read};
use crate::data::transaction_ledger::{LedgerEntry, LedgerOp, TransactionState};
use extenddb_storage::TransactWriteOp;

impl CassandraEngine {
    /// Read the ledger entry `txn_id` and take it over from its send. A
    /// PREPARING entry moves to CANCELLING in a conditional write, so its
    /// send, whose move to COMMITTING is conditioned on PREPARING, can no
    /// longer commit: the worker then rolls back a transaction no one else
    /// will finish, and releases its token. An entry already COMMITTING or
    /// CANCELLING is resolved as it stands. `None` when the entry is gone.
    ///
    /// A move that does not apply means the send or another recovery pass
    /// moved the entry on, or deleted it, after the first read. No write
    /// returns an entry to PREPARING, so the second read finds it past
    /// PREPARING, or gone. A second read that still finds PREPARING answers
    /// `Transient` rather than rolling back an entry the worker did not
    /// take over; no write reaches it today, so no test drives it.
    pub(super) async fn claim_ledger_entry(
        &self,
        keyspace: &str,
        txn_id: Uuid,
    ) -> Result<Option<LedgerEntry>, StorageError> {
        let Some(mut entry) = self.read_ledger_entry(keyspace, txn_id).await? else {
            return Ok(None);
        };
        if TransactionState::from_str(&entry.state) != Some(TransactionState::Preparing) {
            return Ok(Some(entry));
        }
        if let Some(account_id) = self.account_of_keyspace(keyspace) {
            crate::test_hooks::transact_token::before_ledger_claim(account_id).await;
        }
        if self
            .transition_ledger_state(
                keyspace,
                txn_id,
                TransactionState::Preparing,
                TransactionState::Cancelling,
            )
            .await?
        {
            TransactionState::Cancelling
                .as_str()
                .clone_into(&mut entry.state);
            return Ok(Some(entry));
        }
        let entry = self.read_ledger_entry(keyspace, txn_id).await?;
        if entry
            .as_ref()
            .and_then(|entry| TransactionState::from_str(&entry.state))
            == Some(TransactionState::Preparing)
        {
            return Err(StorageError::Transient(format!(
                "ledger entry {txn_id} is still PREPARING after a claim that did not apply"
            )));
        }
        Ok(entry)
    }

    /// The operations of `ops` whose table still exists, for a commit. The
    /// commit steps read the table's catalog row, so an operation on a table
    /// whose key schema no longer reads back has nothing left to commit:
    /// recovery leaves it out and resolves the rest of the entry, and its
    /// token.
    pub(super) async fn ops_on_live_tables(
        &self,
        ops: Vec<LedgerOp>,
    ) -> Result<Vec<LedgerOp>, StorageError> {
        let mut live = Vec::with_capacity(ops.len());
        for op in ops {
            if self.table_exists_by_id(&op.table_id).await? {
                live.push(op);
            } else {
                tracing::info!(
                    "transaction recovery: table {} is gone; its operation is skipped",
                    op.table_id
                );
            }
        }
        Ok(live)
    }

    /// The operations of `ops` whose data table still exists in `keyspace`,
    /// for a rollback. A rollback reads no catalog row: it clears the marker
    /// of the operation on the data table, whatever the table's status, so
    /// the key is writable again. Only an operation whose data table was
    /// dropped has nothing left to roll back; recovery leaves it out and
    /// resolves the rest of the entry, and its token.
    pub(super) async fn ops_with_data_tables(
        &self,
        keyspace: &str,
        ops: Vec<LedgerOp>,
    ) -> Result<Vec<LedgerOp>, StorageError> {
        let mut live = Vec::with_capacity(ops.len());
        for op in ops {
            let table = crate::data::ddl::data_table_name(&op.table_id);
            let rows = system_read::<StorageError>(
                &self.session,
                "SELECT table_name FROM system_schema.tables \
                 WHERE keyspace_name = ? AND table_name = ?",
                cdrs_tokio::query_values!(keyspace, table.as_str()),
                "transaction recovery data table",
            )
            .await?;
            if rows.is_empty() {
                tracing::info!(
                    "transaction recovery: data table of {} is gone; its rollback is skipped",
                    op.table_id
                );
            } else {
                live.push(op);
            }
        }
        Ok(live)
    }

    /// Whether the table `table_id` has a catalog row whose key schema
    /// reads back, as the recovery steps read it.
    async fn table_exists_by_id(&self, table_id: &str) -> Result<bool, StorageError> {
        match self.table_key_info_by_id(table_id).await {
            Ok(Some(_)) => Ok(true),
            Ok(None) | Err(StorageError::TableNotFound(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// The key info of the table `table_id`, for the recovery steps, whose
    /// ledger records table ids rather than names. `None` when the catalog
    /// has no row for the id, or when the row its name reads back holds
    /// another table id (the table was deleted and created again under the
    /// same name between the two reads); the errors of
    /// [`Self::fetch_table_key_info`] otherwise.
    pub(crate) async fn table_key_info_by_id(
        &self,
        table_id: &str,
    ) -> Result<Option<TableKeyInfo>, StorageError> {
        let rows = query_rows::<StorageError>(
            &self.session,
            &format!(
                "SELECT account_id, table_name FROM {}.tables WHERE table_id = ?",
                self.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(table_id),
            "table_key_info_by_id",
        )
        .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let account_id: String = get_column(row, "account_id", "table_key_info_by_id")?;
        let table_name: String = get_column(row, "table_name", "table_key_info_by_id")?;
        crate::test_hooks::transact_token::before_table_key_info(&account_id).await;
        let key_info = self.fetch_table_key_info(&account_id, &table_name).await?;
        Ok((key_info.table_id == table_id).then_some(key_info))
    }

    /// The answer of a send that may not commit: the recovery worker took its
    /// ledger entry over, or its token row expired or was released before
    /// the send pinned it. The send clears the markers it planted, leaves the
    /// entry and the token to the worker, and answers `Transient`, which the
    /// engine answers as 503 and the SDKs retry. The retry runs once the
    /// token is free.
    pub(super) async fn stand_down(
        &self,
        ops: &[TransactWriteOp<'_>],
        txn_id: Uuid,
    ) -> StorageError {
        for op in ops {
            if let Err(e) = self.rollback_single_operation(op, txn_id).await {
                tracing::warn!("transact_write: marker of txn {txn_id} left to recovery: {e}");
            }
        }
        StorageError::Transient(format!(
            "transaction {txn_id} lost its ledger entry or its token before it committed"
        ))
    }

    /// Delete a ledger entry whose transaction has resolved, logging a
    /// failure: the recovery worker deletes an entry left behind.
    pub(super) async fn delete_ledger_entry_logged(&self, account_keyspace: &str, txn_id: Uuid) {
        if let Err(e) = self.delete_ledger_entry(account_keyspace, txn_id).await {
            tracing::warn!("transact_write: ledger entry {txn_id} left: {e}");
        }
    }
}
