// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_item` implementation for the Cassandra backend.

use crate::cassandra_util::PolicySession as _;
use extenddb_core::expression::{self, Expr, ExpressionMaps, UpdateAction};
use extenddb_core::types::{Item, KeyType, TableKeyInfo};
use extenddb_core::validation;
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{parse_sk, pk_to_text, sk_column};

use super::ddl::data_table_name;
use super::delete_item::{ttl_claim_backoff, ttl_claim_window_ms};
use super::{json_to_item, query_with_pk_sk};
use crate::CassandraEngine;
use crate::cassandra_util::{Stmt, batch};
use crate::stream_util::stream_record_statement;

// 400 KB limit from DynamoDB specification
const MAX_ITEM_SIZE_BYTES: usize = 400 * 1024;

/// Maximum OCC retry attempts before giving up.
const OCC_MAX_RETRIES: u32 = 40;
/// The probe budget of a lost-answer check after the first send: at most 5
/// resends of the statement, and serial reads of the row on the same budget.
/// The sleeps between probes add up to at most 1.55 s, so a dropped
/// connection can reconnect. Each send and read can also wait for the
/// node's own timeout.
const COMMIT_CHECK_PROBES: u32 = 6;

/// Sleep before probe `probe` (from 1) of a lost-answer check.
async fn commit_check_backoff(probe: u32) {
    tokio::time::sleep(std::time::Duration::from_millis(
        50u64 << probe.saturating_sub(1),
    ))
    .await;
}

/// The error a test hook gives an `occ_write` send whose answer it drops.
fn lost_answer_from_test_hook() -> cdrs_tokio::error::Error {
    cdrs_tokio::error::Error::Timeout("answer dropped by a test hook".to_owned())
}

/// Sleep before the retry after zero-based attempt `attempt`, and return the
/// window in milliseconds that the sleep is below. All three retry sites of
/// `update_item_impl` and the retry loops of PutItem and DeleteItem sleep
/// through this function, so the windows cannot drift apart. UpdateItem keeps
/// its own, larger attempt count.
///
/// The window was 2 ms doubling to 16 ms and added up to 286 ms over all
/// retries. Then some of 50 concurrent `ADD` calls on one item used every
/// attempt when five servers shared one Cassandra node (144 of 100,000 calls
/// in the runs of #878). The windows of `ttl_claim_window_ms` add up to
/// 8,956 ms over the 40 sleeps.
///
/// A test that armed `record_update_item_sleeps` for `account_id` gets the
/// window recorded and no sleep.
pub(crate) async fn occ_backoff(account_id: &str, attempt: u32) -> u64 {
    let window_ms = ttl_claim_window_ms(attempt);
    if !crate::test_hooks::update_item_sleep_skipped(account_id, window_ms) {
        ttl_claim_backoff(attempt).await;
    }
    window_ms
}

impl CassandraEngine {
    /// Implementation of `DataEngine::update_item`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn update_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<(Option<Item>, Option<Item>), StorageError> {
        let data_keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = data_table_name(&key_info.table_id);

        let pk_name = &key_info.key_schema[0].attribute_name;
        let pk_value = key
            .get(pk_name)
            .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
        let pk_text = pk_to_text(pk_value)?;

        let catalog_keyspace = self.catalog_keyspace();
        // Both are catalog reads with no data dependency; overlap them.
        let (indexes, ttl_config) = futures::try_join!(
            super::index::fetch_indexes_for_table(
                &key_info.table_id,
                &self.session,
                &catalog_keyspace,
            ),
            self.ttl_config_for_table(&key_info.account_id, &key_info.table_name),
        )?;
        // Read live, once per write call (not per OCC attempt), and only
        // when some GSI follows the system setting.
        let sys_delay = self.system_index_delay(&indexes).await;
        // Resolve sort key once — used in every iteration of the OCC loop.
        let (sk_opt, sk_col_opt) = if let Some(sk_elem) = key_info
            .key_schema
            .iter()
            .find(|k| k.key_type == KeyType::Range)
        {
            let sk_name = &sk_elem.attribute_name;
            let sk_value = key
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk_type = key_info
                .attribute_definitions
                .iter()
                .find(|ad| ad.attribute_name == *sk_name)
                .ok_or_else(|| StorageError::Internal("sort key type not found".to_owned()))?
                .attribute_type;
            (Some(parse_sk(sk_value, sk_type)?), Some(sk_column(sk_type)))
        } else {
            (None, None)
        };

        for attempt in 0..=OCC_MAX_RETRIES {
            // --- READ ---
            let read = self
                .occ_read(
                    &data_keyspace,
                    &ddb_table,
                    &pk_text,
                    sk_opt.as_ref(),
                    sk_col_opt,
                    ttl_config.is_some(),
                )
                .await;
            let (old_json, version) = match read {
                Ok(read) => read, // Another owner holds the row. On a TTL-enabled table that is
                // transient, so treat it like a lost OCC race and re-read.
                Err(StorageError::TransactionConflict(message)) => {
                    if attempt == OCC_MAX_RETRIES {
                        return Err(StorageError::TransactionConflict(message));
                    }
                    occ_backoff(&key_info.account_id, attempt).await;
                    continue;
                }
                Err(error) => return Err(error),
            };

            let item_existed = old_json.is_some();
            let mut item = old_json.clone().unwrap_or_else(|| key.clone());

            // Evaluate condition
            let condition_item = if item_existed {
                &item
            } else {
                &std::collections::BTreeMap::new()
            };
            match super::check_condition(condition, condition_item, maps) {
                Ok(()) => {}
                Err(StorageError::ConditionFailed(_)) => {
                    return Err(StorageError::ConditionFailed(if item_existed {
                        Some(item)
                    } else {
                        None
                    }));
                }
                Err(e) => return Err(e),
            }

            let old_item = if return_old && item_existed {
                Some(item.clone())
            } else {
                None
            };
            let pre_mutation_item = if item_existed
                && (!indexes.is_empty() || stream.is_some() || ttl_config.is_some())
            {
                Some(item.clone())
            } else {
                None
            };

            // Apply update actions
            expression::apply_update_validated(actions, &mut item, maps, &[], &[])
                .map_err(|e| StorageError::Validation(e.to_string()))?;
            validation::validate_item_size(&item, MAX_ITEM_SIZE_BYTES)
                .map_err(|e| StorageError::Validation(e.to_string()))?;
            // Secondary-index keys on the written item, once the condition has
            // passed and the statement is applied. Literal operands were
            // checked by the engine ahead of the condition; what remains here
            // is a value computed from the existing item (an attribute
            // reference, the fallback of if_not_exists) of the wrong type, and
            // a key left empty. Without this the value reaches the index row
            // write and the malformed row breaks later writes to the same item.
            if !indexes.is_empty() {
                let idx_refs = super::index::index_key_refs(&indexes);
                validation::validate_index_key_types_after_update(
                    &item,
                    &idx_refs,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| StorageError::Validation(e.to_string()))?;
                validation::validate_index_key_not_empty(
                    &item,
                    &idx_refs,
                    validation::SecondaryIndexEmptyContext::UpdateExpression,
                )
                .map_err(|e| StorageError::Validation(e.to_string()))?;
            }

            // REMOVE and DELETE on a key that holds no item change nothing: the
            // service writes no item and emits no stream record (issue #478).
            // The actions were still applied above so that their validation
            // errors surface the same way as on an existing item.
            if !item_existed && expression::removes_only(actions) {
                return Ok((None, None));
            }

            let new_item = if return_new { Some(item.clone()) } else { None };

            let item_json =
                serde_json::to_value(&item).map_err(|e| StorageError::Internal(e.to_string()))?;
            let item_json_str = item_json.to_string();

            let ttl_claim = if ttl_config.is_some() {
                let claim_result =
                    if crate::test_hooks::update_item_claim_lost(&key_info.account_id) {
                        Err(StorageError::TransactionConflict(
                            "Item is being modified by a concurrent operation".to_owned(),
                        ))
                    } else {
                        self.acquire_ttl_mutation_claim(key_info, key, pre_mutation_item.as_ref())
                            .await
                    };
                match claim_result {
                    Ok(claim) => claim,
                    // Losing the claim is the same class of event as losing the
                    // OCC race: the image moved, so re-read and rebuild rather
                    // than failing the caller's write.
                    Err(StorageError::TransactionConflict(_)) => {
                        if attempt < OCC_MAX_RETRIES {
                            occ_backoff(&key_info.account_id, attempt).await;
                        }
                        continue;
                    }
                    Err(error) => return Err(error),
                }
            } else {
                None
            };
            let mutation_timestamp = ttl_claim.map(|_| {
                chrono::Utc::now().timestamp_micros()
                    + crate::test_hooks::update_item_timestamp_lead_micros(&key_info.account_id)
            });

            // --- WRITE (with OCC or TTL-claim guard) ---
            let write_result = if crate::test_hooks::update_item_write_lost(&key_info.account_id) {
                Ok(false)
            } else {
                self.occ_write(
                    &data_keyspace,
                    &ddb_table,
                    &pk_text,
                    sk_opt.as_ref(),
                    sk_col_opt,
                    &item_json_str,
                    version,
                    item_existed,
                    &indexes,
                    key_info,
                    pre_mutation_item.as_ref(),
                    &item,
                    sys_delay,
                    stream,
                    ttl_config.as_ref().map(|config| config.attribute.as_str()),
                    ttl_config.as_ref().map(|config| config.generation),
                    ttl_claim,
                    mutation_timestamp,
                )
                .await
            };
            // The batch leaves the claim in place (`occ_write`), so the request
            // releases it through Paxos before it answers, whether the write
            // landed or not.
            self.release_taken_ttl_claim(key_info, key, ttl_claim).await;
            let applied = write_result?;

            if applied {
                return Ok((old_item, new_item));
            }

            // Lost the race — back off and retry.
            if attempt < OCC_MAX_RETRIES {
                occ_backoff(&key_info.account_id, attempt).await;
            }
        }

        Err(StorageError::TransactionConflict(
            "update_item: too many concurrent writers on this item".to_owned(),
        ))
    }

    /// Read `item_data`, `version`, and `prepared_txn_id` for OCC.
    ///
    /// Returns `(existing_item, version)`. A null `version` column (rows written
    /// before the OCC protocol was enforced) is treated as `0`.
    ///
    /// Returns `TransactionConflict` if `prepared_txn_id` is set.
    async fn occ_read(
        &self,
        data_keyspace: &str,
        ddb_table: &str,
        pk_text: &str,
        sk: Option<&extenddb_storage::util::SortKeyValue>,
        sk_col: Option<&'static str>,
        ttl_enabled: bool,
    ) -> Result<(Option<Item>, Option<i64>), StorageError> {
        use cdrs_tokio::types::IntoRustByName as _;

        let row_opt = if let (Some(sk), Some(sk_col)) = (sk, sk_col) {
            let q = format!(
                "SELECT item_data, version, prepared_txn_id FROM {data_keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ?"
            );
            let result = query_with_pk_sk(&self.session, &q, Stmt::Read, pk_text, sk).await?;
            result
                .response_body()
                .map_err(|e| StorageError::Internal(format!("occ_read response_body: {e}")))?
                .into_rows()
                .unwrap_or_default()
                .into_iter()
                .next()
        } else {
            let q = format!(
                "SELECT item_data, version, prepared_txn_id FROM {data_keyspace}.{ddb_table} WHERE pk = ?"
            );
            crate::cassandra_util::query_optional(
                &self.session,
                &q,
                cdrs_tokio::query_values!(pk_text),
                "occ_read",
            )
            .await?
        };

        let Some(row) = row_opt else {
            return Ok((None, None));
        };

        let prepared_txn_id: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        if prepared_txn_id.is_some() {
            return Err(super::delete_item::concurrent_owner_error(ttl_enabled));
        }

        // Static partition metadata can produce a physical row with no logical item.
        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        let version: Option<i64> = row.get_by_name("version").ok().flatten();

        Ok((item_data.map(json_to_item).transpose()?, version))
    }

    /// Run the base-row lightweight transaction of `occ_write`, and return
    /// whether it applied.
    ///
    /// A lost answer leaves the write unknown: it may have committed, and a
    /// statement still on its way can commit after any read of the row. When
    /// the fence is a stored version, the same statement is sent again. Its
    /// Paxos round completes or supersedes the first one, and a resend that
    /// applies is this write's only commit. A refused resend is this write's
    /// commit when a serial read finds this write's version, if that version
    /// is unique to it (`next_unique_row_version`), and its image. When the
    /// row still holds the fenced version, a transaction or a TTL claim
    /// holds the row and refused the resend, so it is sent again on the same
    /// budget.
    ///
    /// A create, or a row with no version, is not sent again: a delete would
    /// match its fence again, and the resend would create the item a second
    /// time. Only the serial read decides it.
    ///
    /// Any other outcome fails the call, and the update does not run again.
    /// The write can still be stored after that answer, and a client that
    /// sends the call again then applies it twice. This happens when the
    /// first statement committed, or a statement whose answer was lost
    /// commits later, and the check could not tell: another write changed
    /// the row before the read, the read failed, every resend lost its
    /// answer, the write was a create or the row had no version, a
    /// transaction or a TTL claim held the row until the budget was spent,
    /// or the version is not unique.
    ///
    /// Another write with the same version and image makes this write answer
    /// as committed when it did not run (see `next_unique_row_version`).
    #[allow(clippy::too_many_arguments)]
    async fn run_occ_lwt(
        &self,
        account_id: &str,
        cql: &str,
        values: cdrs_tokio::query::QueryValues,
        data_keyspace: &str,
        ddb_table: &str,
        pk_text: &str,
        sk: Option<&extenddb_storage::util::SortKeyValue>,
        sk_col: Option<&'static str>,
        item_json_str: &str,
        (next_version, version_is_unique): (i64, bool),
        fenced_version: Option<i64>,
    ) -> Result<bool, StorageError> {
        use crate::test_hooks::ProgressWriteFault;
        use cdrs_tokio::types::IntoRustByName as _;

        let unknown = || {
            StorageError::Internal("occ_write lwt: outcome unknown after a lost answer".to_owned())
        };
        let mut probe = 0;
        let mut late_send = false;
        loop {
            if probe > 0 {
                commit_check_backoff(probe).await;
            }
            let fault = crate::test_hooks::occ_write_fault(account_id);
            let answer = match fault {
                Some(ProgressWriteFault::Lost) => Err(lost_answer_from_test_hook()),
                Some(ProgressWriteFault::Late) => {
                    late_send = true;
                    Err(lost_answer_from_test_hook())
                }
                _ => {
                    let answer = self.session.run(Stmt::Lwt, cql, values.clone()).await;
                    if late_send && probe > 0 {
                        late_send = false;
                        let _ = self.session.run(Stmt::Lwt, cql, values.clone()).await;
                    }
                    if fault.is_some() && answer.is_ok() {
                        Err(lost_answer_from_test_hook())
                    } else {
                        answer
                    }
                }
            };
            let refused = match answer {
                Ok(result) => {
                    let applied = crate::cassandra_util::lwt_applied(&result)?;
                    if applied || probe == 0 {
                        return Ok(applied);
                    }
                    true
                }
                // A resend may also meet the pool still reconnecting.
                Err(e) if probe > 0 || crate::cassandra_util::lwt_outcome_unknown(&e) => {
                    tracing::warn!("occ_write lost the answer of its version check: {e}");
                    if probe == 0 {
                        crate::test_hooks::after_occ_write_lost_answer(account_id).await;
                    }
                    false
                }
                Err(e) => return Err(StorageError::Internal(format!("occ_write lwt: {e}"))),
            };
            probe += 1;
            if fenced_version.is_some() && !refused {
                if probe >= COMMIT_CHECK_PROBES {
                    return Err(unknown());
                }
                continue;
            }

            // The same fault (a dropped connection) can break the read too, so
            // it retries on the same budget to let the pool reconnect. The
            // write may have committed, so a failed read answers an internal
            // error and not a transient one that BatchWriteItem sends again.
            let row = loop {
                let read = match crate::test_hooks::read_after_write_error(data_keyspace) {
                    Some(error) => Err(error),
                    None => {
                        super::select_by_pk_at(
                            &self.session,
                            data_keyspace,
                            ddb_table,
                            "version, item_data",
                            pk_text,
                            sk,
                            sk_col,
                            Stmt::SerialRead,
                        )
                        .await
                    }
                };
                match read {
                    Ok(row) => break row,
                    Err(e) if probe < COMMIT_CHECK_PROBES => {
                        tracing::warn!("occ_write commit check read failed: {e}");
                        commit_check_backoff(probe).await;
                        probe += 1;
                    }
                    Err(e) => return Err(crate::cassandra_util::written(e)),
                }
            };
            if late_send {
                late_send = false;
                let _ = self.session.run(Stmt::Lwt, cql, values.clone()).await;
            }
            let stored_version: Option<i64> = row
                .as_ref()
                .and_then(|r| r.get_by_name("version").ok().flatten());
            let stored_item: Option<String> = row
                .as_ref()
                .and_then(|r| r.get_by_name("item_data").ok().flatten());
            if version_is_unique
                && stored_version == Some(next_version)
                && stored_item.as_deref() == Some(item_json_str)
            {
                return Ok(true);
            }
            if fenced_version.is_none()
                || stored_version != fenced_version
                || probe >= COMMIT_CHECK_PROBES
            {
                return Err(unknown());
            }
            crate::test_hooks::after_occ_write_lost_answer(account_id).await;
        }
    }

    /// Attempt the OCC write. Returns `true` if `[applied]`, `false` on lost race.
    ///
    /// Uses `IF version = ? AND prepared_txn_id = null` for existing items, or
    /// `IF item_data = null AND prepared_txn_id = null` for logical creation.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn occ_write(
        &self,
        data_keyspace: &str,
        ddb_table: &str,
        pk_text: &str,
        sk: Option<&extenddb_storage::util::SortKeyValue>,
        sk_col: Option<&'static str>,
        item_json_str: &str,
        version: Option<i64>,
        item_existed: bool,
        indexes: &[super::index::IndexMeta],
        key_info: &TableKeyInfo,
        pre_mutation_item: Option<&Item>,
        new_item: &Item,
        sys_delay: u64,
        stream: Option<&StreamCapture>,
        ttl_attribute: Option<&str>,
        ttl_generation: Option<uuid::Uuid>,
        ttl_claim: Option<uuid::Uuid>,
        mutation_timestamp: Option<i64>,
    ) -> Result<bool, StorageError> {
        let (stream_stmt, stream_unstored) = stream
            .and_then(|cap| {
                stream_record_statement(
                    data_keyspace,
                    &key_info.table_id,
                    key_info,
                    pre_mutation_item,
                    Some(new_item),
                    cap,
                    &self.hlc,
                    self.stream_retention_seconds,
                )
            })
            .unzip();

        // The version this write stores, and the write timestamp of the index
        // rows it produces (see `data::version`). On the claimed path the clock
        // reading is the mutation timestamp pinned right after the claim. On
        // the unclaimed path the version also tells this write from another
        // writer of this process after a lost answer (`run_occ_lwt`).
        let (next_version, version_is_unique) = match mutation_timestamp {
            Some(timestamp) => (
                super::version::next_row_version_at(version, timestamp)?,
                false,
            ),
            None => super::version::next_unique_row_version(version)?,
        };

        // Build the LWT statement used when no TTL claim owns the existing row.
        let (lwt_cql, lwt_qv) = if item_existed {
            if let (Some(sk), Some(sk_col)) = (sk, sk_col) {
                let cql = format!(
                    "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                     WHERE pk = ? AND {sk_col} = ? \
                     IF version = ? AND prepared_txn_id = null"
                );
                let vals = vec![
                    item_json_str.into(),
                    next_version.into(),
                    cdrs_tokio::types::value::Value::from(pk_text),
                    super::index::sk_to_value(sk),
                    super::version::fence_value(version),
                ];
                (cql, cdrs_tokio::query::QueryValues::SimpleValues(vals))
            } else {
                let cql = format!(
                    "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                     WHERE pk = ? IF version = ? AND prepared_txn_id = null"
                );
                let vals = vec![
                    item_json_str.into(),
                    next_version.into(),
                    cdrs_tokio::types::value::Value::from(pk_text),
                    super::version::fence_value(version),
                ];
                (cql, cdrs_tokio::query::QueryValues::SimpleValues(vals))
            }
        } else if let (Some(sk), Some(sk_col)) = (sk, sk_col) {
            let cql = format!(
                "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                 WHERE pk = ? AND {sk_col} = ? \
                 IF item_data = null AND prepared_txn_id = null"
            );
            let vals = vec![
                item_json_str.into(),
                next_version.into(),
                cdrs_tokio::types::value::Value::from(pk_text),
                super::index::sk_to_value(sk),
            ];
            (cql, cdrs_tokio::query::QueryValues::SimpleValues(vals))
        } else {
            let cql = format!(
                "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                 WHERE pk = ? IF item_data = null AND prepared_txn_id = null"
            );
            let vals = vec![
                item_json_str.into(),
                next_version.into(),
                cdrs_tokio::types::value::Value::from(pk_text),
            ];
            (cql, cdrs_tokio::query::QueryValues::SimpleValues(vals))
        };

        if ttl_claim.is_none() {
            // Preserve f997485's Paxos linearization for ordinary writes.
            let applied = self
                .run_occ_lwt(
                    &key_info.account_id,
                    &lwt_cql,
                    lwt_qv,
                    data_keyspace,
                    ddb_table,
                    pk_text,
                    sk,
                    sk_col,
                    item_json_str,
                    (next_version, version_is_unique),
                    version.filter(|_| item_existed),
                )
                .await?;
            if !applied {
                return Ok(false);
            }
            if indexes.is_empty() && stream_stmt.is_none() {
                return Ok(true);
            }
        }

        // Cassandra cannot mix an LWT with non-LWT statements in one batch. For a
        // claimed row, the exact claim is the fence and the base write joins this
        // LOGGED BATCH at the pinned mutation timestamp, so a request that
        // resumes after its claim expired lands below any owner that committed
        // in the meantime. The batch leaves the claim columns alone: Cassandra
        // stamps a Paxos write at millisecond precision, so a null this batch
        // wrote at the microsecond application clock could sit above the next
        // writer's claim and hide it, and two writers then hold the row (#1541).
        // The caller releases the claim through Paxos once the batch is in.
        // For an unclaimed row, the LWT above commits first and this batch
        // durably records all secondary effects and reconciliation work. Its
        // index statements carry the version that LWT stored, so index rows
        // resolve in base-row commit order, and its queue rows and stream
        // record keep Cassandra's timestamp (`data::version`).
        let mut batch = batch();
        if let Some(timestamp) = mutation_timestamp {
            batch = batch.with_timestamp(timestamp);
            crate::test_hooks::after_ttl_claim(&key_info.account_id).await;
        }
        let index_stamp = mutation_timestamp.is_none().then_some(next_version);

        if ttl_claim.is_some() {
            let (update_cql, update_qv) = if let (Some(sk), Some(sk_col)) = (sk, sk_col) {
                let cql = format!(
                    "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                     WHERE pk = ? AND {sk_col} = ?"
                );
                let vals = vec![
                    item_json_str.into(),
                    next_version.into(),
                    cdrs_tokio::types::value::Value::from(pk_text),
                    super::index::sk_to_value(sk),
                ];
                (cql, cdrs_tokio::query::QueryValues::SimpleValues(vals))
            } else {
                let cql = format!(
                    "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                     WHERE pk = ?"
                );
                let vals = vec![
                    item_json_str.into(),
                    next_version.into(),
                    cdrs_tokio::types::value::Value::from(pk_text),
                ];
                (cql, cdrs_tokio::query::QueryValues::SimpleValues(vals))
            };
            batch = batch.add_query(update_cql, update_qv);
        }

        if !indexes.is_empty() {
            super::index::sync_indexes_at(
                &mut batch,
                data_keyspace,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                indexes,
                pre_mutation_item,
                Some(new_item),
                sys_delay,
                index_stamp,
            )?;
        }

        let async_enqueued = if indexes.is_empty() {
            0
        } else {
            super::index::enqueue_async_indexes(
                &self.session,
                &mut batch,
                data_keyspace,
                key_info,
                indexes,
                pre_mutation_item,
                Some(new_item),
                sys_delay,
                next_version,
            )
            .await?
        };

        if let (Some(_), Some(attribute)) = (ttl_claim, ttl_attribute) {
            super::ttl::add_ttl_reconciliation_mutation(
                &mut batch,
                data_keyspace,
                key_info,
                attribute,
                new_item,
            )?;
        }

        if let (Some(attribute), Some(generation)) = (ttl_attribute, ttl_generation) {
            super::ttl::add_ttl_queue_mutations(
                &mut batch,
                data_keyspace,
                key_info,
                attribute,
                generation,
                pre_mutation_item,
                Some(new_item),
            )?;
        }

        if let Some(stmt) = stream_stmt {
            batch = batch.add_query(stmt, cdrs_tokio::query::QueryValues::SimpleValues(vec![]));
        }

        let built = batch
            .build()
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        crate::stream_util::run_record_batches(
            &self.session,
            vec![built],
            stream_unstored,
            &key_info.account_id,
        )
        .await
        .map_err(|error| StorageError::Internal(format!("occ_write batch: {error}")))?;

        if async_enqueued > 0 {
            self.gsi_queue.notify_workers();
        }

        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::OCC_MAX_RETRIES;
    use crate::data::delete_item::ttl_claim_window_ms;

    #[test]
    fn window_starts_at_4_ms_and_stops_at_256_ms() {
        assert_eq!(ttl_claim_window_ms(0), 4);
        assert_eq!(ttl_claim_window_ms(6), 256);
        assert_eq!(ttl_claim_window_ms(OCC_MAX_RETRIES), 256);
    }

    /// The loop sleeps after each lost attempt but the last, each sleep below
    /// its window. With the old 16 ms cap the windows added up to 286 ms, and
    /// some of 50 concurrent `ADD` calls on one item used every attempt in
    /// the five-server runs.
    #[test]
    fn retry_windows_add_up_to_8956_ms() {
        let windows: u64 = (0..OCC_MAX_RETRIES).map(ttl_claim_window_ms).sum();
        assert_eq!(windows, 8_956);
    }
}
