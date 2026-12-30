// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `put_item` and `get_item` implementations for the Cassandra backend.

use crate::cassandra_util::PolicySession as _;
use cdrs_tokio::types::IntoRustByName;
use extenddb_core::expression::{Expr, ExpressionMaps};
use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, parse_sk, pk_to_text, sk_column, sk_info};

use super::ddl::data_table_name;
use super::rows::PLANTED_COLUMNS;
use super::update_item::OccWrite;
use super::{json_to_item, query_with_pk_sk};
use crate::CassandraEngine;
use crate::cassandra_util::Stmt;
use crate::stream_util::stream_record_statement;

/// The conflict an attempt answers when another writer changed the item
/// between its read and its write. A put whose last attempt loses this way
/// answers `Transient` (HTTP 503, which the SDKs retry), never
/// `TransactionConflictException`, which the service gives a single write
/// only while a transaction holds the item. The service commits every
/// unconditional put that races another on the same key, so the 503 is still
/// a divergence (#802).
const LOST_RACE: &str = "put_item lost its version check";

/// The conflict an attempt answers when an owner (a transaction, a TTL claim
/// or a large delete's hold) took the row between its read and its write. It
/// is retried like a lost race, and a put whose last attempt meets it answers
/// `TransactionConflictException`, as it did before #802.
const HELD: &str = "put_item met a hold on the item";

/// What a conditional insert found: its answer, the old image being always
/// absent, or a large delete's hold on the key, which the caller retries.
enum Inserted {
    Done(Option<Item>),
    DeleteHold(uuid::Uuid),
}

impl CassandraEngine {
    /// Implementation of `DataEngine::put_item`.
    ///
    /// On a TTL-enabled table the base-row claim can be lost to a concurrent
    /// writer. That is ordinary contention, not a client error, so the whole
    /// read-claim-commit sequence is retried against a freshly read image
    /// before the conflict is surfaced.
    pub(crate) async fn put_item_impl(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<Option<Item>, StorageError> {
        use super::delete_item::TTL_CLAIM_MAX_RETRIES;

        // The system delay, read at most once for all attempts.
        let sys_delay_read = tokio::sync::OnceCell::new();
        for attempt in 0..=TTL_CLAIM_MAX_RETRIES {
            match self
                .put_item_impl_inner(
                    key_info,
                    item.clone(),
                    return_old,
                    condition,
                    maps,
                    stream,
                    &sys_delay_read,
                )
                .await
            {
                // An answer the attempt marked final, a conflict included.
                Ok(answer) => return answer,
                Err(StorageError::TransactionConflict(message))
                    if attempt == TTL_CLAIM_MAX_RETRIES =>
                {
                    if message == LOST_RACE {
                        return Err(StorageError::Transient(format!(
                            "{LOST_RACE} in {} attempts",
                            TTL_CLAIM_MAX_RETRIES + 1
                        )));
                    }
                    return Err(StorageError::TransactionConflict(message));
                }
                // A lost OCC race (another writer committed between our read and
                // write) surfaces as TransactionConflict from the inner call, for
                // both conditional and unconditional puts. Retry against the new
                // version: the inner call re-reads the current item and
                // re-evaluates any condition against it. After exhausting retries,
                // a lost race answers Transient (`LOST_RACE`) and any other
                // conflict answers TransactionConflict. A genuine condition
                // failure is returned as ConditionFailed *before* the write and
                // is not retried.
                Err(StorageError::TransactionConflict(_)) => {
                    super::update_item::occ_backoff(&key_info.account_id, attempt).await;
                }
                Err(other) => return Err(other),
            }
        }
        unreachable!("loop returns on the final attempt")
    }

    /// The write a store-backed restore makes for one backup item, at the
    /// write timestamp `stamp` (microseconds since the epoch, the domain of
    /// `version`): the base row and every GSI and LSI row of the item in
    /// logged batches carrying `USING TIMESTAMP stamp`, with no lightweight
    /// transaction and no read before it. A CREATING restore target has no
    /// writer but its restore job, whose writes are idempotent upserts of the
    /// backup's items, so the put path's version fence has nothing to
    /// serialize against; what the timestamp buys is the fence the restore
    /// needs instead (`restore_engine`'s module doc): the store-backed job
    /// reads `stamp` before it checks its claim, so a batch it lands late,
    /// after a takeover, carries a timestamp below every write and delete the
    /// successor made, and Cassandra keeps the later cell. `version` is set to
    /// `stamp`, so a later ordinary write's `next_row_version` is above it and
    /// its index rows resolve in order (`data::version`). `indexes` are the
    /// target's, read once per data file by the caller, each with its
    /// propagation delay zeroed so every GSI is written in the batch as LSIs
    /// always are. The legacy copy (`backup_engine`) writes each item through
    /// this too, with the indexes read once per copy and one `stamp` for the
    /// whole copy, read before its first claim check and its first write: a
    /// legacy restore is never resumed, so its stamp only has to sort below
    /// the writes made through the ACTIVE target.
    pub(crate) async fn put_restored_item_at(
        &self,
        key_info: &TableKeyInfo,
        indexes: &[super::index::IndexMeta],
        item: &Item,
        stamp: i64,
    ) -> Result<(), StorageError> {
        let data_keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(item, &key_info.key_schema)?;
        let item_text = serde_json::to_value(item)
            .map_err(|e| StorageError::Internal(e.to_string()))?
            .to_string();
        if !indexes.is_empty() {
            extenddb_core::validation::validate_index_keys(
                item,
                &super::index::index_key_refs(indexes),
                &key_info.attribute_definitions,
            )
            .map_err(|e| StorageError::Validation(e.to_string()))?;
        }
        let (cql, values) = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk_value = item
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);
            (
                format!(
                    "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                     WHERE pk = ? AND {sk_col} = ?"
                ),
                vec![
                    item_text.into(),
                    stamp.into(),
                    cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                    super::index::sk_to_value(&sk),
                ],
            )
        } else {
            (
                format!(
                    "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? WHERE pk = ?"
                ),
                vec![
                    item_text.into(),
                    stamp.into(),
                    cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                ],
            )
        };
        // Every batch carries the timestamp, so the index statements pass none
        // of their own (Cassandra refuses a batch with both). A large item's
        // rows run as several batches, base row first (`data::write_batches`).
        // A failure between two leaves the item without some index rows, and
        // the job fails with the error; a resumed or repeated job writes the
        // item again.
        let mut units = super::write_batches::Units::default();
        units.push(cql, cdrs_tokio::query::QueryValues::SimpleValues(values));
        units.push_index_rows(
            &data_keyspace,
            &key_info.key_schema,
            &key_info.attribute_definitions,
            indexes,
            None,
            Some(item),
            0,
            None,
        )?;
        self.run_units(
            &data_keyspace,
            units,
            Some(stamp),
            "put_restored_item_at batch",
        )
        .await
    }

    /// One attempt of `put_item_impl`. An `Err` answer is retried by the loop
    /// when it is a `TransactionConflict`; an `Ok` answer is sent as it is.
    #[allow(clippy::too_many_arguments)]
    async fn put_item_impl_inner(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
        sys_delay_read: &tokio::sync::OnceCell<u64>,
    ) -> Result<Result<Option<Item>, StorageError>, StorageError> {
        let data_keyspace = self.account_keyspace(&key_info.account_id);
        let catalog_keyspace = self.catalog_keyspace();
        let ddb_table = data_table_name(&key_info.table_id);

        let pk_text = composite_pk_to_text(&item, &key_info.key_schema)?;

        let item_json =
            serde_json::to_value(&item).map_err(|e| StorageError::Internal(e.to_string()))?;
        let item_text = item_json.to_string();

        // Fetch indexes for GSI/LSI updates
        // Both are catalog reads with no data dependency; overlap them.
        let (indexes, ttl_config) = futures::try_join!(
            super::index::fetch_indexes_for_table(
                &key_info.table_id,
                &self.session,
                &catalog_keyspace,
            ),
            self.ttl_config_for_table(&key_info.account_id, &key_info.table_name),
        )?;

        // Validate index key types and emptiness before any write work.
        if !indexes.is_empty() {
            extenddb_core::validation::validate_index_keys(
                &item,
                &super::index::index_key_refs(&indexes),
                &key_info.attribute_definitions,
            )
            .map_err(|e| StorageError::Validation(e.to_string()))?;
        }
        // Read live, once per write call however often it retries, and only
        // when some GSI follows the system setting.
        let sys_delay = self.system_index_delay_once(&indexes, sys_delay_read).await;

        // Always use read-then-write path to check prepared_txn_id for transaction safety.
        // This ensures non-transactional writes cannot corrupt in-flight transactions.
        //
        // Exception: attribute_not_exists(<key>) maps directly to a null-aware LWT,
        // which is atomic without a prior read.

        // Collect key attribute names for attribute_not_exists detection.
        let key_attr_names: Vec<&str> = key_info
            .key_schema
            .iter()
            .map(|k| k.attribute_name.as_str())
            .collect();

        let key_not_exists_condition =
            is_attribute_not_exists_key(condition, &key_attr_names, maps);
        // Its answer is final: the conditional insert either applied or found
        // the key taken, and a key a transaction holds answers a conflict at
        // once, as the service does. A large delete's hold is as short-lived
        // as a TTL claim and the service holds nothing for a DeleteItem, so the
        // loop retries it as it does for the other writers.
        if key_not_exists_condition && ttl_config.is_none() {
            let inserted = self
                .put_item_if_not_exists(
                    key_info,
                    item,
                    stream,
                    &data_keyspace,
                    &ddb_table,
                    &pk_text,
                    &item_text,
                    &indexes,
                    sys_delay,
                )
                .await;
            return match inserted {
                Ok(Inserted::Done(old)) => Ok(Ok(old)),
                Ok(Inserted::DeleteHold(owner)) => {
                    Err(super::delete_item::concurrent_owner_error(false, owner))
                }
                Err(error) => Ok(Err(error)),
            };
        }

        if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            // Table has sort key
            let sk_value = item
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);

            // Read old item including version and prepared_txn_id for OCC fence.
            let select_query = format!(
                "SELECT item_data, version, prepared_txn_id FROM {data_keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ?"
            );

            let old_result = query_with_pk_sk(
                &self.session,
                &select_query,
                Stmt::Read,
                pk_text.as_ref(),
                &sk,
            )
            .await?;

            let body = old_result
                .response_body()
                .map_err(|e| StorageError::Internal(format!("Parse response: {e}")))?;

            let (old_item_opt, version, has_prepared_txn) = if let Some(rows) = body.into_rows() {
                if let Some(row) = rows.into_iter().next() {
                    let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
                    let version: Option<i64> = row.get_by_name("version").ok().flatten();
                    let prepared_txn_id: Option<uuid::Uuid> =
                        row.get_by_name("prepared_txn_id").ok().flatten();
                    (
                        item_data.map(json_to_item).transpose()?,
                        version,
                        prepared_txn_id,
                    )
                } else {
                    (None, None, None)
                }
            } else {
                (None, None, None)
            };

            // Reject if item is part of an in-flight transaction
            if let Some(owner) = has_prepared_txn {
                return Err(super::delete_item::concurrent_owner_error(
                    ttl_config.is_some(),
                    owner,
                ));
            }

            // Evaluate condition against existing item (or empty if doesn't exist)
            let condition_item = if let Some(ref existing) = old_item_opt {
                existing
            } else {
                &std::collections::BTreeMap::new()
            };
            match super::check_condition(condition, condition_item, maps) {
                Ok(()) => {}
                Err(StorageError::ConditionFailed(_)) => {
                    return Err(StorageError::ConditionFailed(old_item_opt));
                }
                Err(e) => return Err(e),
            }

            let item_existed = old_item_opt.is_some();

            let ttl_claim = if ttl_config.is_some() {
                match self
                    .acquire_ttl_mutation_claim(key_info, &item, old_item_opt.as_ref())
                    .await
                {
                    Ok(claim) => claim,
                    Err(StorageError::TransactionConflict(_)) if key_not_exists_condition => {
                        return Err(StorageError::ConditionFailed(old_item_opt));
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

            let write_result = if crate::test_hooks::update_item_write_lost(&key_info.account_id) {
                Ok(OccWrite::LostRace)
            } else {
                crate::test_hooks::before_put_write(&key_info.account_id).await;
                self.occ_write(
                    &data_keyspace,
                    &ddb_table,
                    pk_text.as_ref(),
                    Some(&sk),
                    Some(sk_col),
                    &item_text,
                    version,
                    item_existed,
                    &indexes,
                    key_info,
                    old_item_opt.as_ref(),
                    &item,
                    sys_delay,
                    stream,
                    ttl_config.as_ref().map(|c| c.attribute.as_str()),
                    ttl_config.as_ref().map(|c| c.generation),
                    ttl_claim,
                    mutation_timestamp,
                )
                .await
            };
            // Released once the batches answered, as in `update_item_impl`.
            self.release_taken_ttl_claim(key_info, &item, ttl_claim)
                .await;
            match write_result? {
                OccWrite::Applied => {}
                // Lost OCC race — another writer changed the item between our read
                // and write. This is NOT a condition failure: re-read and retry via
                // the outer loop, which re-evaluates any condition against the new
                // current item.
                OccWrite::LostRace => {
                    return Err(StorageError::TransactionConflict(LOST_RACE.to_owned()));
                }
                OccWrite::Held => {
                    return Err(StorageError::TransactionConflict(HELD.to_owned()));
                }
            }

            Ok(Ok(if return_old { old_item_opt } else { None }))
        } else {
            // PK-only table (no sort key)

            // Read old item including version and prepared_txn_id for OCC fence.
            let select_query = format!(
                "SELECT item_data, version, prepared_txn_id FROM {data_keyspace}.{ddb_table} WHERE pk = ?"
            );

            let row = crate::cassandra_util::query_optional(
                &self.session,
                &select_query,
                cdrs_tokio::query_values!(pk_text.as_ref() as &str),
                "put_item read",
            )
            .await?;

            let (old_item_opt, version, has_prepared_txn) = if let Some(row) = row {
                let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
                let version: Option<i64> = row.get_by_name("version").ok().flatten();
                let prepared_txn_id: Option<uuid::Uuid> =
                    row.get_by_name("prepared_txn_id").ok().flatten();
                (
                    item_data.map(json_to_item).transpose()?,
                    version,
                    prepared_txn_id,
                )
            } else {
                (None, None, None)
            };

            // Reject if item is part of an in-flight transaction
            if let Some(owner) = has_prepared_txn {
                return Err(super::delete_item::concurrent_owner_error(
                    ttl_config.is_some(),
                    owner,
                ));
            }

            // Evaluate condition
            let condition_item = if let Some(ref existing) = old_item_opt {
                existing
            } else {
                &std::collections::BTreeMap::new()
            };
            match super::check_condition(condition, condition_item, maps) {
                Ok(()) => {}
                Err(StorageError::ConditionFailed(_)) => {
                    return Err(StorageError::ConditionFailed(old_item_opt));
                }
                Err(e) => return Err(e),
            }

            let item_existed = old_item_opt.is_some();

            let ttl_claim = if ttl_config.is_some() {
                match self
                    .acquire_ttl_mutation_claim(key_info, &item, old_item_opt.as_ref())
                    .await
                {
                    Ok(claim) => claim,
                    Err(StorageError::TransactionConflict(_)) if key_not_exists_condition => {
                        return Err(StorageError::ConditionFailed(old_item_opt));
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

            let write_result = if crate::test_hooks::update_item_write_lost(&key_info.account_id) {
                Ok(OccWrite::LostRace)
            } else {
                crate::test_hooks::before_put_write(&key_info.account_id).await;
                self.occ_write(
                    &data_keyspace,
                    &ddb_table,
                    pk_text.as_ref(),
                    None,
                    None,
                    &item_text,
                    version,
                    item_existed,
                    &indexes,
                    key_info,
                    old_item_opt.as_ref(),
                    &item,
                    sys_delay,
                    stream,
                    ttl_config.as_ref().map(|c| c.attribute.as_str()),
                    ttl_config.as_ref().map(|c| c.generation),
                    ttl_claim,
                    mutation_timestamp,
                )
                .await
            };
            // Released once the batches answered, as in `update_item_impl`.
            self.release_taken_ttl_claim(key_info, &item, ttl_claim)
                .await;
            match write_result? {
                OccWrite::Applied => {}
                // Lost OCC race — another writer changed the item between our read
                // and write. This is NOT a condition failure: re-read and retry via
                // the outer loop, which re-evaluates any condition against the new
                // current item.
                OccWrite::LostRace => {
                    return Err(StorageError::TransactionConflict(LOST_RACE.to_owned()));
                }
                OccWrite::Held => {
                    return Err(StorageError::TransactionConflict(HELD.to_owned()));
                }
            }

            Ok(Ok(if return_old { old_item_opt } else { None }))
        }
    }

    /// Atomic `put_item` for the `attribute_not_exists(<key>)` condition.
    ///
    /// Uses a null-aware LWT so both a physically absent row and a metadata-only
    /// row are treated as logically absent. Returns `ConditionFailed` if another
    /// writer creates the item first.
    #[allow(clippy::too_many_arguments)]
    /// Insert an item only if its key does not exist.
    ///
    /// Reached only when TTL is disabled: a TTL-enabled table cannot use this
    /// fast path, because absence has to be established by the exact base-row
    /// claim instead of by `IF NOT EXISTS`. There is therefore no TTL queue or
    /// reconciliation work to do here.
    async fn put_item_if_not_exists(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        stream: Option<&StreamCapture>,
        data_keyspace: &str,
        ddb_table: &str,
        pk_text: &str,
        item_text: &str,
        indexes: &[super::index::IndexMeta],
        sys_delay: u64,
    ) -> Result<Inserted, StorageError> {
        use cdrs_tokio::types::IntoRustByName as _;

        // A fresh row: its version is the clock, and the index rows written
        // below carry it as their write timestamp (see `data::version`).
        let version = super::version::next_row_version(None)?;

        let (insert_cql, insert_qv) = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk_value = item
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);
            let cql = format!(
                "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                 WHERE pk = ? AND {sk_col} = ? \
                 IF item_data = null AND prepared_txn_id = null"
            );
            let qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
                item_text.into(),
                version.into(),
                cdrs_tokio::types::value::Value::from(pk_text),
                super::index::sk_to_value(&sk),
            ]);
            (cql, qv)
        } else {
            let cql = format!(
                "UPDATE {data_keyspace}.{ddb_table} SET item_data = ?, version = ? \
                 WHERE pk = ? IF item_data = null AND prepared_txn_id = null"
            );
            let qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
                item_text.into(),
                version.into(),
                cdrs_tokio::types::value::Value::from(pk_text),
            ]);
            (cql, qv)
        };

        let result = self
            .session
            .run(Stmt::Lwt, &insert_cql, insert_qv)
            .await
            .map_err(|e| StorageError::Internal(format!("put_item_if_not_exists: {e}")))?;

        let body = result
            .response_body()
            .map_err(|e| StorageError::Internal(format!("put_item_if_not_exists: {e}")))?;

        let rows = body.into_rows().unwrap_or_default();
        let row = rows.into_iter().next();

        let applied: bool = row
            .as_ref()
            .and_then(|r| r.get_r_by_name("[applied]").ok())
            .unwrap_or(true);

        if !applied {
            // The LWT response includes the existing row's item_data and
            // prepared_txn_id. A row under a transaction's marker is a key a
            // transaction holds, and its item is not this request's old image.
            // The service answers TransactionConflictException "Transaction is
            // ongoing for the item" there (measured 2026-12-10).
            let owner: Option<uuid::Uuid> = row.as_ref().and_then(|r| {
                use cdrs_tokio::types::IntoRustByName as _;
                r.get_by_name("prepared_txn_id").ok().flatten()
            });
            // A large delete's hold is not a transaction (`delete_item::is_delete_hold`).
            if let Some(owner) = owner.filter(|owner| super::delete_item::is_delete_hold(*owner)) {
                return Ok(Inserted::DeleteHold(owner));
            }
            if owner.is_some() {
                let reason = extenddb_core::types::CancellationReason::transaction_conflict();
                return Err(StorageError::TransactionConflict(
                    reason.message.unwrap_or_default(),
                ));
            }
            let existing = row
                .as_ref()
                .and_then(|r| {
                    use cdrs_tokio::types::IntoRustByName as _;
                    r.get_r_by_name("item_data").ok()
                })
                .and_then(|s: String| json_to_item(s).ok());
            return Err(StorageError::ConditionFailed(existing));
        }

        // The LWT linearizes the insert. Persist every secondary effect and a
        // durable TTL reconciliation outbox entry in the following LOGGED BATCH.
        let (stream_stmt, stream_unstored) = stream
            .and_then(|cap| {
                stream_record_statement(
                    data_keyspace,
                    &key_info.table_id,
                    key_info,
                    None,
                    Some(&item),
                    cap,
                    &self.hlc,
                    self.stream_retention_seconds,
                )
            })
            .unzip();
        if indexes.is_empty() && stream_stmt.is_none() {
            return Ok(Inserted::Done(None));
        }
        // The index statements carry the version; the queue rows and the
        // stream record keep Cassandra's timestamp (`data::version`). The
        // effects run in the order `occ_write` gives them.
        let (units, async_enqueued) = self
            .write_effect_units(
                data_keyspace,
                key_info,
                indexes,
                None,
                &item,
                sys_delay,
                Some(version),
                version,
                None,
                stream_stmt.zip(stream_unstored),
            )
            .await?;
        self.run_units(data_keyspace, units, None, "put_item_if_not_exists batch")
            .await?;

        if async_enqueued > 0 {
            self.gsi_queue.notify_workers();
        }
        // The old image is absent: the item did not exist.
        Ok(Inserted::Done(None))
    }

    /// Read an item at `LOCAL_QUORUM` for a TTL decision.
    ///
    /// The expiration worker and the reconciliation outbox both treat `None`
    /// as authoritative and act on it destructively: they retire queue work,
    /// or drop an outbox row. All TTL writes commit at `LOCAL_QUORUM`, so a
    /// `LOCAL_QUORUM` read intersects them and cannot miss a committed item.
    pub(crate) async fn get_item_quorum(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> Result<Option<Item>, StorageError> {
        let data_keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema)?;

        let (query, values) = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk_value = key
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);
            (
                format!(
                    "SELECT item_data FROM {data_keyspace}.{ddb_table} \
                     WHERE pk = ? AND {sk_col} = ?"
                ),
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                    super::index::sk_to_value(&sk),
                ]),
            )
        } else {
            (
                format!("SELECT item_data FROM {data_keyspace}.{ddb_table} WHERE pk = ?"),
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                ]),
            )
        };

        let rows =
            crate::cassandra_util::query_rows(&self.session, &query, values, "get_item_quorum")
                .await?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        item_data.map(json_to_item).transpose()
    }

    /// Implementation of `DataEngine::get_item`, at `LOCAL_QUORUM`. A row under
    /// a transaction's marker reads as `marked_rows` says.
    pub(crate) async fn get_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> Result<Option<Item>, StorageError> {
        let data_keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = data_table_name(&key_info.table_id);

        let pk_name = &key_info.key_schema[0].attribute_name;
        let pk_value = key
            .get(pk_name)
            .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
        let pk_text = pk_to_text(pk_value)?;

        if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            // Table has sort key
            let sk_value = key
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);

            let query = format!(
                "SELECT item_data, {PLANTED_COLUMNS} FROM {data_keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ?"
            );

            let result =
                query_with_pk_sk(&self.session, &query, Stmt::Read, pk_text.as_ref(), &sk).await?;

            let body = result
                .response_body()
                .map_err(|e| StorageError::Internal(format!("Parse response: {e}")))?;

            if let Some(rows) = body.into_rows()
                && let Some(row) = rows.into_iter().next()
            {
                return Ok(
                    match super::marked_rows::MarkedRows::new(self)
                        .read(key_info, &row)
                        .await?
                    {
                        super::marked_rows::RowRead::Item(item) => Some(item),
                        _ => None,
                    },
                );
            }

            Ok(None)
        } else {
            // PK-only table
            let query = format!(
                "SELECT item_data, {PLANTED_COLUMNS} FROM {data_keyspace}.{ddb_table} WHERE pk = ?"
            );

            let result = super::run(
                &self.session,
                &query,
                Stmt::Read,
                cdrs_tokio::query_values!(pk_text.as_ref() as &str),
            )
            .await?;

            let body = result
                .response_body()
                .map_err(|e| StorageError::Internal(format!("Parse response: {e}")))?;

            if let Some(rows) = body.into_rows()
                && let Some(row) = rows.into_iter().next()
            {
                return Ok(
                    match super::marked_rows::MarkedRows::new(self)
                        .read(key_info, &row)
                        .await?
                    {
                        super::marked_rows::RowRead::Item(item) => Some(item),
                        _ => None,
                    },
                );
            }

            Ok(None)
        }
    }
}

/// Returns `true` if `condition` is exactly `attribute_not_exists(<key_attr>)` where
/// `<key_attr>` resolves to one of the names in `key_attr_names` after applying
/// expression name substitutions from `maps`.
///
/// This is the only condition we map directly to a null-aware LWT without a
/// prior read.
pub(crate) fn is_attribute_not_exists_key(
    condition: Option<&Expr>,
    key_attr_names: &[&str],
    maps: &ExpressionMaps,
) -> bool {
    let Some(Expr::Function { name, args }) = condition else {
        return false;
    };
    if name != "attribute_not_exists" || args.len() != 1 {
        return false;
    }
    let Expr::Path(path) = &args[0] else {
        return false;
    };
    if path.len() != 1 {
        return false;
    }
    let extenddb_core::expression::PathElement::Attribute(attr) = &path[0] else {
        return false;
    };
    // Resolve expression name alias (e.g. "#p" -> "pk") before comparing.
    let resolved = maps
        .names
        .get(attr.as_str())
        .map(String::as_str)
        .unwrap_or(attr.as_str());
    key_attr_names.contains(&resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::expression::{ExpressionMaps, PathElement};
    use std::collections::HashMap;

    fn ane_expr(attr: &str) -> Expr {
        Expr::Function {
            name: "attribute_not_exists".to_owned(),
            args: vec![Expr::Path(vec![PathElement::Attribute(attr.to_owned())])],
        }
    }

    fn maps_with_names(pairs: &[(&str, &str)]) -> ExpressionMaps {
        let names: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        ExpressionMaps::new(names, HashMap::new())
    }

    #[test]
    fn plain_key_attr_matches() {
        let maps = ExpressionMaps::default();
        let expr = ane_expr("pk");
        assert!(is_attribute_not_exists_key(Some(&expr), &["pk"], &maps));
    }

    #[test]
    fn plain_non_key_attr_does_not_match() {
        let maps = ExpressionMaps::default();
        let expr = ane_expr("guard");
        assert!(!is_attribute_not_exists_key(Some(&expr), &["pk"], &maps));
    }

    #[test]
    fn alias_resolving_to_key_matches() {
        // attribute_not_exists(#p) with {"#p": "pk"} must match key "pk".
        let maps = maps_with_names(&[("#p", "pk")]);
        let expr = ane_expr("#p");
        assert!(is_attribute_not_exists_key(Some(&expr), &["pk"], &maps));
    }

    #[test]
    fn alias_resolving_to_non_key_does_not_match() {
        // attribute_not_exists(#g) with {"#g": "guard"} must not match key "pk".
        let maps = maps_with_names(&[("#g", "guard")]);
        let expr = ane_expr("#g");
        assert!(!is_attribute_not_exists_key(Some(&expr), &["pk"], &maps));
    }

    #[test]
    fn unresolved_alias_literal_does_not_match_key() {
        // "#p" with no names map must not match key "pk" (the literal "#p" != "pk").
        let maps = ExpressionMaps::default();
        let expr = ane_expr("#p");
        assert!(!is_attribute_not_exists_key(Some(&expr), &["pk"], &maps));
    }

    #[test]
    fn none_condition_does_not_match() {
        let maps = ExpressionMaps::default();
        assert!(!is_attribute_not_exists_key(None, &["pk"], &maps));
    }

    #[test]
    fn wrong_function_does_not_match() {
        let maps = ExpressionMaps::default();
        let expr = Expr::Function {
            name: "attribute_exists".to_owned(),
            args: vec![Expr::Path(vec![PathElement::Attribute("pk".to_owned())])],
        };
        assert!(!is_attribute_not_exists_key(Some(&expr), &["pk"], &maps));
    }

    #[test]
    fn composite_path_does_not_match() {
        // attribute_not_exists(a.b) — nested path, not a simple key attribute.
        let maps = ExpressionMaps::default();
        let expr = Expr::Function {
            name: "attribute_not_exists".to_owned(),
            args: vec![Expr::Path(vec![
                PathElement::Attribute("a".to_owned()),
                PathElement::Attribute("b".to_owned()),
            ])],
        };
        assert!(!is_attribute_not_exists_key(Some(&expr), &["a"], &maps));
    }
}
