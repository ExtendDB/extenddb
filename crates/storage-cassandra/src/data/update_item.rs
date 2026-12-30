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
use crate::cassandra_util::Stmt;
use crate::stream_util::stream_record_statement;

// 400 KB limit from DynamoDB specification
const MAX_ITEM_SIZE_BYTES: usize = 400 * 1024;

/// Maximum OCC retry attempts before giving up.
const OCC_MAX_RETRIES: u32 = 40;

/// What the LWT of [`CassandraEngine::occ_write`] found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OccWrite {
    Applied,
    /// Another writer changed the version between the read and the write.
    LostRace,
    /// An owner (a transaction, a TTL claim or a large delete's hold) took
    /// the row between the read and the write.
    Held,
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
                Ok(OccWrite::LostRace)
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
            // The batches leave the claim in place (`occ_write`), so the
            // request releases it through Paxos before it answers, whether the
            // write landed or not. The guard is taken only once the batches
            // answered: a request dropped with a batch in flight keeps its
            // claim until it expires, since a release that reached Cassandra
            // before that batch would let the next writer start from the
            // image the batch replaces.
            self.release_taken_ttl_claim(key_info, key, ttl_claim).await;
            if write_result? == OccWrite::Applied {
                return Ok((old_item, new_item));
            }

            // Lost the race or met a hold: back off and retry.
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
        if let Some(owner) = prepared_txn_id {
            return Err(super::delete_item::concurrent_owner_error(
                ttl_enabled,
                owner,
            ));
        }

        // Static partition metadata can produce a physical row with no logical item.
        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        let version: Option<i64> = row.get_by_name("version").ok().flatten();

        Ok((item_data.map(json_to_item).transpose()?, version))
    }

    /// Attempt the OCC write. Returns what the LWT found: the write applied,
    /// another writer changed the version, or an owner held the row.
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
    ) -> Result<OccWrite, StorageError> {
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
        // reading is the mutation timestamp pinned right after the claim.
        let next_version = super::version::next_row_version_at(
            version,
            mutation_timestamp.unwrap_or_else(super::version::now_micros),
        )?;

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
            let result = self
                .session
                .run(Stmt::Lwt, &lwt_cql, lwt_qv)
                .await
                .map_err(|e| StorageError::Internal(format!("occ_write lwt: {e}")))?;
            if !crate::cassandra_util::lwt_applied(&result)? {
                return Ok(
                    if crate::cassandra_util::lwt_found_owner(&result)?.is_some() {
                        OccWrite::Held
                    } else {
                        OccWrite::LostRace
                    },
                );
            }
            if indexes.is_empty() && stream_stmt.is_none() {
                return Ok(OccWrite::Applied);
            }
        }

        // Cassandra cannot mix an LWT with non-LWT statements in one batch. For a
        // claimed row, the exact claim is the fence and the base write joins the
        // claimed write's batches at the pinned mutation timestamp, so a
        // request that resumes after its claim expired lands below any owner
        // that committed in the meantime (`run_claimed_write`). The batches
        // leave the claim columns alone: Cassandra stamps a Paxos write at
        // millisecond precision, so a null they wrote at the microsecond
        // application clock could sit above the next writer's claim and hide
        // it (#1541). The caller releases the claim through Paxos once the
        // last batch is in. For an unclaimed row, the LWT above
        // commits first and the batches after it record all secondary effects.
        // Their index statements carry the version that LWT stored, so index
        // rows resolve in base-row commit order, and their queue rows and
        // stream record keep Cassandra's timestamp (`data::version`). A large
        // item's effects run as several batches (`data::write_batches`); a
        // failure between two leaves the later effects unwritten, as a failure
        // after the LWT leaves all of them.
        if mutation_timestamp.is_some() {
            crate::test_hooks::after_ttl_claim(&key_info.account_id).await;
        }
        let index_stamp = mutation_timestamp.is_none().then_some(next_version);
        let ttl = ttl_attribute.map(|attribute| super::write_effects::TtlWrite {
            attribute,
            generation: ttl_generation,
            reconcile: ttl_claim.is_some(),
        });
        let (effects, async_enqueued) = self
            .write_effect_units(
                data_keyspace,
                key_info,
                indexes,
                pre_mutation_item,
                new_item,
                sys_delay,
                index_stamp,
                next_version,
                ttl,
                stream_stmt.zip(stream_unstored),
            )
            .await?;

        match (ttl_claim, mutation_timestamp) {
            (Some(_), Some(timestamp)) => {
                let base = super::write_effects::ClaimedBase {
                    keyspace: data_keyspace,
                    table: ddb_table,
                    pk_text,
                    sk: sk.zip(sk_col),
                    item_json: item_json_str,
                    version: next_version,
                };
                self.run_claimed_write(
                    &base,
                    effects,
                    key_info,
                    new_item,
                    ttl_attribute,
                    ttl_generation,
                    timestamp,
                )
                .await?;
            }
            (Some(_), None) => {
                return Err(StorageError::Internal(
                    "occ_write: a claimed write carries no mutation timestamp".to_owned(),
                ));
            }
            (None, timestamp) => {
                self.run_units(data_keyspace, effects, timestamp, "occ_write batch")
                    .await?;
            }
        }

        if async_enqueued > 0 {
            self.gsi_queue.notify_workers();
        }

        Ok(OccWrite::Applied)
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
