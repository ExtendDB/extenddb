// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `put_item` and `get_item` implementations for the `PostgreSQL` backend.

use extenddb_core::expression::{Expr, ExpressionMaps, requires_absent_item};
use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    SortKeyValue, composite_pk_to_text, parse_sk, pk_to_text, sk_column, sk_info,
};

use super::gsi_build::fix_up_stale_write;
use super::index::{enqueue_async_indexes, fetch_write_path_indexes, sync_indexes};
use super::query::check_condition;
use super::tx_helpers::write_stream_record_in_tx;
use super::{data_table_name, json_to_item};
use crate::PostgresEngine;

impl PostgresEngine {
    /// Implementation of `DataEngine::put_item`.
    pub(crate) async fn put_item_impl(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<Option<Item>, StorageError> {
        let ddb_table = data_table_name(&key_info.table_id);

        let pk_text = composite_pk_to_text(&item, &key_info.key_schema)?;

        let item_json =
            serde_json::to_value(&item).map_err(|e| StorageError::Internal(e.to_string()))?;

        // Both index families in one catalog visit (D-4: sync + async split for the
        // secondary indexes).
        //
        // Vector indexes come from this fresh read rather than from the cached key
        // info, and the answer decides two things: whether this write needs a
        // transaction at all, and what maintenance runs inside it. A cached empty
        // set would send a write down the no-maintenance fast path and silently
        // leave an index missing a row.
        //
        // What this does and does not remove. The defect being designed out is the
        // cached membership gate, and that is gone: an index takes effect the moment
        // its catalog row commits. What remains is a window between this read and
        // the data transaction's commit, in which an index created concurrently is
        // missed. No transaction can close it, because the catalog and the data
        // tables are different databases. For a GSI it is closed by time instead:
        // the read's stamp lets a write that was slow to commit queue a repair
        // for any GSI it did not see (`gsi_build::fix_up_stale_write`), and a fast
        // write is one the backfill sees. Vector indexes still have the window.
        let (indexes, vector_metas, stamp) =
            fetch_write_path_indexes(&key_info.table_id, &self.pool).await?;

        // Index key attributes present in the item must match their declared
        // scalar type and be non-empty, matching real DynamoDB. This is up-front
        // input validation (a top-level ValidationException), so it runs before
        // any write work.
        if !indexes.is_empty() {
            let index_refs: Vec<extenddb_core::validation::IndexKeyRef<'_>> = indexes
                .iter()
                .map(|idx| extenddb_core::validation::IndexKeyRef {
                    index_name: &idx.index_name,
                    key_schema: &idx.key_schema,
                })
                .collect();
            extenddb_core::validation::validate_index_keys(
                &item,
                &index_refs,
                super::index::fresh_attr_defs(&indexes, &key_info.attribute_definitions),
            )
            .map_err(|e| StorageError::Validation(e.to_string()))?;
        }

        // Read whenever anything can propagate, secondary or vector. Gating this on
        // the secondary set alone made a vector-only table ignore the configured
        // delay and apply its vector index inline, while a TransactWriteItems on the
        // same table read the delay unconditionally and enqueued: six write sites,
        // two answers, on a setting the differences doc says covers both index kinds.
        let sys_delay = if indexes.is_empty() && vector_metas.is_empty() {
            0
        } else {
            self.index_propagation_delay().await
        };

        // A write takes a transaction when it has a condition, an old item to
        // return, an index or a stream to maintain, or is already slow: a repair
        // for a GSI created meanwhile then commits with the write
        // (`gsi_build::fix_up_stale_write`) instead of after it. A create-only
        // put with no index or stream to maintain is the exception: the key
        // alone decides its condition (`requires_absent_item`), so one
        // autocommit insert does (`insert_absent`). `return_old` does not keep
        // it in a transaction, because a create-only put that succeeds found no
        // old item.
        let nothing_to_maintain = indexes.is_empty()
            && vector_metas.is_empty()
            && stream.is_none()
            && stamp.elapsed() <= super::gsi_build::GRACE_WRITE;
        let create_only = self.create_only_puts
            && nothing_to_maintain
            && condition.is_some_and(|c| requires_absent_item(c, &key_info.key_schema, maps));
        let needs_tx = !create_only && (condition.is_some() || return_old || !nothing_to_maintain);

        if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk_value = item
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);

            if needs_tx {
                let select_sql = format!(
                    "SELECT item_data FROM {ddb_table} WHERE pk = $1 AND {sk_col} = $2 FOR UPDATE"
                );

                let mut tx = self
                    .data_pool
                    .begin()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                let mut old: Option<(serde_json::Value,)> = bind_sk_fetch_optional!(
                    sqlx::AssertSqlSafe(select_sql.as_str()),
                    pk_text.as_str(),
                    &sk,
                    &mut *tx
                )?;

                let mut attempt: u32 = 0;
                loop {
                    if let Some((ref old_json,)) = old {
                        let old_item: Item = json_to_item(old_json.clone())?;
                        match check_condition(condition, &old_item, maps) {
                            Ok(()) => {}
                            Err(StorageError::ConditionFailed(_)) => {
                                return Err(StorageError::ConditionFailed(Some(old_item)));
                            }
                            Err(e) => return Err(e),
                        }
                        // Row exists, condition passed: update in place.
                        let update_sql = format!(
                            "UPDATE {ddb_table} SET item_data = $3 WHERE pk = $1 AND {sk_col} = $2"
                        );
                        bind_sk_execute!(
                            sqlx::AssertSqlSafe(update_sql),
                            pk_text.as_str(),
                            &sk,
                            &item_json,
                            &mut *tx
                        )?;
                        break;
                    }
                    // No existing item: the condition checks against an empty item
                    let empty = std::collections::BTreeMap::new();
                    match check_condition(condition, &empty, maps) {
                        Ok(()) => {}
                        Err(StorageError::ConditionFailed(_)) => {
                            return Err(StorageError::ConditionFailed(None));
                        }
                        Err(e) => return Err(e),
                    }
                    let insert_sql = insert_if_absent_sql(&ddb_table, Some(sk_col));
                    let result = bind_sk_execute!(
                        sqlx::AssertSqlSafe(insert_sql),
                        pk_text.as_str(),
                        &sk,
                        &item_json,
                        &mut *tx
                    )?;
                    if result.rows_affected() == 1 {
                        break;
                    }
                    // Lost the create race. The winner has committed (the insert
                    // waited for it if it was in flight). The locking read returns
                    // its row, and this put overwrites it after checking its
                    // condition against it. If a delete committed since, the read
                    // returns no row and the insert is retried.
                    attempt += 1;
                    if attempt >= MAX_CREATE_RACE_ATTEMPTS {
                        return Err(create_race_exhausted(attempt));
                    }
                    old = bind_sk_fetch_optional!(
                        sqlx::AssertSqlSafe(select_sql.as_str()),
                        pk_text.as_str(),
                        &sk,
                        &mut *tx
                    )?;
                }

                // Sync GSI/LSI update within transaction (D-4).
                let old_item_for_idx = if indexes.is_empty() {
                    None
                } else {
                    let oi = old
                        .as_ref()
                        .map(|(v,)| json_to_item(v.clone()))
                        .transpose()?;
                    sync_indexes(
                        &mut tx,
                        &key_info.key_schema,
                        &indexes,
                        oi.as_ref(),
                        Some(&item),
                        sys_delay,
                    )
                    .await?;
                    oi
                };

                // Write stream record atomically within the transaction.
                if let Some(capture) = stream {
                    let old_for_stream = old
                        .as_ref()
                        .map(|(v,)| json_to_item(v.clone()))
                        .transpose()?;
                    write_stream_record_in_tx(
                        &mut tx,
                        key_info,
                        capture,
                        old_for_stream.as_ref(),
                        Some(&item),
                    )
                    .await?;
                }
                // Persist async GSI work inside the same transaction — one row
                // per async index, each honoring its own propagation delay.
                let mut async_enqueued = enqueue_async_indexes(
                    &mut tx,
                    key_info,
                    &indexes,
                    old_item_for_idx.as_ref(),
                    Some(&item),
                    sys_delay,
                )
                .await?;

                // Vector indexes, read fresh from the catalog rather than from the
                // cached key info, so a write cannot miss an index that was just
                // created. The old image is needed even when no secondary index
                // wanted it: the vector row is keyed by the base item, so a
                // partition move is a delete of the previous row.
                let old_for_vectors = match old_item_for_idx {
                    Some(ref oi) => Some(oi.clone()),
                    None => old
                        .as_ref()
                        .map(|(v,)| json_to_item(v.clone()))
                        .transpose()?,
                };
                async_enqueued += crate::data::vector_index::maintain_vector_indexes(
                    &mut tx,
                    &vector_metas,
                    &key_info.table_id,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                    old_for_vectors.as_ref(),
                    Some(&item),
                    sys_delay,
                )
                .await?;

                async_enqueued +=
                    fix_up_stale_write(&mut tx, &self.pool, stamp, key_info, &indexes, &item)
                        .await?;

                tx.commit()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                if async_enqueued > 0
                    && let Some(ref q) = self.gsi_queue
                {
                    q.notify_workers();
                }

                if return_old {
                    old.map(|(v,)| json_to_item(v)).transpose()
                } else {
                    Ok(None)
                }
            } else if create_only {
                self.insert_absent(&ddb_table, &pk_text, Some((sk_col, &sk)), &item_json)
                    .await?;
                self.fix_up_autocommit(stamp, key_info, &item).await;
                Ok(None)
            } else {
                let upsert_sql = format!(
                    "INSERT INTO {ddb_table} (pk, {sk_col}, item_data) VALUES ($1, $2, $3) \
                     ON CONFLICT (pk, {sk_col}) DO UPDATE SET item_data = EXCLUDED.item_data"
                );
                super::gsi_build::pause_before_autocommit_statement().await;
                bind_sk_execute!(
                    sqlx::AssertSqlSafe(upsert_sql),
                    pk_text.as_str(),
                    &sk,
                    &item_json,
                    &self.data_pool
                )?;
                self.fix_up_autocommit(stamp, key_info, &item).await;
                Ok(None)
            }
        } else {
            // No sort key — PK-only table
            if needs_tx {
                let select_sql =
                    format!("SELECT item_data FROM {ddb_table} WHERE pk = $1 FOR UPDATE");

                let mut tx = self
                    .data_pool
                    .begin()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                let fetch_old = async |tx: &mut sqlx::PgConnection| {
                    sqlx::query_as::<_, (serde_json::Value,)>(sqlx::AssertSqlSafe(
                        select_sql.as_str(),
                    ))
                    .bind(pk_text.as_str())
                    .fetch_optional(tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))
                };
                let mut old: Option<(serde_json::Value,)> = fetch_old(&mut tx).await?;

                let mut attempt: u32 = 0;
                loop {
                    if let Some((ref old_json,)) = old {
                        let old_item: Item = json_to_item(old_json.clone())?;
                        match check_condition(condition, &old_item, maps) {
                            Ok(()) => {}
                            Err(StorageError::ConditionFailed(_)) => {
                                return Err(StorageError::ConditionFailed(Some(old_item)));
                            }
                            Err(e) => return Err(e),
                        }
                        // Row exists, condition passed: update in place.
                        let update_sql =
                            format!("UPDATE {ddb_table} SET item_data = $2 WHERE pk = $1");
                        sqlx::query(sqlx::AssertSqlSafe(update_sql))
                            .bind(pk_text.as_str())
                            .bind(&item_json)
                            .execute(&mut *tx)
                            .await
                            .map_err(|e| StorageError::Internal(e.to_string()))?;
                        break;
                    }
                    let empty = std::collections::BTreeMap::new();
                    match check_condition(condition, &empty, maps) {
                        Ok(()) => {}
                        Err(StorageError::ConditionFailed(_)) => {
                            return Err(StorageError::ConditionFailed(None));
                        }
                        Err(e) => return Err(e),
                    }
                    let insert_sql = insert_if_absent_sql(&ddb_table, None);
                    let result = sqlx::query(sqlx::AssertSqlSafe(insert_sql))
                        .bind(pk_text.as_str())
                        .bind(&item_json)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    if result.rows_affected() == 1 {
                        break;
                    }
                    // Lost the create race: overwrite the winner, as above.
                    attempt += 1;
                    if attempt >= MAX_CREATE_RACE_ATTEMPTS {
                        return Err(create_race_exhausted(attempt));
                    }
                    old = fetch_old(&mut tx).await?;
                }

                // Sync GSI/LSI update within transaction (D-4).
                let old_item_for_idx = if indexes.is_empty() {
                    None
                } else {
                    let oi = old
                        .as_ref()
                        .map(|(v,)| json_to_item(v.clone()))
                        .transpose()?;
                    sync_indexes(
                        &mut tx,
                        &key_info.key_schema,
                        &indexes,
                        oi.as_ref(),
                        Some(&item),
                        sys_delay,
                    )
                    .await?;
                    oi
                };

                // Write stream record atomically within the transaction.
                if let Some(capture) = stream {
                    let old_for_stream = old
                        .as_ref()
                        .map(|(v,)| json_to_item(v.clone()))
                        .transpose()?;
                    write_stream_record_in_tx(
                        &mut tx,
                        key_info,
                        capture,
                        old_for_stream.as_ref(),
                        Some(&item),
                    )
                    .await?;
                }
                // Persist async GSI work inside the same transaction — one row
                // per async index, each honoring its own propagation delay.
                let mut async_enqueued = enqueue_async_indexes(
                    &mut tx,
                    key_info,
                    &indexes,
                    old_item_for_idx.as_ref(),
                    Some(&item),
                    sys_delay,
                )
                .await?;

                // Vector indexes, read fresh from the catalog rather than from the
                // cached key info, so a write cannot miss an index that was just
                // created. The old image is needed even when no secondary index
                // wanted it: the vector row is keyed by the base item, so a
                // partition move is a delete of the previous row.
                let old_for_vectors = match old_item_for_idx {
                    Some(ref oi) => Some(oi.clone()),
                    None => old
                        .as_ref()
                        .map(|(v,)| json_to_item(v.clone()))
                        .transpose()?,
                };
                async_enqueued += crate::data::vector_index::maintain_vector_indexes(
                    &mut tx,
                    &vector_metas,
                    &key_info.table_id,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                    old_for_vectors.as_ref(),
                    Some(&item),
                    sys_delay,
                )
                .await?;

                async_enqueued +=
                    fix_up_stale_write(&mut tx, &self.pool, stamp, key_info, &indexes, &item)
                        .await?;

                tx.commit()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                if async_enqueued > 0
                    && let Some(ref q) = self.gsi_queue
                {
                    q.notify_workers();
                }

                if return_old {
                    old.map(|(v,)| json_to_item(v)).transpose()
                } else {
                    Ok(None)
                }
            } else if create_only {
                self.insert_absent(&ddb_table, &pk_text, None, &item_json)
                    .await?;
                self.fix_up_autocommit(stamp, key_info, &item).await;
                Ok(None)
            } else {
                let upsert_sql = format!(
                    "INSERT INTO {ddb_table} (pk, item_data) VALUES ($1, $2) \
                     ON CONFLICT (pk) DO UPDATE SET item_data = EXCLUDED.item_data"
                );
                super::gsi_build::pause_before_autocommit_statement().await;
                sqlx::query(sqlx::AssertSqlSafe(upsert_sql))
                    .bind(pk_text.as_str())
                    .bind(&item_json)
                    .execute(&self.data_pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                self.fix_up_autocommit(stamp, key_info, &item).await;
                Ok(None)
            }
        }
    }

    /// Implementation of `DataEngine::get_item`.
    pub(crate) async fn get_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> Result<Option<Item>, StorageError> {
        let ddb_table = data_table_name(&key_info.table_id);

        let pk_name = &key_info.key_schema[0].attribute_name;
        let pk_value = key
            .get(pk_name)
            .ok_or_else(|| StorageError::Internal("missing partition key".to_owned()))?;
        let pk_text = pk_to_text(pk_value)?;

        let json_opt = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk_value = key
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);
            let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = $1 AND {sk_col} = $2");
            let row: Option<(serde_json::Value,)> = bind_sk_fetch_optional!(
                sqlx::AssertSqlSafe(sql),
                pk_text.as_ref(),
                &sk,
                &self.data_pool
            )?;
            row.map(|(v,)| v)
        } else {
            let sql = format!("SELECT item_data FROM {ddb_table} WHERE pk = $1");
            let row: Option<(serde_json::Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .bind(pk_text.as_ref())
                .fetch_optional(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            row.map(|(v,)| v)
        };

        json_opt.map(json_to_item).transpose()
    }
}

/// Bound on insert retries when a put to a missing item keeps losing the
/// create race to a winner that is deleted again before the re-read. Same
/// bound as `UpdateItem`.
const MAX_CREATE_RACE_ATTEMPTS: u32 = 5;

impl PostgresEngine {
    /// A create-only put without a transaction: one `INSERT ... ON CONFLICT DO
    /// NOTHING` of the item, keyed on `pk` and, on a table with a sort key, on
    /// `sk` (its column and value). A row inserted means the item did not
    /// exist. No row means the item exists, so the condition fails, and a read
    /// fetches the item that blocked the insert, which the transaction path also
    /// reports. If a delete committed between the two statements, the read finds
    /// no item and the insert is tried again, up to `MAX_CREATE_RACE_ATTEMPTS`
    /// inserts.
    async fn insert_absent(
        &self,
        ddb_table: &str,
        pk: &str,
        sk: Option<(&str, &SortKeyValue)>,
        item_json: &serde_json::Value,
    ) -> Result<(), StorageError> {
        let insert_sql = insert_if_absent_sql(ddb_table, sk.map(|(sk_col, _)| sk_col));
        let select_sql = match sk {
            Some((sk_col, _)) => {
                format!("SELECT item_data FROM {ddb_table} WHERE pk = $1 AND {sk_col} = $2")
            }
            None => format!("SELECT item_data FROM {ddb_table} WHERE pk = $1"),
        };
        let mut attempt: u32 = 0;
        loop {
            super::gsi_build::pause_before_autocommit_statement().await;
            let inserted = match sk {
                Some((_, sk)) => bind_sk_execute!(
                    sqlx::AssertSqlSafe(insert_sql.as_str()),
                    pk,
                    sk,
                    item_json,
                    &self.data_pool
                )?,
                None => sqlx::query(sqlx::AssertSqlSafe(insert_sql.as_str()))
                    .bind(pk)
                    .bind(item_json)
                    .execute(&self.data_pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
            };
            if inserted.rows_affected() == 1 {
                return Ok(());
            }
            let existing: Option<(serde_json::Value,)> = match sk {
                Some((_, sk)) => bind_sk_fetch_optional!(
                    sqlx::AssertSqlSafe(select_sql.as_str()),
                    pk,
                    sk,
                    &self.data_pool
                )?,
                None => sqlx::query_as(sqlx::AssertSqlSafe(select_sql.as_str()))
                    .bind(pk)
                    .fetch_optional(&self.data_pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
            };
            if let Some((v,)) = existing {
                return Err(StorageError::ConditionFailed(Some(json_to_item(v)?)));
            }
            attempt += 1;
            if attempt >= MAX_CREATE_RACE_ATTEMPTS {
                return Err(create_race_exhausted(attempt));
            }
        }
    }
}

/// The statement that inserts an item only if its key is not in the table: on
/// `pk` and, with `sk_col`, on the sort key column too. It inserts no row when
/// the key exists. The transaction path and `insert_absent` both use it.
fn insert_if_absent_sql(ddb_table: &str, sk_col: Option<&str>) -> String {
    match sk_col {
        Some(sk_col) => format!(
            "INSERT INTO {ddb_table} (pk, {sk_col}, item_data) VALUES ($1, $2, $3) \
             ON CONFLICT (pk, {sk_col}) DO NOTHING"
        ),
        None => format!(
            "INSERT INTO {ddb_table} (pk, item_data) VALUES ($1, $2) \
             ON CONFLICT (pk) DO NOTHING"
        ),
    }
}

/// The error after `MAX_CREATE_RACE_ATTEMPTS` lost create races. Like the one
/// `UpdateItem` returns, it is an internal error (HTTP 500).
fn create_race_exhausted(attempt: u32) -> StorageError {
    StorageError::Internal(format!(
        "PutItem could not create the item after {attempt} attempts: each insert lost the \
         create race to a concurrent writer"
    ))
}
