// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_item` for the SQLite backend.
//!
//! UpdateItem is an upsert: when the item is absent a new one is created from
//! the key plus the applied actions, unless every action is a REMOVE or DELETE,
//! in which case nothing is written. The condition is evaluated against the
//! pre-update image (or an empty item), then update actions are applied and the
//! result is validated and written — all under the engine write lock (D1).

use extenddb_core::expression::{self, Expr, ExpressionMaps, UpdateAction};
use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_core::validation;
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;

use super::index::{enqueue_async_indexes, fetch_indexes_for_table, sync_indexes};
use super::query::check_condition;
use super::transactions::index_key_refs;
use super::tx_helpers::{fetch_item_in_tx, upsert_item_in_tx, write_stream_record_in_tx};
use crate::store::SqliteEngine;

impl SqliteEngine {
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
        // Read the propagation delay BEFORE taking the write lock. It is a
        // runtime setting, not an invariant of this write, so it does not need
        // to be read under the lock, and the lock serialises every write in the
        // process: work done inside it is the backend's throughput bottleneck.
        let system_delay = self.index_propagation_delay().await;
        let _writer = self.write_lock.lock().await;
        // Read the index set after acquiring the write lock so a concurrently
        // added GSI (UpdateTable holds the same lock) is not missed.
        let indexes = fetch_indexes_for_table(&key_info.table_id, &self.pool).await?;
        // Operands whose type the statement fixes (a placeholder, list_append,
        // arithmetic) assigned to a secondary-index key, checked on the
        // statement ahead of the condition as the service checks them. The
        // engine ran this check against its cached key info, which does not list
        // a GSI until the UpdateTable that adds it returns; a write that read the
        // cache before then and takes the write lock after the build sees the GSI
        // only in this read, and such an operand of the wrong type for it gets
        // the same per-index wording. An empty index key written through
        // AttributeUpdates is judged here alone (the engine leaves it to this
        // read), so an index another server deleted is not enforced.
        if !indexes.is_empty() {
            validation::validate_index_key_literal_operands(
                actions,
                &index_key_refs(&indexes),
                super::index::fresh_attr_defs(&indexes, &key_info.attribute_definitions),
                maps,
            )
            .and_then(|()| {
                validation::validate_legacy_index_key_not_empty(
                    actions,
                    &index_key_refs(&indexes),
                    maps,
                    self.max_item_size_bytes,
                )
            })
            .map_err(|e| StorageError::Validation(e.to_string()))?;
        }

        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let old = fetch_item_in_tx(&mut tx, key_info, key).await?;

        if condition.is_some() {
            let empty = Item::new();
            let target = old.as_ref().unwrap_or(&empty);
            if let Err(e) = check_condition(condition, target, maps) {
                return match e {
                    StorageError::ConditionFailed(_) => Err(StorageError::ConditionFailed(old)),
                    other => Err(other),
                };
            }
        }

        // Start from the existing image, or from the key for a fresh upsert.
        let mut item = old.clone().unwrap_or_else(|| key.clone());
        expression::apply_update_validated(
            actions,
            &mut item,
            maps,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )
        .map_err(|e| StorageError::Validation(e.to_string()))?;
        // Size the update the way the service does: the statement and the
        // finished item, each against the item limit.
        validation::validate_update_item_size(&item, actions, maps, self.max_item_size_bytes)
            .map_err(|e| StorageError::Validation(e.to_string()))?;
        // Secondary-index key validation on the post-update item, matching the
        // TransactWriteItems update path: a wrong-typed index key attribute or
        // an index key set to an empty value is a ValidationException up front,
        // rather than silently producing a malformed / unmatchable index row.
        if !indexes.is_empty() {
            let idx_refs = index_key_refs(&indexes);
            // Operands whose type the statement fixes were checked ahead of the
            // condition, above; a value written from an attribute reference or
            // from if_not_exists is only known now and carries the service's
            // computed-value wording.
            validation::validate_index_key_types_after_update(
                &item,
                &idx_refs,
                super::index::fresh_attr_defs(&indexes, &key_info.attribute_definitions),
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
        // service writes no item and emits no stream record (issue #478). The
        // actions were still applied above so that their validation errors
        // surface the same way as on an existing item.
        if old.is_none() && expression::removes_only(actions) {
            return Ok((None, None));
        }

        upsert_item_in_tx(&mut tx, key_info, &item).await?;

        if !indexes.is_empty() {
            sync_indexes(
                &mut tx,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                &indexes,
                old.as_ref(),
                Some(&item),
                system_delay,
            )
            .await?;
        }
        let enqueued_gsi = enqueue_async_indexes(
            &mut tx,
            key_info,
            &indexes,
            old.as_ref(),
            Some(&item),
            system_delay,
        )
        .await?
            > 0;
        // Vector indexes: applied in this transaction when the propagation delay is
        // 0, otherwise enqueued alongside the async GSI work. Gated on the cached
        // key info so a table without them costs no extra query, and kept outside
        // the `indexes` guard because a table may have a vector index and no GSI.
        let enqueued_vector = if key_info.vector_indexes.is_empty() {
            false
        } else {
            crate::data::vector_index::maintain_vector_indexes(
                &mut tx,
                &key_info.table_id,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                old.as_ref(),
                Some(&item),
                system_delay,
            )
            .await?
                > 0
        };
        let enqueued = enqueued_gsi || enqueued_vector;

        if let Some(capture) = stream {
            write_stream_record_in_tx(&mut tx, key_info, capture, old.as_ref(), Some(&item))
                .await?;
        }

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        if enqueued {
            self.gsi_notify.notify_waiters();
        }

        let old_ret = if return_old { old } else { None };
        let new_ret = if return_new { Some(item) } else { None };
        Ok((old_ret, new_ret))
    }
}

#[cfg(test)]
#[path = "update_item_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "update_item_legacy_tests.rs"]
mod legacy_tests;
