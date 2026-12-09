// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The rows a delete removes or adds besides its base row, and the order a
//! delete runs them in once [`super::write_batches`] has to split them.
//!
//! A delete's index tombstones and TTL queue deletes are small, but each GSI
//! queue row and the stream record carry the old image, so the delete of a
//! large item reaches Cassandra's batch size threshold as a write does. Past
//! the budget a delete runs its index tombstones and queue rows before the
//! base row's delete, so a failure between the batches leaves the item stored
//! with some index rows gone, and the client's retry, which reads the item
//! again, finishes the delete. Deleting the base row first would leave index
//! rows of a deleted item, which a retry never removes because it finds no
//! item.

use cdrs_tokio::query::QueryValues;
use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::error::StorageError;

use super::index::IndexMeta;
use super::write_batches::{BATCH_BUDGET_BYTES, Units};
use crate::CassandraEngine;

impl CassandraEngine {
    /// The index tombstones of `old_item` at `index_stamp` (the batch's
    /// timestamp when `None`), a queue row per asynchronous GSI applied at
    /// `queue_stamp`, and the TTL queue delete when `ttl` names the table's
    /// attribute and generation. Returns the units and the number of queue
    /// rows, whose workers the caller notifies once the delete has run.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn delete_effect_units(
        &self,
        keyspace: &str,
        key_info: &TableKeyInfo,
        indexes: &[IndexMeta],
        old_item: Option<&Item>,
        sys_delay: u64,
        index_stamp: Option<i64>,
        queue_stamp: i64,
        ttl: Option<(&str, uuid::Uuid)>,
    ) -> Result<(Units, usize), StorageError> {
        let mut units = Units::default();
        let mut enqueued = 0;
        if !indexes.is_empty() {
            units.push_index_rows(
                keyspace,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                indexes,
                old_item,
                None,
                sys_delay,
                index_stamp,
            )?;
            let mut queue = crate::cassandra_util::batch();
            enqueued = super::index::enqueue_async_indexes(
                &self.session,
                &mut queue,
                keyspace,
                key_info,
                indexes,
                old_item,
                None,
                sys_delay,
                queue_stamp,
            )
            .await?;
            units.push_each(queue)?;
        }
        if let Some((attribute, generation)) = ttl {
            let mut rows = crate::cassandra_util::batch();
            super::ttl::add_ttl_queue_mutations(
                &mut rows, keyspace, key_info, attribute, generation, old_item, None,
            )?;
            units.push_each(rows)?;
        }
        Ok((units, enqueued))
    }

    /// [`Self::delete_effect_units`] for an unclaimed delete: tombstones and
    /// queue rows at `stamp`, from `version::delete_stamp`.
    pub(super) async fn unclaimed_delete_effects(
        &self,
        keyspace: &str,
        key_info: &TableKeyInfo,
        indexes: &[IndexMeta],
        old_item: &Item,
        sys_delay: u64,
        stamp: i64,
    ) -> Result<(Units, usize), StorageError> {
        self.delete_effect_units(
            keyspace,
            key_info,
            indexes,
            Some(old_item),
            sys_delay,
            Some(stamp),
            stamp,
            None,
        )
        .await
    }

    /// The REMOVE record of a delete of `old_item`, when the table has a
    /// stream.
    pub(super) fn delete_record(
        &self,
        keyspace: &str,
        key_info: &TableKeyInfo,
        old_item: &Item,
        stream: Option<&extenddb_storage::StreamCapture>,
    ) -> Option<String> {
        stream.and_then(|capture| {
            crate::stream_util::stream_record_statement(
                keyspace,
                &key_info.table_id,
                key_info,
                Some(old_item),
                None,
                capture,
                &self.hlc,
                self.stream_retention_seconds,
            )
        })
    }

    /// The effects and the base row's delete of an unclaimed delete, around
    /// `fence`, the lightweight transaction that deletes the base row if it is
    /// still at the version the delete read. Returns whether the fence
    /// applied; when it did not, nothing after it ran.
    ///
    /// While the effects and `record` (the stream record) total at most
    /// [`BATCH_BUDGET_BYTES`] they run after the fence as one batch, as
    /// before. Past it the effects run before the fence and the record after
    /// it. Their tombstones are stamped one above the version read
    /// (`version::delete_stamp`). When the fence loses to a concurrent write,
    /// that write's index rows carry its own version, which is at least that
    /// stamp, and stay unless it equals the stamp, the tie ADR-0027 records
    /// for a create.
    pub(super) async fn run_unclaimed_delete<F>(
        &self,
        keyspace: &str,
        effects: Units,
        record: Option<String>,
        fence: F,
    ) -> Result<bool, StorageError>
    where
        F: std::future::Future<Output = Result<bool, StorageError>>,
    {
        let mut after = Units::default();
        if let Some(record) = record {
            after.push(record, QueryValues::SimpleValues(vec![]));
        }
        if effects.bytes() + after.bytes() > BATCH_BUDGET_BYTES {
            self.run_units(keyspace, effects, None, "delete secondary effects")
                .await?;
        } else {
            let mut both = effects;
            both.append(after);
            after = both;
        }
        if !fence.await? {
            return Ok(false);
        }
        self.run_units(keyspace, after, None, "delete secondary effects")
            .await?;
        Ok(true)
    }

    /// The base row's delete and the effects of a claimed delete, at the
    /// mutation timestamp pinned after the claim.
    ///
    /// Within [`BATCH_BUDGET_BYTES`] this is one batch, the base row's delete
    /// first, as before. Past it the order is: the effects; the item's image
    /// and version deleted with the claim kept (the row then holds no item,
    /// which every read answers as absent); the stream record; the row's
    /// delete, which also deletes the claim. While the claim is held, another
    /// writer and the TTL sweeper wait for the key, so no later write's record
    /// lands before this delete's. A failure before the image's delete leaves
    /// the item stored with some index rows gone, and the caller releases the
    /// claim and answers with the error; the client's retry deletes the item.
    /// A failure after it leaves the item deleted with no REMOVE record, as an
    /// unclaimed write that fails after its lightweight transaction leaves no
    /// record.
    pub(super) async fn run_claimed_delete(
        &self,
        keyspace: &str,
        base_delete: (String, QueryValues),
        effects: Units,
        record: Option<String>,
        timestamp: i64,
    ) -> Result<(), StorageError> {
        let mut base = Units::default();
        base.push(base_delete.0.clone(), base_delete.1.clone());
        let mut after = Units::default();
        if let Some(record) = record {
            after.push(record, QueryValues::SimpleValues(vec![]));
        }
        let mut units;
        if base.bytes() + effects.bytes() + after.bytes() <= BATCH_BUDGET_BYTES {
            units = base;
            units.append(effects);
            units.append(after);
        } else {
            let image = base_delete
                .0
                .strip_prefix("DELETE FROM ")
                .map(|rest| format!("DELETE item_data, version FROM {rest}"))
                .ok_or_else(|| StorageError::Internal("claimed delete statement".to_owned()))?;
            units = effects;
            units.push(image, base_delete.1.clone());
            units.append(after);
            units.push(base_delete.0, base_delete.1);
        }
        self.run_units(keyspace, units, Some(timestamp), "Batch execution")
            .await
    }
}
