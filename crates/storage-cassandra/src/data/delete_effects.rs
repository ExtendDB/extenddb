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
    /// still at the version the delete read. Returns the number of GSI queue
    /// rows written when the fence applied, and `None` when it did not.
    ///
    /// While the effects and the stream record total at most
    /// [`BATCH_BUDGET_BYTES`] they run after the fence as one batch, as
    /// before, with the tombstones one above the version read
    /// (`version::delete_stamp`). Past it the effects run before the fence
    /// and the record after it, and the tombstones and queue rows carry the
    /// version read itself (`version::pre_fence_delete_stamp`): a write that
    /// wins the fence stamps its index rows above that version, so they stay.
    /// A row with a null or counter version has no such stamp, and its effects
    /// run after the fence, record last.
    pub(super) async fn run_unclaimed_delete<F>(
        &self,
        delete: &UnclaimedDelete<'_>,
        fence: F,
    ) -> Result<Option<usize>, StorageError>
    where
        F: std::future::Future<Output = Result<bool, StorageError>>,
    {
        let keyspace = delete.keyspace;
        let mut record = Units::default();
        if let Some(cql) =
            self.delete_record(keyspace, delete.key_info, delete.old_item, delete.stream)
        {
            record.push(cql, QueryValues::SimpleValues(vec![]));
        }
        let (mut after, mut enqueued) = self
            .unclaimed_effects_at(delete, super::version::delete_stamp(delete.version)?)
            .await?;
        if after.bytes() + record.bytes() > BATCH_BUDGET_BYTES
            && let Some(stamp) = super::version::pre_fence_delete_stamp(delete.version)
        {
            let (before, queued) = self.unclaimed_effects_at(delete, stamp).await?;
            self.run_units(keyspace, before, None, "delete secondary effects")
                .await?;
            super::write_batches::fault::before_fence(keyspace).await;
            (after, enqueued) = (Units::default(), queued);
        }
        if !fence.await? {
            return Ok(None);
        }
        after.append(record);
        self.run_units(keyspace, after, None, "delete secondary effects")
            .await?;
        Ok(Some(enqueued))
    }

    /// The effects of `delete` with tombstones and queue rows at `stamp`.
    async fn unclaimed_effects_at(
        &self,
        delete: &UnclaimedDelete<'_>,
        stamp: i64,
    ) -> Result<(Units, usize), StorageError> {
        self.delete_effect_units(
            delete.keyspace,
            delete.key_info,
            delete.indexes,
            Some(delete.old_item),
            delete.sys_delay,
            Some(stamp),
            stamp,
            None,
        )
        .await
    }

    /// The base row's delete and the effects of a claimed delete of `row`, at
    /// the mutation timestamp pinned after the claim.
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
        row: &ClaimedRow<'_>,
        effects: Units,
        record: Option<String>,
        timestamp: i64,
    ) -> Result<(), StorageError> {
        let mut base = Units::default();
        let (cql, values) = row.delete_row();
        base.push(cql, values);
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
            units = effects;
            let (cql, values) = row.delete_image();
            units.push(cql, values);
            units.append(after);
            units.append(base);
        }
        self.run_units(row.keyspace, units, Some(timestamp), "Batch execution")
            .await
    }
}

/// What an unclaimed delete removes: `old_item`, read at `version`, from the
/// table and its `indexes`, with a REMOVE record when `stream` is set.
pub(super) struct UnclaimedDelete<'a> {
    pub(super) keyspace: &'a str,
    pub(super) key_info: &'a TableKeyInfo,
    pub(super) indexes: &'a [IndexMeta],
    pub(super) old_item: &'a Item,
    pub(super) sys_delay: u64,
    pub(super) version: Option<i64>,
    pub(super) stream: Option<&'a extenddb_storage::StreamCapture>,
}

/// The base row a claimed delete removes, by its table and key.
pub(super) struct ClaimedRow<'a> {
    pub(super) keyspace: &'a str,
    pub(super) table: &'a str,
    pub(super) pk_text: &'a str,
    /// The sort key value and its column, on a table with a sort key.
    pub(super) sk: Option<(&'a extenddb_storage::util::SortKeyValue, &'static str)>,
}

impl ClaimedRow<'_> {
    /// `DELETE <columns> FROM` the row, every column when `columns` is empty.
    fn delete(&self, columns: &str) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let mut values = vec![cdrs_tokio::types::value::Value::from(self.pk_text)];
        let cql = match self.sk {
            Some((sk, sk_col)) => {
                values.push(super::index::sk_to_value(sk));
                format!("DELETE {columns}FROM {keyspace}.{table} WHERE pk = ? AND {sk_col} = ?")
            }
            None => format!("DELETE {columns}FROM {keyspace}.{table} WHERE pk = ?"),
        };
        (cql, QueryValues::SimpleValues(values))
    }

    /// The row's delete, the claim with it.
    fn delete_row(&self) -> (String, QueryValues) {
        self.delete("")
    }

    /// The item's image and version, with the claim kept.
    fn delete_image(&self) -> (String, QueryValues) {
        self.delete("item_data, version ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_storage::util::SortKeyValue;

    fn row<'a>(sk: Option<(&'a SortKeyValue, &'static str)>) -> ClaimedRow<'a> {
        ClaimedRow {
            keyspace: "ks",
            table: "items_t",
            pk_text: "p1",
            sk,
        }
    }

    fn values(values: &QueryValues) -> usize {
        match values {
            QueryValues::SimpleValues(values) => values.len(),
            QueryValues::NamedValues(values) => values.len(),
        }
    }

    #[test]
    fn a_claimed_delete_names_the_row_by_its_table_and_key() {
        let sk = SortKeyValue::S("s1".to_owned());
        let (cql, bound) = row(Some((&sk, "sk_s"))).delete_image();
        assert_eq!(
            cql,
            "DELETE item_data, version FROM ks.items_t WHERE pk = ? AND sk_s = ?"
        );
        assert_eq!(values(&bound), 2);
        let (cql, bound) = row(Some((&sk, "sk_s"))).delete_row();
        assert_eq!(cql, "DELETE FROM ks.items_t WHERE pk = ? AND sk_s = ?");
        assert_eq!(values(&bound), 2);
    }

    #[test]
    fn a_claimed_delete_on_a_hash_key_table_names_the_partition_key() {
        let (cql, bound) = row(None).delete_image();
        assert_eq!(
            cql,
            "DELETE item_data, version FROM ks.items_t WHERE pk = ?"
        );
        assert_eq!(values(&bound), 1);
        let (cql, bound) = row(None).delete_row();
        assert_eq!(cql, "DELETE FROM ks.items_t WHERE pk = ?");
        assert_eq!(values(&bound), 1);
    }
}
