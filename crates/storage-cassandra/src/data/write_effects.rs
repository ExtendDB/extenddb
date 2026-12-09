// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The rows an item write adds after its base row, and the order a claimed
//! write runs its base row, those rows and its claim release in, as
//! [`super::write_batches`] sizes them into batches.

use cdrs_tokio::query::QueryValues;
use extenddb_core::types::Item;
use extenddb_storage::error::StorageError;

use super::index::IndexMeta;
use super::write_batches::{BATCH_BUDGET_BYTES, Units};
use crate::CassandraEngine;

/// What a write on a TTL-enabled table adds to its batch.
pub(super) struct TtlWrite<'a> {
    /// The table's TTL attribute.
    pub(super) attribute: &'a str,
    /// The TTL configuration's generation, when the queue rows are written.
    pub(super) generation: Option<uuid::Uuid>,
    /// Whether the write adds a reconciliation outbox row, which a claimed
    /// write does.
    pub(super) reconcile: bool,
}

/// The base row of a claimed write: the row, the image it stores and the
/// version it stores with it.
pub(super) struct ClaimedBase<'a> {
    pub(super) keyspace: &'a str,
    pub(super) table: &'a str,
    pub(super) pk_text: &'a str,
    /// The sort key value and its column, on a table with a sort key.
    pub(super) sk: Option<(&'a extenddb_storage::util::SortKeyValue, &'static str)>,
    pub(super) item_json: &'a str,
    pub(super) version: i64,
}

impl ClaimedBase<'_> {
    /// `UPDATE` of the row with `set`, whose placeholders take `values`.
    fn statement(
        &self,
        set: &str,
        mut values: Vec<cdrs_tokio::types::value::Value>,
    ) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        values.push(cdrs_tokio::types::value::Value::from(self.pk_text));
        let cql = match self.sk {
            Some((sk, sk_col)) => {
                values.push(super::index::sk_to_value(sk));
                format!("UPDATE {keyspace}.{table} SET {set} WHERE pk = ? AND {sk_col} = ?")
            }
            None => format!("UPDATE {keyspace}.{table} SET {set} WHERE pk = ?"),
        };
        (cql, QueryValues::SimpleValues(values))
    }

    fn image(&self) -> Vec<cdrs_tokio::types::value::Value> {
        vec![self.item_json.into(), self.version.into()]
    }

    /// The image and version, with the claim cleared.
    fn write_and_release(&self) -> (String, QueryValues) {
        self.statement(
            "item_data = ?, version = ?, prepared_txn_id = null, prepared_txn_timestamp = null",
            self.image(),
        )
    }

    /// The image and version, with the claim left in place.
    fn write(&self) -> (String, QueryValues) {
        self.statement("item_data = ?, version = ?", self.image())
    }

    /// The claim cleared, the image left as it is.
    fn release(&self) -> (String, QueryValues) {
        self.statement(
            "prepared_txn_id = null, prepared_txn_timestamp = null",
            Vec::new(),
        )
    }
}

impl CassandraEngine {
    /// The rows a write from `old_item` to `new_item` adds after its base row,
    /// in the order they run: the synchronous index rows at `index_stamp`, a
    /// queue row per asynchronous GSI applied at `queue_stamp`, the TTL
    /// outbox and queue rows, and the stream record last, so a reader that
    /// acts on the record finds the index rows already written. Returns the
    /// units and the number of queue rows, whose workers the caller notifies
    /// once the write has run.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn write_effect_units(
        &self,
        data_keyspace: &str,
        key_info: &extenddb_core::types::TableKeyInfo,
        indexes: &[IndexMeta],
        old_item: Option<&Item>,
        new_item: &Item,
        sys_delay: u64,
        index_stamp: Option<i64>,
        queue_stamp: i64,
        ttl: Option<TtlWrite<'_>>,
        stream_stmt: Option<String>,
    ) -> Result<(Units, usize), StorageError> {
        let mut units = Units::default();
        let mut enqueued = 0;
        if !indexes.is_empty() {
            units.push_index_rows(
                data_keyspace,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                indexes,
                old_item,
                Some(new_item),
                sys_delay,
                index_stamp,
            )?;
            let mut queue = crate::cassandra_util::batch();
            enqueued = super::index::enqueue_async_indexes(
                &self.session,
                &mut queue,
                data_keyspace,
                key_info,
                indexes,
                old_item,
                Some(new_item),
                sys_delay,
                queue_stamp,
            )
            .await?;
            units.push_each(queue)?;
        }
        if let Some(ttl) = ttl {
            let mut rows = crate::cassandra_util::batch();
            if ttl.reconcile {
                super::ttl::add_ttl_reconciliation_mutation(
                    &mut rows,
                    data_keyspace,
                    key_info,
                    ttl.attribute,
                    new_item,
                )?;
            }
            if let Some(generation) = ttl.generation {
                super::ttl::add_ttl_queue_mutations(
                    &mut rows,
                    data_keyspace,
                    key_info,
                    ttl.attribute,
                    generation,
                    old_item,
                    Some(new_item),
                )?;
            }
            units.push_each(rows)?;
        }
        if let Some(stmt) = stream_stmt {
            units.push(stmt, QueryValues::SimpleValues(vec![]));
        }
        Ok((units, enqueued))
    }

    /// Run a claimed write: `base` and `effects` at `timestamp`, with the claim
    /// on the base row released.
    ///
    /// Within [`BATCH_BUDGET_BYTES`] this is one batch, the base row and its
    /// claim release first, so the write applies whole or not at all. Past
    /// the budget the base row cannot share a batch with any row of another
    /// partition key, and the write runs in order: the image with the claim
    /// kept, the effects, then the release. While the claim is held, a second
    /// writer and the TTL sweeper wait for the key as they do for the one
    /// batch, so no later write's stream record or index row lands before this
    /// write's, and no expiry reads the item halfway. Readers of the base row
    /// see the new image before its index rows and record land, as they do
    /// between the lightweight transaction and the batch of an unclaimed write.
    ///
    /// A failure after the image has landed leaves the item written with some
    /// of its effects missing, and the caller releases the claim and answers
    /// with the error, as for an unclaimed write whose batch fails. The TTL
    /// queue row is the effect nothing else rebuilds, so when the new image
    /// has an expiry the write first records a repair marker
    /// (`split_write_marker`) at `LOCAL_QUORUM`. The TTL worker reconciles the
    /// key from the item at quorum on every pass while the marker stands. The
    /// write hands the marker to the ordinary outbox once its batches have
    /// run, whether they landed or one failed; a marker a stopped process
    /// leaves expires after an hour.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_claimed_write(
        &self,
        base: &ClaimedBase<'_>,
        effects: Units,
        key_info: &extenddb_core::types::TableKeyInfo,
        new_item: &Item,
        ttl_attribute: Option<&str>,
        ttl_generation: Option<uuid::Uuid>,
        timestamp: i64,
    ) -> Result<(), StorageError> {
        let mut units = Units::default();
        let (cql, values) = base.write_and_release();
        units.push(cql, values);
        if units.bytes() + effects.bytes() <= BATCH_BUDGET_BYTES {
            units.append(effects);
            return self
                .run_units(base.keyspace, units, Some(timestamp), "occ_write batch")
                .await;
        }

        let repair = match (ttl_attribute, ttl_generation) {
            (Some(attribute), Some(generation)) => {
                match super::ttl::entry_for_item(key_info, new_item, attribute)? {
                    Some(entry) => Some(
                        self.record_split_write_marker(
                            base.keyspace,
                            key_info,
                            generation,
                            &entry.key_data,
                        )
                        .await?,
                    ),
                    None => None,
                }
            }
            _ => None,
        };
        let mut units = Units::default();
        let (cql, values) = base.write();
        units.push(cql, values);
        units.append(effects);
        let (cql, values) = base.release();
        units.push(cql, values);
        let result = self
            .run_units(base.keyspace, units, Some(timestamp), "occ_write batch")
            .await;
        if let Some(repair) = repair {
            repair.hand_over(self, base.keyspace).await;
        }
        result
    }
}
