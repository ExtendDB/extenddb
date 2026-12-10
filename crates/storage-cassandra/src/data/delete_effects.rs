// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The rows a delete removes or adds besides its base row, and the order a
//! delete runs them in once [`super::write_batches`] has to split them.
//!
//! A delete's index tombstones and TTL queue deletes are small, but each GSI
//! queue row and the stream record carry the old image, so the delete of a
//! large item reaches Cassandra's batch size threshold as a write does.
//!
//! Past the budget a delete first holds the row. On a table without TTL a
//! lightweight transaction makes the delete the row's owner if the row is
//! still at the version the delete read; on a TTL table the delete's TTL
//! claim is its hold. No writer, transaction PREPARE or TTL sweep takes a held
//! row, and a delete that loses the row before holding it has written nothing.
//! The delete then removes the item's index rows, its GSI queue rows, its TTL
//! queue row and its image in one batch built from the item's keys alone;
//! then writes the REMOVE record; then deletes the row, which ends the hold. A
//! failure before the first batch leaves the item and its index rows as they
//! were, and a failure after it leaves the item deleted with no REMOVE record.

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

    /// The effects and the base row's delete of an unclaimed delete. Returns
    /// the number of GSI queue rows written once the delete has run, and
    /// `None` when another owner took the row first, in which case it wrote
    /// nothing.
    ///
    /// While the effects and the stream record total at most
    /// [`BATCH_BUDGET_BYTES`] this is the delete as before: `fence`, the
    /// lightweight transaction that deletes the base row if it is still at the
    /// version read, then one batch with the tombstones one above that
    /// version (`version::delete_stamp`) and the record. Past it the delete
    /// holds the row at the version read and runs [`Self::run_held_delete`].
    /// The hold keeps every other writer off the row, so the tombstones take
    /// the same stamp as the one batch.
    pub(super) async fn run_unclaimed_delete<F>(
        &self,
        delete: &UnclaimedDelete<'_>,
        row: &ClaimedRow<'_>,
        fence: F,
    ) -> Result<Option<usize>, StorageError>
    where
        F: std::future::Future<Output = Result<bool, StorageError>>,
    {
        let keyspace = delete.keyspace;
        let stamp = super::version::delete_stamp(delete.version)?;
        let mut record = Units::default();
        if let Some(cql) =
            self.delete_record(keyspace, delete.key_info, delete.old_item, delete.stream)
        {
            record.push(cql, QueryValues::SimpleValues(vec![]));
        }
        let effects = DeleteEffects {
            keyspace,
            key_info: delete.key_info,
            indexes: delete.indexes,
            old_item: Some(delete.old_item),
            sys_delay: delete.sys_delay,
            index_stamp: Some(stamp),
            queue_stamp: stamp,
            ttl: None,
        };
        let (mut units, enqueued) = self.effects_of(&effects, false).await?;
        if units.bytes() + record.bytes() <= BATCH_BUDGET_BYTES {
            if !fence.await? {
                return Ok(None);
            }
            units.append(record);
            self.run_units(keyspace, units, None, "delete secondary effects")
                .await?;
            return Ok(Some(enqueued));
        }
        super::write_batches::fault::before_fence(keyspace).await;
        let hold = super::delete_item::delete_hold_id();
        if !self.hold_row(row, delete.version, hold).await? {
            return Ok(None);
        }
        let held = async {
            let (units, enqueued) = self.effects_of(&effects, true).await?;
            self.run_held_delete(row, units, record, None, Some(hold))
                .await?;
            Ok::<_, StorageError>(enqueued)
        }
        .await;
        match held {
            Ok(enqueued) => Ok(Some(enqueued)),
            Err(error) => {
                self.release_ttl_mutation_claim(delete.key_info, delete.key, Some(hold))
                    .await;
                Err(error)
            }
        }
    }

    /// The effects `effects` describes, from the old item's keys alone when
    /// `keys_only` ([`keys_of`]).
    async fn effects_of(
        &self,
        effects: &DeleteEffects<'_>,
        keys_only: bool,
    ) -> Result<(Units, usize), StorageError> {
        let keys = match effects.old_item {
            Some(item) if keys_only => Some(keys_of(item, effects)),
            _ => None,
        };
        self.delete_effect_units(
            effects.keyspace,
            effects.key_info,
            effects.indexes,
            keys.as_ref().or(effects.old_item),
            effects.sys_delay,
            effects.index_stamp,
            effects.queue_stamp,
            effects.ttl,
        )
        .await
    }

    /// Take `row` for `owner` if it is still at `version` and has no owner,
    /// for as long as a TTL claim lasts. Answers whether it applied.
    async fn hold_row(
        &self,
        row: &ClaimedRow<'_>,
        version: Option<i64>,
        owner: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        let (cql, values) = row.hold(version, owner);
        let result = crate::cassandra_util::query_lwt(&self.session, &cql, values)
            .await
            .map_err(|error| StorageError::Internal(format!("Hold the row: {error}")))?;
        crate::cassandra_util::lwt_applied(&result)
    }

    /// The base row's delete and the effects of a claimed delete of `row`, at
    /// the mutation timestamp pinned after the claim. Returns the number of
    /// GSI queue rows written.
    ///
    /// Within [`BATCH_BUDGET_BYTES`] this is one batch, the base row's delete
    /// first, as before. Past it the claim is the delete's hold, and the
    /// delete runs [`Self::run_held_delete`] with every batch at the pinned
    /// timestamp.
    pub(super) async fn run_claimed_delete(
        &self,
        row: &ClaimedRow<'_>,
        effects: &DeleteEffects<'_>,
        record: Option<String>,
        timestamp: i64,
        claim: Option<uuid::Uuid>,
    ) -> Result<usize, StorageError> {
        let mut base = Units::default();
        let (cql, values) = row.delete_row();
        base.push(cql, values);
        let mut after = Units::default();
        if let Some(record) = record {
            after.push(record, QueryValues::SimpleValues(vec![]));
        }
        let (units, enqueued) = self.effects_of(effects, false).await?;
        if base.bytes() + units.bytes() + after.bytes() <= BATCH_BUDGET_BYTES {
            base.append(units);
            base.append(after);
            self.run_units(row.keyspace, base, Some(timestamp), "Batch execution")
                .await?;
            return Ok(enqueued);
        }
        let (units, enqueued) = self.effects_of(effects, true).await?;
        self.run_held_delete(row, units, after, Some(timestamp), claim)
            .await?;
        Ok(enqueued)
    }

    /// The writes of a delete that holds `row` for `owner`, in order: one
    /// batch with `effects` and the delete of the item's image and version
    /// (the row then holds no item, which every read answers as absent, and
    /// keeps its owner); `record`; and the row's delete, a lightweight
    /// transaction conditioned on `owner`, which also deletes the owner. The
    /// batches carry `timestamp` when set (a TTL claim's pinned mutation
    /// timestamp), and Cassandra's otherwise.
    ///
    /// The first batch is one logged batch whatever its size, so the item and
    /// its index rows go together. Its statements carry keys only, and
    /// Cassandra refuses it only when those keys pass its threshold, which
    /// leaves the item as it was. A timestamp read from a host clock can sit
    /// below the cells of the item's last write, which a node's clock stamped;
    /// the row's delete takes a Paxos ballot above them, so the item is gone
    /// once it lands whatever the host clock reads.
    async fn run_held_delete(
        &self,
        row: &ClaimedRow<'_>,
        mut effects: Units,
        record: Units,
        timestamp: Option<i64>,
        owner: Option<uuid::Uuid>,
    ) -> Result<(), StorageError> {
        let (cql, values) = row.delete_image();
        effects.push(cql, values);
        let mut steps = vec![effects, record];
        let Some(owner) = owner else {
            let mut last = Units::default();
            let (cql, values) = row.delete_row();
            last.push(cql, values);
            steps.push(last);
            return self
                .run_sequence(row.keyspace, steps, timestamp, "delete")
                .await;
        };
        let run = steps.iter().filter(|units| !units.is_empty()).count();
        self.run_sequence(row.keyspace, steps, timestamp, "delete")
            .await?;
        if super::write_batches::fault::stops_at(row.keyspace, run).await {
            return Err(StorageError::Internal(format!(
                "delete: batch {run} stopped by a test hook"
            )));
        }
        let (cql, values) = row.delete_held(owner);
        let result = crate::cassandra_util::query_lwt(&self.session, &cql, values)
            .await
            .map_err(|error| StorageError::Internal(format!("Delete the held row: {error}")))?;
        if !crate::cassandra_util::lwt_applied(&result)? {
            // Only a hold that expired during a stall longer than its TTL lets
            // another owner in; that owner's write landed after this delete.
            tracing::warn!(
                table = row.table,
                "a held delete's row had another owner at its last step"
            );
        }
        Ok(())
    }
}

/// The inputs of a delete's index tombstones, GSI queue rows and TTL queue
/// delete ([`CassandraEngine::delete_effect_units`]).
pub(super) struct DeleteEffects<'a> {
    pub(super) keyspace: &'a str,
    pub(super) key_info: &'a TableKeyInfo,
    pub(super) indexes: &'a [IndexMeta],
    pub(super) old_item: Option<&'a Item>,
    pub(super) sys_delay: u64,
    pub(super) index_stamp: Option<i64>,
    pub(super) queue_stamp: i64,
    pub(super) ttl: Option<(&'a str, uuid::Uuid)>,
}

/// The attributes of `item` that its delete's effects read: the table's key,
/// each index's key and the TTL attribute. A GSI queue row of a delete
/// carries no new image, and the worker reads only these keys of the old one
/// to remove its row.
fn keys_of(item: &Item, effects: &DeleteEffects<'_>) -> Item {
    let named = |keys: &[extenddb_core::types::KeySchemaElement], name: &str| {
        keys.iter().any(|key| key.attribute_name == name)
    };
    item.iter()
        .filter(|(name, _)| {
            named(&effects.key_info.key_schema, name)
                || effects
                    .indexes
                    .iter()
                    .any(|index| named(&index.key_schema, name))
                || effects
                    .ttl
                    .is_some_and(|(attribute, _)| attribute == name.as_str())
        })
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

/// What an unclaimed delete removes: `old_item`, read at `version`, from the
/// table and its `indexes`, with a REMOVE record when `stream` is set.
pub(super) struct UnclaimedDelete<'a> {
    pub(super) keyspace: &'a str,
    pub(super) key_info: &'a TableKeyInfo,
    pub(super) indexes: &'a [IndexMeta],
    pub(super) key: &'a Item,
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
    /// The row's key in a `WHERE` clause, its values appended to `values`.
    fn key(&self, values: &mut Vec<cdrs_tokio::types::value::Value>) -> String {
        values.push(cdrs_tokio::types::value::Value::from(self.pk_text));
        match self.sk {
            Some((sk, sk_col)) => {
                values.push(super::index::sk_to_value(sk));
                format!("pk = ? AND {sk_col} = ?")
            }
            None => "pk = ?".to_owned(),
        }
    }

    /// `DELETE <columns> FROM` the row, every column when `columns` is empty.
    fn delete(&self, columns: &str) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let mut values = Vec::new();
        let key = self.key(&mut values);
        let cql = format!("DELETE {columns}FROM {keyspace}.{table} WHERE {key}");
        (cql, QueryValues::SimpleValues(values))
    }

    /// The row's delete, the owner with it.
    fn delete_row(&self) -> (String, QueryValues) {
        self.delete("")
    }

    /// The item's image and version, with the owner kept.
    fn delete_image(&self) -> (String, QueryValues) {
        self.delete("item_data, version ")
    }

    /// The lightweight transaction that deletes the row if `owner` still owns
    /// it.
    fn delete_held(&self, owner: uuid::Uuid) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let mut values = Vec::new();
        let key = self.key(&mut values);
        values.push(cdrs_tokio::types::value::Value::from(
            cdrs_tokio::types::value::Bytes::new(owner.as_bytes().to_vec()),
        ));
        let cql = format!("DELETE FROM {keyspace}.{table} WHERE {key} IF prepared_txn_id = ?");
        (cql, QueryValues::SimpleValues(values))
    }

    /// The lightweight transaction that makes `owner` the row's owner if the
    /// row is at `version` and has none, for as long as a TTL claim lasts.
    fn hold(&self, version: Option<i64>, owner: uuid::Uuid) -> (String, QueryValues) {
        let (keyspace, table) = (self.keyspace, self.table);
        let seconds = super::delete_item::TTL_REQUEST_CLAIM_SECONDS;
        let mut values = vec![
            cdrs_tokio::types::value::Value::from(cdrs_tokio::types::value::Bytes::new(
                owner.as_bytes().to_vec(),
            )),
            cdrs_tokio::types::value::Value::from(chrono::Utc::now().timestamp_millis()),
        ];
        let key = self.key(&mut values);
        values.push(super::version::fence_value(version));
        let cql = format!(
            "UPDATE {keyspace}.{table} USING TTL {seconds} \
             SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
             WHERE {key} IF version = ? AND prepared_txn_id = null"
        );
        (cql, QueryValues::SimpleValues(values))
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

    #[test]
    fn a_hold_takes_the_row_at_the_version_read_when_it_has_no_owner() {
        let sk = SortKeyValue::S("s1".to_owned());
        let owner = super::super::delete_item::delete_hold_id();
        let (cql, bound) = row(Some((&sk, "sk_s"))).hold(Some(5), owner);
        assert_eq!(
            cql,
            "UPDATE ks.items_t USING TTL 120 SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
             WHERE pk = ? AND sk_s = ? IF version = ? AND prepared_txn_id = null"
        );
        assert_eq!(values(&bound), 5);
        let (cql, bound) = row(None).hold(None, owner);
        assert!(cql.ends_with("WHERE pk = ? IF version = ? AND prepared_txn_id = null"));
        assert_eq!(values(&bound), 4);
    }

    #[test]
    fn a_held_row_is_deleted_only_while_its_owner_holds_it() {
        let sk = SortKeyValue::S("s1".to_owned());
        let owner = super::super::delete_item::delete_hold_id();
        let (cql, bound) = row(Some((&sk, "sk_s"))).delete_held(owner);
        assert_eq!(
            cql,
            "DELETE FROM ks.items_t WHERE pk = ? AND sk_s = ? IF prepared_txn_id = ?"
        );
        assert_eq!(values(&bound), 3);
        let (cql, bound) = row(None).delete_held(owner);
        assert_eq!(
            cql,
            "DELETE FROM ks.items_t WHERE pk = ? IF prepared_txn_id = ?"
        );
        assert_eq!(values(&bound), 2);
    }

    #[test]
    fn a_hold_is_told_apart_from_a_transaction_and_a_ttl_claim() {
        assert!(super::super::delete_item::is_delete_hold(
            super::super::delete_item::delete_hold_id()
        ));
        assert!(!super::super::delete_item::is_delete_hold(
            uuid::Uuid::new_v4()
        ));
    }
}
