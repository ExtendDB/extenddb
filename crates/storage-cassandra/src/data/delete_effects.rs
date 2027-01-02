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
//! then writes the REMOVE record; then ends the hold. A delete without TTL
//! ends it by deleting the row. A claimed delete deletes its base row's cells
//! at the times a claimed delete within the budget uses (`ClaimedRowTimes`)
//! and releases the claim as that delete does, so one DeleteItem leaves the
//! same row at every item size. A failure before the first batch leaves the
//! item and its index rows as they were, and a failure after it leaves the
//! item deleted with no REMOVE record.

use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::error::StorageError;

use super::index::IndexMeta;
use super::write_batches::{BATCH_BUDGET_BYTES, Units};
use crate::CassandraEngine;

#[path = "claimed_row.rs"]
mod claimed_row;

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
        read: QueueRead,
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
            enqueued = match read {
                QueueRead::Size => {
                    super::index::size_async_indexes(
                        &mut queue,
                        keyspace,
                        key_info,
                        indexes,
                        old_item,
                        None,
                        sys_delay,
                        queue_stamp,
                    )
                    .await?
                }
                QueueRead::AfterItemWrite => {
                    super::index::enqueue_async_indexes(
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
                    .await?
                }
                QueueRead::AfterHold => {
                    super::index::enqueue_async_indexes_held(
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
                    .await?
                }
            };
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
    ) -> Option<(String, crate::stream_util::UnstoredSequence)> {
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
    /// version read, then one batch with the tombstones at that version and
    /// the record. Past it the delete holds the row at the version read and
    /// runs [`Self::held_delete_steps`], with the tombstones at the same stamp.
    /// A row with a null or counter version takes `version::delete_stamp`.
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
        // The tombstones and queue rows carry the version read on a row this
        // scheme wrote: every index row of that image carries at most that
        // version and a tombstone wins a tie, and a writer that took the row
        // in the meantime stores a later version, so it never ties with them
        // (`version::delete_stamp` for a null or counter version).
        let stamp = match delete.version {
            Some(read) if read >= super::version::CLOCK_VERSION_FLOOR => read,
            _ => super::version::delete_stamp(delete.version)?,
        };
        let mut record = Units::default();
        if let Some((cql, unstored)) =
            self.delete_record(keyspace, delete.key_info, delete.old_item, delete.stream)
        {
            record.push_record(cql, Some(unstored), &delete.key_info.account_id);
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
        // Sized without the GSI queue's read, which comes after the delete's
        // first write on either path (`index::enqueue_async_indexes`).
        let (sized, _) = self.effects_of(&effects, false, QueueRead::Size).await?;
        if sized.bytes() + record.bytes() <= BATCH_BUDGET_BYTES {
            if !fence.await? {
                return Ok(None);
            }
            let (mut units, enqueued) = self
                .effects_of(&effects, false, QueueRead::AfterItemWrite)
                .await?;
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
        // From here a request dropped before its writes start releases the
        // hold through the guard, and the writes run in the guard's task.
        let mut held =
            super::delete_item::HeldClaim::for_hold(self, delete.key_info, delete.key, hold);
        let planned = async {
            super::write_batches::fault::after_hold(keyspace).await;
            let stamps = self.held_at(row, hold).await?;
            let (units, enqueued) = self
                .effects_of(&effects, true, QueueRead::AfterHold)
                .await?;
            Ok::<_, StorageError>((self.held_delete_steps(row, units, record, stamps), enqueued))
        }
        .await;
        let (steps, enqueued) = match planned {
            Ok(planned) => planned,
            Err(error) => {
                held.release().await;
                return Err(error);
            }
        };
        let (engine, keyspace) = (self.clone(), row.keyspace.to_owned());
        held.commit_held(async move { engine.run_sequence(&keyspace, steps, "delete").await })
            .await?;
        Ok(Some(enqueued))
    }

    /// The effects `effects` describes, from the old item's keys alone when
    /// `keys_only` ([`keys_of`]), with the GSI queue read as `read` says.
    async fn effects_of(
        &self,
        effects: &DeleteEffects<'_>,
        keys_only: bool,
        read: QueueRead,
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
            read,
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

    /// The base row's delete and the effects of a claimed delete of `row`,
    /// which `held` holds. Returns the number of GSI queue rows written.
    ///
    /// The base row's cell deletes carry their own times (`ClaimedRowTimes`):
    /// no lower than their write times and `timestamp`, the mutation
    /// timestamp pinned after the claim at `pinned_at`. Within
    /// [`BATCH_BUDGET_BYTES`] the cell deletes, the effects and the record are
    /// one batch at `timestamp`. Past it the claim is the delete's hold: the
    /// cell deletes and the effects, built from the item's keys alone, are one
    /// batch, and the record a second, both at the time the item's cells are
    /// deleted at. Either way the claim is released once Cassandra's clock
    /// passes the cell deletes, and the writes and the release run in a task
    /// of their own, which the request awaits. A failure releases the claim.
    pub(super) async fn run_claimed_delete(
        &self,
        row: &ClaimedRow<'_>,
        effects: &DeleteEffects<'_>,
        record: Option<(String, crate::stream_util::UnstoredSequence)>,
        timestamp: i64,
        mut held: super::delete_item::HeldClaim,
        pinned_at: tokio::time::Instant,
    ) -> Result<usize, StorageError> {
        let mut after = Units::default();
        if let Some((cql, unstored)) = record {
            after.push_record(cql, Some(unstored), &effects.key_info.account_id);
        }
        let planned = async {
            let (sized, _) = self.effects_of(effects, false, QueueRead::Size).await?;
            // The base row's cell deletes, sized at the widest stamp.
            let mut base = Units::default();
            super::delete_item::ClaimedRowTimes {
                item: Some(i64::MAX),
                marker: Some(i64::MAX),
                partition_delete: row.sk.is_none().then_some(i64::MAX),
                claim: None,
            }
            .delete_base_row(row, &mut base);
            let split = base.bytes() + sized.bytes() + after.bytes() > BATCH_BUDGET_BYTES;
            let times = self.claimed_row_times(row, held.claim(), timestamp).await?;
            let (units, enqueued) = self
                .effects_of(effects, split, QueueRead::AfterHold)
                .await?;
            let mut base = Units::default();
            times.delete_base_row(row, &mut base);
            base.append(units);
            Ok::<_, StorageError>((split, base, times, enqueued))
        }
        .await;
        let (split, mut units, times, enqueued) = match planned {
            Ok(planned) => planned,
            Err(error) => {
                held.release().await;
                return Err(error);
            }
        };
        let (engine, keyspace) = (self.clone(), row.keyspace.to_owned());
        if split {
            // The item's cells go no lower than the pinned time, so this is
            // that time or the cells' write time when later. Index rows that
            // a claimed write from a host ahead stored at that later time are
            // deleted with the cells.
            let at = times.item.unwrap_or(timestamp).max(timestamp);
            let steps = vec![(units, Some(at)), (after, Some(at))];
            held.commit(
                async move { engine.run_sequence(&keyspace, steps, "delete").await },
                times,
                pinned_at,
            )
            .await?;
        } else {
            units.append(after);
            held.commit(
                async move {
                    engine
                        .run_units(&keyspace, units, Some(timestamp), "Batch execution")
                        .await
                },
                times,
                pinned_at,
            )
            .await?;
        }
        Ok(enqueued)
    }

    /// The stamps of a delete that holds `row` for `owner`, read at `SERIAL`
    /// with the hold: the hold's write time (the timestamp of the lightweight
    /// transaction that took it) and the write times of the item's image and
    /// version. Answers TransactionConflict when another owner holds the row.
    async fn held_at(
        &self,
        row: &ClaimedRow<'_>,
        owner: uuid::Uuid,
    ) -> Result<HeldStamps, StorageError> {
        let times = self
            .row_write_times(row, owner, crate::cassandra_util::Stmt::SerialRead)
            .await?;
        let at = times.owner;
        Ok(HeldStamps {
            image: at
                .max(times.item.unwrap_or(at))
                .max(times.version.unwrap_or(at)),
            row: at,
        })
    }

    /// The write times of `row`'s cells, read as `kind` says while `owner`
    /// holds the row: its owner's, its image's and version's, the
    /// `created_to_prepare` mark's, and on a table without a sort key the
    /// `partition_max_delete_timestamp` column's. Answers TransactionConflict
    /// when another owner holds the row, or none does.
    pub(super) async fn row_write_times(
        &self,
        row: &ClaimedRow<'_>,
        owner: uuid::Uuid,
        kind: crate::cassandra_util::Stmt,
    ) -> Result<RowWriteTimes, StorageError> {
        use cdrs_tokio::types::IntoRustByName as _;
        let columns = if row.sk.is_some() {
            "prepared_txn_id, WRITETIME(prepared_txn_id) AS owner_at, \
             WRITETIME(item_data) AS item_at, WRITETIME(version) AS version_at, \
             WRITETIME(created_to_prepare) AS marker_at"
        } else {
            "prepared_txn_id, WRITETIME(prepared_txn_id) AS owner_at, \
             WRITETIME(item_data) AS item_at, WRITETIME(version) AS version_at, \
             WRITETIME(created_to_prepare) AS marker_at, \
             WRITETIME(partition_max_delete_timestamp) AS partition_delete_at"
        };
        let found = super::select_by_pk_at(
            &self.session,
            row.keyspace,
            row.table,
            columns,
            row.pk_text,
            row.sk.map(|(sk, _)| sk),
            row.sk.map(|(_, sk_col)| sk_col),
            kind,
        )
        .await?;
        let times = found.and_then(|found| {
            let current: Option<uuid::Uuid> = found.get_by_name("prepared_txn_id").ok().flatten();
            let at = |name: &str| -> Option<i64> { found.get_by_name(name).ok().flatten() };
            at("owner_at")
                .filter(|_| current == Some(owner))
                .map(|owner_at| RowWriteTimes {
                    owner: owner_at,
                    item: at("item_at"),
                    version: at("version_at"),
                    marker: at("marker_at"),
                    partition_delete: at("partition_delete_at"),
                })
        });
        times.ok_or_else(|| {
            StorageError::TransactionConflict(
                "Item is being modified by a concurrent operation".to_owned(),
            )
        })
    }

    /// The writes of a delete without TTL that holds `row`, in order: one batch with
    /// `effects`, the delete of the item's image and version (the row then
    /// holds no item, which every read answers as absent, and keeps its
    /// owner) and the row's delete one below `stamps.row`, and the `record`,
    /// both at `stamps.image`; then the row's delete at `stamps.row`, which
    /// also deletes the owner. Statements that carry their own timestamp (the
    /// index tombstones of a delete without TTL, the row's delete below the
    /// hold) keep it.
    ///
    /// The row's delete below the hold removes every cell and the row marker
    /// written before the hold, a transaction's commit marks among them, and
    /// keeps the owner. A delete that stops after the first batch then leaves
    /// only the owner, which expires with the hold, and the key takes a
    /// transaction's PREPARE as an absent item's.
    ///
    /// The first batch is one logged batch whatever its size, so the item and
    /// its index rows go together. Its statements carry keys only, and
    /// Cassandra refuses it only when those keys pass its threshold, which
    /// leaves the item as it was.
    ///
    /// `stamps.row` is the hold's write time, a Paxos ballot above every
    /// earlier Paxos write of the row and below every later one, so the row's
    /// delete removes a transaction's row marker and the claim and never hides
    /// a later claim. `stamps.image` is that time or the write time of the
    /// item's cells when later: a claimed write stores its cells at its host's
    /// pinned clock, which can run ahead of the nodes', and a delete stamped
    /// below them would answer 200 and leave the item.
    fn held_delete_steps(
        &self,
        row: &ClaimedRow<'_>,
        mut effects: Units,
        record: Units,
        stamps: HeldStamps,
    ) -> Vec<(Units, Option<i64>)> {
        let (cql, values) = row.delete_image();
        effects.push(cql, values);
        let (cql, values) = row.delete_row_at(stamps.row - 1);
        effects.push(cql, values);
        let mut last = Units::default();
        let (cql, values) = row.delete_row();
        last.push(cql, values);
        vec![
            (effects, Some(stamps.image)),
            (record, Some(stamps.image)),
            (last, Some(stamps.row)),
        ]
    }
}

/// The write times of a held row's cells
/// ([`CassandraEngine::row_write_times`]), in microseconds.
pub(super) struct RowWriteTimes {
    /// The owner's: the Paxos ballot of the hold or claim.
    pub(super) owner: i64,
    pub(super) item: Option<i64>,
    pub(super) version: Option<i64>,
    /// `created_to_prepare`'s, which only transactions write.
    pub(super) marker: Option<i64>,
    /// `partition_max_delete_timestamp`'s, on a table without a sort key.
    pub(super) partition_delete: Option<i64>,
}

/// The write timestamps of a held delete's steps ([`CassandraEngine::held_at`]).
#[derive(Clone, Copy)]
pub(super) struct HeldStamps {
    /// The first batch's and the record's: the later of the hold's write time
    /// and the item's cells'.
    pub(super) image: i64,
    /// The row's delete: the hold's write time.
    pub(super) row: i64,
}

pub(super) use super::index::QueueRead;
pub(super) use claimed_row::ClaimedRow;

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
