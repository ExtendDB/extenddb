// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `StreamEngine` trait implementation for `SqliteEngine`.
//!
//! Shards, records, and the sequence counter all live in the one SQLite file,
//! so `init_stream_shards` (`stream_lifecycle.rs`) runs in the caller's
//! catalog transaction. Monotonic sequence numbers come from the
//! `seq_counters` table (there is no PostgreSQL sequence). Retention cleanup
//! compares a text cutoff computed in Rust in the millisecond shape of the
//! `created_at` column.

use extenddb_core::types::{DescribeStreamInput, StreamDescription, StreamRecord};
use extenddb_storage::error::StorageError;
use extenddb_storage::stream_lineage;
use extenddb_storage::util::{parse_stream_arn, shard_in_stream, stream_arn};
use extenddb_storage::{StreamEngine, StreamListResult, StreamRecordsResult};
use futures::future::BoxFuture;

use crate::sqlite_util::format_epoch_millis;
use crate::store::SqliteEngine;

/// Retention cutoff for `stream_records.created_at`: `now` minus
/// `retention_hours`, rendered in the column's own millisecond shape
/// (`2026-10-23T14:19:07.000Z`). The sweep compares text, so the cutoff has to
/// carry the same three fraction digits as the rows. An RFC 3339 cutoff drops
/// the fraction on a whole second (`...07Z`), and `Z` sorts after `.`, which
/// put every row of that second (`...07.000Z` to `...07.999Z`) before the
/// cutoff and deleted them up to 999 ms early.
fn retention_cutoff(now: time::OffsetDateTime, retention_hours: i64) -> String {
    let cutoff = now - time::Duration::hours(retention_hours);
    let cutoff_ms = cutoff
        .unix_timestamp()
        .saturating_mul(1_000)
        .saturating_add(i64::from(cutoff.millisecond()));
    format_epoch_millis(cutoff_ms)
}

/// Most stream records one retention cleanup statement deletes. Each statement
/// holds the engine write lock for its own duration only, so this bounds how
/// long a write waits behind the cleanup.
///
/// Measured with `stream_cleanup_bench`: release build, file database,
/// 100,000 expired records with a 500-byte payload each, three rounds per
/// size, on 16 cores with a one-minute load average of 31.1 at the start of
/// the run and 27.4 at the end. A 250-record statement held the lock for a
/// median of 7 to 8 ms and at most 234 to 309 ms, and a pass over the
/// 100,000 records took 10.5 to 14.8 s. A 500-record statement held it for a
/// median of 8 to 17 ms and at most 236 to 362 ms; a pass took 7.6 to 8.1 s.
/// A 1,000-record statement held it for a median of 20 to 22 ms and at most
/// 265 to 849 ms; a pass took 5.1 to 7.7 s. In the two runs of this shape
/// that included 250, the holds at 250 and 500 in the same round differed by
/// at most 11 ms at the median and 119 ms at the longest, less than the spread
/// between rounds at 500, and 250 made the pass 1.4 to 1.8 times longer. The
/// longest 500-record hold was 236 to 512 ms across three runs of this shape
/// and 931 ms in a run of 280,000 records during which the load fell from
/// 75.4 to 18.2. The single statement this replaces deleted 843 to 9,761
/// records per second in a soak run, which puts 500 records at 51 to 593 ms
/// and 1,000 at up to 1.19 s.
pub(crate) const STREAM_CLEANUP_BATCH_ROWS: u32 = 500;

/// One cleanup batch: the oldest `?2` records created before the cutoff `?1`.
/// The inner select reads `idx_stream_records_created` in index order, and the
/// outer delete finds each row by rowid.
pub(crate) const DELETE_EXPIRED_STREAM_RECORDS_BATCH: &str = "DELETE FROM stream_records \
     WHERE rowid IN (SELECT rowid FROM stream_records WHERE created_at < ?1 \
     ORDER BY created_at LIMIT ?2)";

/// Remove the streams of tables deleted before `cutoff`, then every shard
/// whose table is neither live nor a deleted table that kept its stream and
/// that has no record left. A table's shards are inserted in the transaction
/// that writes its row, so a shard with neither row has no table to come
/// back to. Its records expire through the batched sweep first, so deleting
/// the shard cascades none.
async fn delete_deleted_table_streams_before(
    pool: &sqlx::SqlitePool,
    cutoff: &str,
) -> Result<(), StorageError> {
    let internal = |e: sqlx::Error| StorageError::Internal(e.to_string());
    sqlx::query("DELETE FROM deleted_table_streams WHERE deleted_at < ?")
        .bind(cutoff)
        .execute(pool)
        .await
        .map_err(internal)?;
    sqlx::query(
        "DELETE FROM stream_shards \
         WHERE table_id NOT IN (SELECT table_id FROM tables) \
           AND table_id NOT IN (SELECT table_id FROM deleted_table_streams) \
           AND NOT EXISTS (SELECT 1 FROM stream_records r WHERE r.shard_id = stream_shards.shard_id)",
    )
    .execute(pool)
    .await
    .map_err(internal)?;
    Ok(())
}

impl SqliteEngine {
    /// The retention sweep with the clock passed in: renders the cutoff from
    /// `now`, deletes the rows before it in batches, then the streams of
    /// tables deleted before it, and returns the count of rows. The
    /// trait method calls this with the wall clock; tests call it with a fixed
    /// `now` so the production path is what runs. The trait method reads the
    /// clock before the first batch takes the lock, so a record written while
    /// the sweep waits for the lock is newer than the cutoff and stays.
    pub(crate) async fn cleanup_expired_stream_records_at(
        &self,
        now: time::OffsetDateTime,
        retention_hours: i64,
    ) -> Result<u64, StorageError> {
        // One cutoff for the whole run, so the batches delete exactly the
        // records that had expired when the run started.
        let cutoff = retention_cutoff(now, retention_hours);
        let (deleted, _) = self
            .delete_stream_records_before(&cutoff, STREAM_CLEANUP_BATCH_ROWS)
            .await?;
        {
            // D1: every writer holds the engine write lock.
            let _writer = self.write_lock.lock().await;
            delete_deleted_table_streams_before(&self.pool, &cutoff).await?;
        }
        Ok(deleted)
    }

    /// Delete the stream records whose `created_at` sorts before `cutoff`, at
    /// most `batch_rows` per statement, until a statement deletes fewer than
    /// `batch_rows`. Both sides are text in the column's shape. Returns the
    /// records deleted and the statements run.
    ///
    /// Each statement takes the engine write lock (D1) for itself and releases
    /// it before the next one. The lock is a FIFO tokio mutex, so a write that
    /// queued during a statement runs before the next statement, and waits for
    /// one batch instead of the whole cleanup.
    ///
    /// A statement that fails ends the run with its error. The statements
    /// before it stay committed, so a warning logs the records they deleted
    /// before the error is returned.
    pub(crate) async fn delete_stream_records_before(
        &self,
        cutoff: &str,
        batch_rows: u32,
    ) -> Result<(u64, u64), StorageError> {
        let batch_rows = batch_rows.max(1);
        let mut deleted = 0;
        let mut statements = 0;
        loop {
            let batch = match self.delete_stream_record_batch(cutoff, batch_rows).await {
                Ok(batch) => batch,
                Err(e) => {
                    tracing::warn!(
                        "Stream record cleanup stopped after deleting {deleted} record(s) \
                         in {statements} statement(s): {e}"
                    );
                    return Err(e);
                }
            };
            deleted += batch;
            statements += 1;
            if batch < u64::from(batch_rows) {
                return Ok((deleted, statements));
            }
        }
    }

    /// Run one cleanup batch under the engine write lock and return the
    /// records it deleted.
    pub(crate) async fn delete_stream_record_batch(
        &self,
        cutoff: &str,
        batch_rows: u32,
    ) -> Result<u64, StorageError> {
        // D1: every writer holds the engine write lock, here for one batch.
        let _writer = self.write_lock.lock().await;
        let result = sqlx::query(DELETE_EXPIRED_STREAM_RECORDS_BATCH)
            .bind(cutoff)
            .bind(i64::from(batch_rows))
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(result.rows_affected())
    }
}

impl StreamEngine for SqliteEngine {
    fn write_stream_record(
        &self,
        account_id: &str,
        record: &StreamRecord,
        shard_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_owned();
        let record = record.clone();
        let shard_id = shard_id.to_owned();
        let table_name = table_name.to_owned();
        Box::pin(async move {
            let record_json = serde_json::to_string(&record)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let table_id: String = sqlx::query_scalar(
                "SELECT table_id FROM tables WHERE account_id = ? AND table_name = ?",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let _writer = self.write_lock.lock().await;
            // created_at follows the record's own timestamp (whole seconds here,
            // since that is all the record carries), never a second clock read.
            let created_at = crate::sqlite_util::format_epoch_millis(
                record
                    .dynamodb
                    .approximate_creation_date_time
                    .saturating_mul(1_000),
            );
            sqlx::query(
                "INSERT INTO stream_records (sequence_number, shard_id, table_id, event_name, record_data, created_at) \
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(&record.dynamodb.sequence_number)
            .bind(&shard_id)
            .bind(&table_id)
            .bind(format!("{:?}", record.event_name))
            .bind(&record_json)
            .bind(created_at)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(())
        })
    }

    fn get_stream_records(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
        after_sequence: Option<&str>,
        limit: i64,
    ) -> BoxFuture<'_, StreamRecordsResult> {
        let account_id = account_id.to_owned();
        let stream_arn = stream_arn.to_owned();
        let shard_id = shard_id.to_owned();
        let after = after_sequence.map(str::to_owned);
        Box::pin(async move {
            let (table_name, stream_label) = parse_stream_arn(&stream_arn)?;
            // One query resolves the shard against the table the iterator's
            // ARN names (scoped to the caller's account) and reads its
            // records. The shard row is the driving row and the records are
            // LEFT JOINed, so a shard of the named table with no records
            // returns one row with a NULL record, and a shard that is not that
            // table's (another table, or another account) returns no rows at
            // all. The sequence bound sits in the join condition so the LEFT
            // JOIN keeps its one row for an idle shard. Whether the shard
            // belongs to the stream the ARN's label names is decided in Rust
            // from the table's label and the shard id (`shard_in_stream`),
            // with a second query for a legacy id only: whether the table has
            // a labelled shard.
            let rows: Vec<(String, Option<String>, String, Option<String>)> =
                if let Some(after) = &after {
                    sqlx::query_as(
                        "SELECT t.table_id, t.stream_label, s.shard_id, r.record_data \
                         FROM stream_shards s \
                         JOIN tables t ON t.table_id = s.table_id \
                         LEFT JOIN stream_records r \
                           ON r.shard_id = s.shard_id AND r.sequence_number > ? \
                         WHERE s.shard_id = ? AND t.account_id = ? AND t.table_name = ? \
                         ORDER BY r.sequence_number LIMIT ?",
                    )
                    .bind(after)
                    .bind(&shard_id)
                    .bind(&account_id)
                    .bind(&table_name)
                    .bind(limit)
                    .fetch_all(&self.pool)
                    .await
                } else {
                    sqlx::query_as(
                        "SELECT t.table_id, t.stream_label, s.shard_id, r.record_data \
                         FROM stream_shards s \
                         JOIN tables t ON t.table_id = s.table_id \
                         LEFT JOIN stream_records r ON r.shard_id = s.shard_id \
                         WHERE s.shard_id = ? AND t.account_id = ? AND t.table_name = ? \
                         ORDER BY r.sequence_number LIMIT ?",
                    )
                    .bind(&shard_id)
                    .bind(&account_id)
                    .bind(&table_name)
                    .bind(limit)
                    .fetch_all(&self.pool)
                    .await
                }
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let Some((table_id, table_label, row_shard_id, _)) = rows.first() else {
                return self
                    .deleted_stream_records(
                        &account_id,
                        &table_name,
                        &stream_label,
                        &shard_id,
                        after.as_deref(),
                        limit,
                    )
                    .await;
            };
            if !shard_in_stream(
                table_id,
                row_shard_id,
                table_label.as_deref(),
                &stream_label,
                || self.table_has_labelled_shard(table_id),
            )
            .await?
            {
                return Err(extenddb_storage::util::stream_does_not_exist());
            }

            let records: Vec<StreamRecord> = rows
                .into_iter()
                .filter_map(|(_, _, _, d)| d)
                .map(|d| {
                    serde_json::from_str(&d).map_err(|e| StorageError::Internal(e.to_string()))
                })
                .collect::<Result<_, _>>()?;
            let last = records.last().map(|r| r.dynamodb.sequence_number.clone());
            Ok((records, last))
        })
    }

    fn describe_stream(
        &self,
        account_id: &str,
        input: &DescribeStreamInput,
    ) -> BoxFuture<'_, Result<StreamDescription, StorageError>> {
        let account_id = account_id.to_owned();
        let stream_arn = input.stream_arn.clone();
        let limit = input.limit;
        let start = input.exclusive_start_shard_id.clone();
        Box::pin(async move {
            let (table_name, stream_label) = parse_stream_arn(&stream_arn)?;
            let (candidates, shards) = self
                .stream_candidates(&account_id, &table_name, &stream_label)
                .await?;
            let (table, ks_json) =
                stream_lineage::table_with_stream(&candidates, &shards, &stream_label)
                    .ok_or_else(|| extenddb_storage::util::stream_not_found(&stream_arn))?;
            let key_schema =
                serde_json::from_str(ks_json).map_err(|e| StorageError::Internal(e.to_string()))?;
            stream_lineage::describe_stream(
                stream_arn,
                table,
                key_schema,
                stream_label,
                &shards,
                limit,
                start.as_deref(),
            )
        })
    }

    fn list_streams(
        &self,
        account_id: &str,
        table_name: Option<&str>,
        limit: i64,
        exclusive_start_stream_arn: Option<&str>,
    ) -> BoxFuture<'_, StreamListResult> {
        let account_id = account_id.to_owned();
        let table_name = table_name.map(str::to_owned);
        let start_arn = exclusive_start_stream_arn.map(str::to_owned);
        Box::pin(async move {
            let start = start_arn.as_deref().map(parse_stream_arn).transpose()?;
            let mut tables = self.stream_table_rows(&account_id).await?;
            tables.extend(
                self.deleted_stream_rows(&account_id, None)
                    .await?
                    .into_iter()
                    .map(|(t, _)| t),
            );
            let shards = self.stream_shard_rows(&account_id, None).await?;
            stream_lineage::list_streams(
                &tables,
                &shards,
                table_name.as_deref(),
                limit,
                start,
                |t, l| stream_arn(&self.region, &account_id, t, l),
            )
        })
    }

    fn cleanup_expired_stream_records(
        &self,
        retention_hours: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        Box::pin(async move {
            self.cleanup_expired_stream_records_at(time::OffsetDateTime::now_utc(), retention_hours)
                .await
        })
    }

    fn assign_shard(
        &self,
        account_id: &str,
        table_name: &str,
        partition_key: &str,
    ) -> BoxFuture<'_, Result<String, StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        let partition_key = partition_key.to_owned();
        Box::pin(async move {
            let table_id: String = sqlx::query_scalar(
                "SELECT table_id FROM tables WHERE account_id = ? AND table_name = ?",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            // Only the open shards: they belong to the table's enabled stream.
            // A disabled stream's closed shards take no new records.
            let shards: Vec<(String,)> = sqlx::query_as(
                "SELECT shard_id FROM stream_shards \
                 WHERE table_id = ? AND ending_sequence_number IS NULL ORDER BY shard_id",
            )
            .bind(&table_id)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            if shards.is_empty() {
                return Err(StorageError::Internal(format!(
                    "No stream shards for table {table_name}"
                )));
            }
            let idx = (crc32fast::hash(partition_key.as_bytes()) as usize) % shards.len();
            Ok(shards[idx].0.clone())
        })
    }

    fn next_sequence_number(&self, _shard_id: &str) -> BoxFuture<'_, Result<String, StorageError>> {
        Box::pin(async move {
            let _writer = self.write_lock.lock().await;
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            sqlx::query("UPDATE seq_counters SET value = value + 1 WHERE name = 'stream'")
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let value: i64 =
                sqlx::query_scalar("SELECT value FROM seq_counters WHERE name = 'stream'")
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(format!("{value:021}"))
        })
    }

    fn validate_shard(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        let account_id = account_id.to_owned();
        let stream_arn = stream_arn.to_owned();
        let shard_id = shard_id.to_owned();
        Box::pin(async move {
            let (table_name, stream_label) = parse_stream_arn(&stream_arn)?;
            let (candidates, shards) = self
                .stream_candidates(&account_id, &table_name, &stream_label)
                .await?;
            stream_lineage::validate_shard(
                stream_lineage::table_with_stream(&candidates, &shards, &stream_label)
                    .map(|(t, _)| t),
                &stream_label,
                &shards,
                &shard_id,
            )
        })
    }

    fn latest_sequence_number(
        &self,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        let shard_id = shard_id.to_owned();
        Box::pin(async move {
            let row: Option<(String,)> = sqlx::query_as(
                "SELECT sequence_number FROM stream_records \
                 WHERE shard_id = ? ORDER BY sequence_number DESC LIMIT 1",
            )
            .bind(&shard_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(row.map(|(s,)| s))
        })
    }

    fn first_sequence_number_at_or_after(
        &self,
        shard_id: &str,
        at_ms: i64,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        let shard_id = shard_id.to_owned();
        Box::pin(async move {
            self.first_sequence_number_at_or_after_impl(&shard_id, at_ms)
                .await
        })
    }
}

impl SqliteEngine {
    /// `GetRecords` on a stream of a deleted table: the shard must be one of
    /// the stream `label`'s shards, among the deleted tables named
    /// `table_name`.
    async fn deleted_stream_records(
        &self,
        account_id: &str,
        table_name: &str,
        label: &str,
        shard_id: &str,
        after: Option<&str>,
        limit: i64,
    ) -> StreamRecordsResult {
        let candidates = self
            .deleted_stream_rows(account_id, Some(table_name))
            .await?;
        let mut shards = Vec::new();
        for (t, _) in &candidates {
            shards.extend(
                self.stream_shard_rows(account_id, Some(&t.table_id))
                    .await?,
            );
        }
        let table = stream_lineage::table_with_stream(&candidates, &shards, label).map(|(t, _)| t);
        stream_lineage::validate_shard(table, label, &shards, shard_id)
            .map_err(|_| extenddb_storage::util::stream_does_not_exist())?;
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT record_data FROM stream_records \
             WHERE shard_id = ? AND (? IS NULL OR sequence_number > ?) \
             ORDER BY sequence_number LIMIT ?",
        )
        .bind(shard_id)
        .bind(after)
        .bind(after)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        let records: Vec<StreamRecord> = rows
            .into_iter()
            .map(|(d,)| serde_json::from_str(&d).map_err(|e| StorageError::Internal(e.to_string())))
            .collect::<Result<_, _>>()?;
        let last = records.last().map(|r| r.dynamodb.sequence_number.clone());
        Ok((records, last))
    }

    /// Whether table `table_id` has a labelled shard row
    /// (`stream_lineage::labelled_shard_id_range`), which makes its legacy
    /// rows an earlier, closed stream (`util::shard_in_stream`).
    async fn table_has_labelled_shard(&self, table_id: &str) -> Result<bool, StorageError> {
        let (from, to) = stream_lineage::labelled_shard_id_range(table_id);
        let found: i64 = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM stream_shards \
             WHERE table_id = ? AND shard_id >= ? AND shard_id < ?)",
        )
        .bind(table_id)
        .bind(&from)
        .bind(&to)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(found != 0)
    }
}

#[cfg(test)]
mod retention_cutoff_tests;
