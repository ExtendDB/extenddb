// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The in-catalog backup format on SQLite: its `LegacyBackupReader`.
//!
//! A backup snapshots every item's `item_data` into `backup_items` and the
//! table's definition (secondary indexes, billing mode and throughput, table
//! class, encryption, and for `DescribeBackup` only TTL and stream settings
//! and the table's creation time) into `backup_definitions`.
//!
//! RestoreTableFromBackup receives the target's `CreateTableInput` already
//! resolved and validated by the engine. It creates the target CREATING and
//! registers the restore, with its job record (RUNNING, `kind = legacy`, the
//! claim's generation), in one write transaction, returns, and copies the
//! snapshot in a detached task, filling the secondary indexes as it goes in
//! bounded batches while a heartbeat refreshes the record. The task flips
//! the target ACTIVE and the record DONE in one transaction, or marks the
//! record FAILED and removes the target if the copy fails; a target a
//! process exit left CREATING is removed by the engine's reconciler once its
//! record's heartbeat is stale, and a restart ages every record of the
//! stopped process at startup so that happens on the first cycle.
//!
//! A create commits a CREATING `backups` row before its copy and holds an
//! in-process slot for the row's life; a CREATING row whose slot no task
//! holds (a create that died, or one of a process that stopped) is what
//! `abandoned_creating_backups` reports for the reconciler to remove. Its
//! `stale_after` plays no part on this backend: a slot no task holds is
//! proof of death, and `backups` has no heartbeat column to age. The
//! reader's `delete` of such a row removes the row whole, with its items and
//! definition, and leaves no DELETED tombstone: a backup that never finished
//! was never visible as one, and a DELETED row would describe one. The
//! engine's DeleteBackup reaches the same `delete` for a legacy ARN, so in
//! the window before the reconciler's next cycle a client's DeleteBackup of
//! a backup ListBackups shows CREATING answers DELETED (the row is removed),
//! where main answered BackupNotFound; the service's BackupInUse for a
//! CREATING backup is the catalog-index row's rule, not this reader's.
//!
//! `extenddb backup migrate-legacy` reads a backup through `items`, keyset
//! batches on `backup_items.id` as the restore's copy reads them, and ends
//! with `replace_with_index_row`: one write transaction under the engine
//! write lock that inserts the catalog index row and deletes the `backups`
//! row with its items and definition, so a DELETED `backups` row is always
//! a DeleteBackup's (`holder_status` and `list_deleted` read them). A
//! backup with no definition (taken before catalog 0.0.4) is opened with an
//! unknown vector state, since this backend recorded vector indexes only in
//! the definition.
//!
//! A restore's heartbeat runs every
//! [`JOB_HEARTBEAT_INTERVAL`](extenddb_storage::backup_catalog::JOB_HEARTBEAT_INTERVAL),
//! the one constant every backend's heartbeat loop reads and the stale floor
//! is computed from (`[backup] heartbeat_interval_secs` reaches the backends
//! in a later release), under the engine write lock, as every writer does,
//! so a long write transaction delays it; the stale window the reconciler
//! waits (`stale_job_after_secs`, at least three heartbeats) is what absorbs
//! that.
//!
//! A create holds one of [`backup_server_slot_count`] server slots for its
//! snapshot's life, besides the engine's `max_concurrent_jobs` permit it
//! arrives with. The slot stays until a later release folds it into
//! `max_concurrent_jobs`: it is what bounds the pooled connections a flood
//! of snapshot opens holds, and the two bounds can differ. A create whose
//! slot is not free is refused at once with the one `LimitExceededException`
//! text ([`limit_exceeded_message`]), as the engine's permit refuses, rather
//! than waiting for one: a queued create would hold nothing yet, but the
//! caller would learn nothing for as long as it waited.

use extenddb_core::types::{
    AttributeDefinition, BackupDescription, BackupDetails, BackupSummary, GsiInput, Item,
    KeySchemaElement, LsiInput, Projection, SourceTableDetails, StreamSpecification,
    TableDescription, TimeToLiveDescription, TimeToLiveStatus,
};
use extenddb_storage::backup_catalog::{
    AbandonedLegacyBackup, BackupRow, BackupStatus, JOB_HEARTBEAT_INTERVAL, JobBound, JobClaim,
    JobStatus, LegacyBackupItems, LegacyBackupKey, Replaced, StatusFields, StoreIdentity,
    WriteOutcome, limit_exceeded_message, new_generation,
};
use extenddb_storage::backup_definition::{
    BACKUP_DEFINITION_VERSION, BackupTableDefinition, COPY_BATCH_BYTES, COPY_BATCH_ITEMS,
    LegacyVectorState, throughput_from_catalog,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, parse_sk, sk_column_n};
use extenddb_storage::{BackupRestoreSource, JobPermit, LegacyBackupReader, RestoreRequest};
use futures::future::BoxFuture;

use crate::backup_catalog::{JobSlots, SqliteJobClaim, generation_column, legacy_backup_slot_key};
use crate::create_table::RestoreRegistration;
use crate::data::{
    BoundValue, all_sort_key_info, data_table_name, index_table_name, insert_index_row_multi,
    item_fits_index, project_item_for_index, sk_bound,
};
use crate::sqlite_util::{
    format_epoch_seconds, table_creation_epoch_seconds, timestamp_epoch_seconds as ts_to_epoch,
};
use crate::store::SqliteEngine;

/// Upper limit on [`backup_server_slot_count`].
const BACKUP_SERVER_SLOTS_MAX: usize = 16;

/// Backups and table snapshots the whole process may run at once, across
/// accounts. The formula is stated once, on `SqliteConfig::pool_size`
/// (`config.rs`); this computes it.
///
/// A file-backed backup holds one pooled connection for its whole duration
/// (the WAL snapshot its items are read from) and its batches and final
/// commit take a second one, under the engine write lock, so at most one
/// backup writes at a time: `n` running backups hold `n + 1` connections.
/// Without a bound, enough concurrent CreateBackups (16 threads of one
/// tenant on the default pool of 10) hold every connection, and every other
/// request, every other tenant's reads included, waits for the pool's
/// 30 s acquire timeout and answers an internal error for as long as the
/// flood lasts. This keeps at least half the pool free for them.
pub(crate) fn backup_server_slot_count(pool_size: u32) -> usize {
    usize::try_from(pool_size / 2)
        .unwrap_or(usize::MAX)
        .saturating_sub(1)
        .clamp(1, BACKUP_SERVER_SLOTS_MAX)
}

/// The pool a server needs so that [`backup_server_slot_count`] admits every
/// job `backup.max_concurrent_jobs` admits: `pool_size` when its slot count
/// already meets the jobs, else the smallest pool whose slot count does, the
/// slot cap included (the rule is stated once, on `SqliteConfig::pool_size`).
/// The in-memory pool is not sized by this: it has one connection by nature.
pub(crate) fn pool_size_for_jobs(pool_size: u32, max_concurrent_jobs: usize) -> u32 {
    let wanted = max_concurrent_jobs.min(BACKUP_SERVER_SLOTS_MAX);
    if backup_server_slot_count(pool_size) >= wanted {
        return pool_size;
    }
    let slots = u32::try_from(wanted).unwrap_or(u32::MAX);
    slots.saturating_add(1).saturating_mul(2)
}

/// The warning a server logs when [`pool_size_for_jobs`] raised its pool:
/// both numbers, the raised pool's slot count, and what the slots admit.
/// With the jobs within the slot cap the slots admit every job the
/// `max_concurrent_jobs` permit admits; over it the slots are capped at
/// [`BACKUP_SERVER_SLOTS_MAX`], and the line says which jobs the slot bound
/// refuses (the limits document's "above 16 jobs a 17th concurrent job is
/// refused by the slot").
pub(crate) fn pool_raise_message(
    pool_size: u32,
    for_jobs: u32,
    max_concurrent_jobs: usize,
) -> String {
    let slots = backup_server_slot_count(for_jobs);
    let admits = if slots < max_concurrent_jobs {
        format!(
            "the slots are capped at {BACKUP_SERVER_SLOTS_MAX}, so jobs {} to \
             {max_concurrent_jobs} are refused by the slot bound",
            slots + 1
        )
    } else {
        "the slot bound refuses no job the max_concurrent_jobs permit admitted".to_owned()
    };
    format!(
        "SQLite pool_size {pool_size} raised to {for_jobs} for backup.max_concurrent_jobs = \
         {max_concurrent_jobs}: a pool of {for_jobs} has {slots} server slots, one per running \
         backup job, so {admits}"
    )
}

/// How the slot refusal names its bound, beside the number: the engine's
/// `max_concurrent_jobs` refusal carries the same text with its own name, so
/// an operator can tell which bound a request met. The shared text reads
/// "the <name> bound", so the name is the setting the count derives from and
/// a qualifier, with no comma: "the [storage.sqlite] pool_size snapshot-slot
/// bound".
pub(crate) const BACKUP_SERVER_SLOTS_NAME: &str = "[storage.sqlite] pool_size snapshot-slot";

/// Take a server slot for a backup or a table snapshot (`snapshot_engine.rs`)
/// without waiting; `LimitExceeded`, in the one text every job refusal
/// carries, naming this bound, when none is free. The slots are shared, so with snapshots
/// holding every slot a `CreateBackup` is refused with no backup running.
pub(crate) fn acquire_backup_permit(
    slots: &std::sync::Arc<tokio::sync::Semaphore>,
    slot_count: usize,
) -> Result<tokio::sync::OwnedSemaphorePermit, StorageError> {
    use tokio::sync::TryAcquireError;
    std::sync::Arc::clone(slots)
        .try_acquire_owned()
        .map_err(|e| match e {
            TryAcquireError::NoPermits => {
                StorageError::LimitExceeded(limit_exceeded_message(JobBound::Counted {
                    name: BACKUP_SERVER_SLOTS_NAME,
                    limit: slot_count,
                }))
            }
            TryAcquireError::Closed => StorageError::Internal(format!("backup slot: {e}")),
        })
}

/// Read the next batch of `(cursor, item_data)` from `table` after
/// `last_cursor`, restricted by `filter` (a fixed SQL condition with one `?`
/// bound to `filter_arg`, or `None`). `cursor` is `rowid` for immutable source
/// table snapshots and `id` for backup_items, whose values survive VACUUM.
///
/// Two statements: the first reads only row lengths, so the batch can be cut
/// to the byte budget before any item text is loaded. Both run in the caller's
/// transaction, so no row appears or moves between them.
async fn next_batch(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    table: &str,
    cursor: &str,
    filter: Option<(&str, &str)>,
    last_cursor: i64,
) -> Result<Vec<(i64, String)>, StorageError> {
    let (cond, arg) = filter.map_or(("1 = 1", None), |(c, a)| (c, Some(a)));
    let sizes_sql = format!(
        "SELECT {cursor}, length(CAST(item_data AS BLOB)) FROM {table} \
         WHERE {cond} AND {cursor} > ? ORDER BY {cursor} LIMIT ?"
    );
    let mut q = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(sizes_sql));
    if let Some(a) = arg {
        q = q.bind(a);
    }
    let sizes = q
        .bind(last_cursor)
        .bind(i64::try_from(COPY_BATCH_ITEMS).unwrap_or(i64::MAX))
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
    let Some(&(first, _)) = sizes.first() else {
        return Ok(Vec::new());
    };
    let mut upto = first;
    let mut bytes: usize = 0;
    for &(value, len) in &sizes {
        let len = usize::try_from(len).unwrap_or(usize::MAX);
        if value != first && bytes.saturating_add(len) > COPY_BATCH_BYTES {
            break;
        }
        bytes = bytes.saturating_add(len);
        upto = value;
    }
    let rows_sql = format!(
        "SELECT {cursor}, item_data FROM {table} \
         WHERE {cond} AND {cursor} > ? AND {cursor} <= ? ORDER BY {cursor}"
    );
    let mut q = sqlx::query_as::<_, (i64, String)>(sqlx::AssertSqlSafe(rows_sql));
    if let Some(a) = arg {
        q = q.bind(a);
    }
    q.bind(last_cursor)
        .bind(upto)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)
}

fn db_err(e: sqlx::Error) -> StorageError {
    StorageError::Internal(e.to_string())
}

fn parse_json<T: serde::de::DeserializeOwned>(s: &str, what: &str) -> Result<T, StorageError> {
    serde_json::from_str(s).map_err(|e| StorageError::Internal(format!("{what}: {e}")))
}

/// `SourceTableDetails.TableCreationDateTime` of a backup: the table's
/// stored creation time at `CreateBackup`, which the definition records
/// (`recorded`) and which `DynamoDB` keeps after the table is deleted,
/// converted as `DescribeTable` converts it. A backup whose definition does
/// not record it, one taken by an earlier release, reports the time of the
/// table's row (`table_row`) while the table exists, and the backup's own
/// creation time once it is gone.
fn source_table_creation(recorded: Option<&str>, table_row: Option<&str>, backup: f64) -> f64 {
    recorded
        .or(table_row)
        .map_or(backup, table_creation_epoch_seconds)
}

/// A secondary index of a restore target, as the copy needs it.
struct RestoreIndex {
    table: String,
    key_schema: Vec<KeySchemaElement>,
    projection: Projection,
}

impl SqliteEngine {
    /// Read the parts of a table's definition a restore recreates.
    async fn capture_table_definition(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        table_id: &str,
    ) -> Result<BackupTableDefinition, StorageError> {
        #[allow(clippy::type_complexity)]
        let (billing_mode, pt, table_class, sse, on_demand, ttl_attribute, stream, created): (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
        ) = sqlx::query_as(
            "SELECT billing_mode, provisioned_throughput, table_class, sse_specification, \
             on_demand_throughput, ttl_attribute, stream_specification, creation_date_time \
             FROM tables WHERE table_id = ?",
        )
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;

        let rows: Vec<(String, String, String, String, Option<String>)> = sqlx::query_as(
            "SELECT index_name, index_type, key_schema, projection, provisioned_throughput \
             FROM indexes WHERE table_id = ? ORDER BY index_name",
        )
        .bind(table_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        let mut gsis = Vec::new();
        let mut lsis = Vec::new();
        for (index_name, index_type, ks, proj, ipt) in rows {
            let key_schema: Vec<KeySchemaElement> = parse_json(&ks, "index key schema")?;
            let projection: Projection = parse_json(&proj, "index projection")?;
            if index_type == "LSI" {
                lsis.push(LsiInput {
                    index_name,
                    key_schema,
                    projection,
                });
            } else {
                let ipt: Option<serde_json::Value> = ipt
                    .as_deref()
                    .map(|s| parse_json(s, "index throughput"))
                    .transpose()?;
                gsis.push(GsiInput {
                    index_name,
                    key_schema,
                    projection,
                    provisioned_throughput: throughput_from_catalog(ipt.as_ref()),
                    warm_throughput: None,
                });
            }
        }

        let vector_index_names: Vec<String> = sqlx::query_scalar(
            "SELECT index_name FROM vector_indexes WHERE table_id = ? ORDER BY index_name",
        )
        .bind(table_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let pt: Option<serde_json::Value> = pt
            .as_deref()
            .map(|s| parse_json(s, "throughput"))
            .transpose()?;
        Ok(BackupTableDefinition {
            version: BACKUP_DEFINITION_VERSION,
            billing_mode,
            provisioned_throughput: throughput_from_catalog(pt.as_ref()),
            global_secondary_indexes: gsis,
            local_secondary_indexes: lsis,
            table_class,
            sse_specification: sse.as_deref().map(|s| parse_json(s, "sse")).transpose()?,
            on_demand_throughput: on_demand
                .as_deref()
                .map(|s| parse_json(s, "on-demand throughput"))
                .transpose()?,
            vector_index_names,
            // What DescribeTimeToLive reports for the table at this instant.
            time_to_live: Some(match ttl_attribute {
                Some(attr) => TimeToLiveDescription {
                    time_to_live_status: TimeToLiveStatus::Enabled,
                    attribute_name: Some(attr),
                },
                None => TimeToLiveDescription {
                    time_to_live_status: TimeToLiveStatus::Disabled,
                    attribute_name: None,
                },
            }),
            // As DescribeTable reports it: the stored specification, if any.
            stream_specification: stream
                .as_deref()
                .map(|s| parse_json::<StreamSpecification>(s, "stream specification"))
                .transpose()?,
            table_creation_date_time: Some(created),
        })
    }

    /// Copy a backup's items into a freshly created restore target and fill
    /// its secondary indexes, inside the caller's write transaction.
    ///
    /// Every key column is derived from the item (all HASH parts into `pk`,
    /// each RANGE part into its typed column), and each row is a plain
    /// INSERT, so two backup rows for one key fail the restore instead of
    /// collapsing into one item. Items are read and written in byte-bounded
    /// batches, each in its own write transaction, and in the last one the
    /// job record is marked DONE, conditioned on `generation`, and the
    /// target flipped to ACTIVE. Returns the number of items copied.
    async fn copy_backup_items(
        &self,
        desc: &TableDescription,
        backup_arn: &str,
        generation: u64,
    ) -> Result<i64, StorageError> {
        let ddb_table = data_table_name(&desc.table_id);
        let sort_keys = all_sort_key_info(&desc.key_schema, &desc.attribute_definitions);
        let mut cols = vec!["pk".to_owned()];
        cols.extend(
            sort_keys
                .iter()
                .enumerate()
                .map(|(i, &(_, t))| sk_column_n(i, t)),
        );
        cols.push("item_data".to_owned());
        let insert_sql = format!(
            "INSERT INTO {ddb_table} ({}) VALUES ({})",
            cols.join(", "),
            vec!["?"; cols.len()].join(", ")
        );

        let index_rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT index_id, key_schema, projection FROM indexes WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        let mut indexes = Vec::with_capacity(index_rows.len());
        for (index_id, ks, proj) in index_rows {
            indexes.push(RestoreIndex {
                table: index_table_name(&index_id),
                key_schema: parse_json(&ks, "index key schema")?,
                projection: parse_json(&proj, "index projection")?,
            });
        }
        let base_sks = all_sort_key_info(&desc.key_schema, &desc.attribute_definitions);

        let mut last_rowid: i64 = 0;
        let mut count: i64 = 0;
        loop {
            // One write transaction per batch, so other writers on the server
            // wait for a batch rather than the whole restore. The target is
            // CREATING throughout, which refuses every data-plane request, so
            // no one sees it part-filled. Each batch first re-checks, under
            // the write lock, that the backup is still AVAILABLE (DeleteBackup
            // removes its rows and marks it DELETED in one transaction) and
            // that the target is still this restore's, under this generation.
            let _writer = self.write_lock.lock().await;
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_err)?;
            Self::ensure_restore_can_continue(&mut tx, desc, backup_arn, generation).await?;
            let batch = next_batch(
                &mut tx,
                "backup_items",
                "id",
                Some(("backup_arn = ?", backup_arn)),
                last_rowid,
            )
            .await?;
            let Some(&(tail, _)) = batch.last() else {
                // The job record DONE, only while it is RUNNING under this
                // generation, and the table ACTIVE only from CREATING, which
                // the check above confirmed under the same lock. A record
                // another claim took over leaves the table to that owner.
                // ItemCount and TableSizeBytes are 0 at ACTIVE, as the service
                // reports a restored table; the size refresh worker rewrites
                // both from the restored rows.
                let activated = crate::restore_engine::activate_restore_target(
                    &mut tx,
                    &desc.table_id,
                    generation,
                    0,
                    0,
                    Some(count),
                )
                .await?;
                if !activated.record {
                    tx.rollback().await.map_err(db_err)?;
                    return Err(StorageError::TableNotFound(format!(
                        "restore of {backup_arn} into {} did not complete: its job record \
                         passed to another owner",
                        desc.table_name
                    )));
                }
                tx.commit().await.map_err(db_err)?;
                return Ok(count);
            };
            last_rowid = tail;
            for (_, item_json) in &batch {
                let item: Item = parse_json(item_json, "backup item")?;
                let mut values = vec![BoundValue::Text(composite_pk_to_text(
                    &item,
                    &desc.key_schema,
                )?)];
                for &(name, sk_type) in &sort_keys {
                    let value = item.get(name).ok_or_else(|| {
                        StorageError::Internal(format!(
                            "backup {backup_arn} has an item without sort key {name}"
                        ))
                    })?;
                    values.push(sk_bound(&parse_sk(value, sk_type)?));
                }
                values.push(BoundValue::Text(item_json.clone()));
                let mut q = sqlx::query(sqlx::AssertSqlSafe(insert_sql.as_str()));
                for v in values {
                    q = crate::data::bind_bound!(q, v);
                }
                q.execute(&mut *tx).await.map_err(db_err)?;

                for idx in &indexes {
                    if !item_fits_index(&item, &idx.key_schema, &desc.attribute_definitions) {
                        continue;
                    }
                    let idx_sks = all_sort_key_info(&idx.key_schema, &desc.attribute_definitions);
                    let projected = project_item_for_index(
                        &item,
                        &idx.key_schema,
                        &desc.key_schema,
                        &idx.projection,
                    );
                    insert_index_row_multi(
                        &mut tx,
                        &idx.table,
                        &item,
                        &projected,
                        &idx.key_schema,
                        &desc.key_schema,
                        &idx_sks,
                        &base_sks,
                    )
                    .await?;
                }
                count += 1;
            }
            tx.commit().await.map_err(db_err)?;
        }
    }

    /// Fail a restore whose backup was deleted, whose target is no longer the
    /// one it created, or whose job record is no longer RUNNING under
    /// `generation`.
    async fn ensure_restore_can_continue(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        desc: &TableDescription,
        backup_arn: &str,
        generation: u64,
    ) -> Result<(), StorageError> {
        let available: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM backups WHERE backup_arn = ? \
             AND backup_status = 'AVAILABLE')",
        )
        .bind(backup_arn)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;
        if !available {
            return Err(StorageError::Validation(format!(
                "Backup not found: {backup_arn}"
            )));
        }
        let still_target: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM tables t \
             JOIN table_restores r ON r.table_id = t.table_id \
             WHERE t.table_id = ? AND r.source_backup_arn = ? \
             AND t.table_status = 'CREATING' AND t.status_transition_at IS NULL \
             AND r.status = 'RUNNING' AND r.owner_generation = ?)",
        )
        .bind(&desc.table_id)
        .bind(backup_arn)
        .bind(generation_column(generation))
        .fetch_one(&mut **tx)
        .await
        .map_err(db_err)?;
        if !still_target {
            return Err(StorageError::TableNotFound(format!(
                "restore of {backup_arn} into {} did not complete: the table was deleted \
                 while it was being restored",
                desc.table_name
            )));
        }
        Ok(())
    }

    /// The detached half of RestoreTableFromBackup: copy the backup into the
    /// registered CREATING target while the claim heartbeats the job record,
    /// which flips it ACTIVE and the record DONE in the copy's last batch, or
    /// mark the record FAILED and remove the target if the copy fails. Logs
    /// either outcome.
    #[allow(
        clippy::disallowed_methods,
        reason = "runs in the task LegacyBackupReader::restore spawns; restore's only caller is \
                  the engine's backup runtime, which the wasm build does not compile"
    )]
    async fn finish_restore(
        &self,
        desc: &TableDescription,
        backup_arn: &str,
        claim: &SqliteJobClaim,
    ) {
        let target = &desc.table_name;
        let started = std::time::Instant::now();
        let outcome = {
            let copy = self.copy_backup_items(desc, backup_arn, claim.generation());
            let heartbeat = claim.heartbeat_loop(JOB_HEARTBEAT_INTERVAL);
            tokio::select! {
                copied = copy => copied,
                lost = heartbeat => {
                    tracing::error!(
                        "restore of {backup_arn} into table '{target}': the claim lost its \
                         heartbeat ({lost}); stopping the copy"
                    );
                    Err(StorageError::Internal(format!("claim lost: {lost}")))
                }
            }
        };
        let e = match outcome {
            Ok(items) => {
                tracing::info!(
                    "restore of {backup_arn} into table '{target}' finished: {items} items in \
                     {:.3}s; the table is ACTIVE",
                    started.elapsed().as_secs_f64()
                );
                return;
            }
            Err(e) => e,
        };
        // The target must not stay behind: it is CREATING with no scheduled
        // transition, so nothing else would move it on, and the name would
        // stay taken. The job record is marked FAILED first, conditioned on
        // the generation and on RUNNING; only if that matched is the target
        // removed (which cascades the record). A record another generation
        // owns means its holder owns the target, and nothing further is
        // touched.
        let failed = StatusFields {
            failure_reason: Some(e.to_string()),
            completed: true,
            ..StatusFields::default()
        };
        match claim
            .set_status(JobStatus::Running, JobStatus::Failed, &failed)
            .await
        {
            Ok(WriteOutcome::Matched) => {}
            Ok(_) => {
                tracing::warn!(
                    "restore of {backup_arn} into table '{target}' ended with \"{e}\"; its job \
                     record was no longer RUNNING under this claim, so the target ({}) was \
                     left to its owner",
                    desc.table_id
                );
                return;
            }
            Err(write) => {
                tracing::error!(
                    "restore of {backup_arn} into table '{target}' failed ({e}), and its job \
                     record could not be marked FAILED ({write}); the reconciler removes the \
                     target once its heartbeat is stale"
                );
                return;
            }
        }
        tracing::error!(
            "restore of {backup_arn} into table '{target}' failed, removing the partial \
             table: {e}"
        );
        match self.abort_restore(&desc.table_id).await {
            Ok(true) => tracing::info!(
                "removed partially restored table '{target}' ({})",
                desc.table_id
            ),
            // Deleted or already gone: nothing of this restore remains.
            Ok(false) => {}
            Err(cleanup) => tracing::error!(
                "could not remove partially restored table '{target}' ({}); the reconciler \
                 will: {cleanup}",
                desc.table_id
            ),
        }
    }

    /// Remove a restore target whose copy failed or was abandoned: its
    /// catalog row (cascading its index rows) and every data table. Only a
    /// target still CREATING with no scheduled transition is removed, and by
    /// table id, so this can never touch a table the restore did not create
    /// or one a client already deleted.
    pub(crate) async fn abort_restore(&self, table_id: &str) -> Result<bool, StorageError> {
        let _writer = self.write_lock.lock().await;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let index_ids: Vec<String> =
            sqlx::query_scalar("SELECT index_id FROM indexes WHERE table_id = ?")
                .bind(table_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(db_err)?;
        let removed = sqlx::query(
            "DELETE FROM tables WHERE table_id = ? AND table_status = 'CREATING' \
             AND status_transition_at IS NULL",
        )
        .bind(table_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?
        .rows_affected()
            > 0;
        if removed {
            for id in &index_ids {
                Self::drop_index_data_table(&mut tx, id).await?;
            }
            Self::drop_data_table(&mut tx, table_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(removed)
    }

    /// Create a file-backed backup from one WAL snapshot while writers run
    /// between bounded backup_items insert batches.
    async fn create_backup_from_wal_snapshot(
        &self,
        account_id: &str,
        table_name: &str,
        backup_name: &str,
        backup_arn: &str,
        created_at: f64,
    ) -> Result<BackupDetails, StorageError> {
        // The writer lock is held only while the definition is read and while
        // the item snapshot is established. No engine writer can change the
        // table between those two instants. Later backup_items inserts take the
        // lock for one bounded batch each, so unrelated writers do not wait for
        // the whole backup.
        let writer = self.write_lock.lock().await;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let row: Option<(String, String, String, String)> = sqlx::query_as(
            "SELECT table_id, key_schema, attribute_definitions, billing_mode \
             FROM tables WHERE account_id = ? AND table_name = ? AND table_status = 'ACTIVE'",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (table_id, key_schema_json, attr_defs, billing_mode) =
            row.ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;
        let key_schema: Vec<KeySchemaElement> = parse_json(&key_schema_json, "key schema")?;
        let definition = Self::capture_table_definition(&mut tx, &table_id).await?;
        let definition = serde_json::to_string(&definition.to_json()?)
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        sqlx::query(
            "INSERT INTO backups (backup_arn, backup_name, table_id, table_name, account_id, \
             backup_status, backup_size_bytes, item_count, key_schema, attribute_definitions, \
             billing_mode, created_at) VALUES (?, ?, ?, ?, ?, 'CREATING', 0, 0, ?, ?, ?, ?)",
        )
        .bind(backup_arn)
        .bind(backup_name)
        .bind(&table_id)
        .bind(table_name)
        .bind(account_id)
        .bind(&key_schema_json)
        .bind(&attr_defs)
        .bind(&billing_mode)
        .bind(format_epoch_seconds(created_at))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query("INSERT INTO backup_definitions (backup_arn, definition) VALUES (?, ?)")
            .bind(backup_arn)
            .bind(&definition)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        let ddb_table = data_table_name(&table_id);
        let mut read_tx = self.pool.begin().await.map_err(db_err)?;
        // BEGIN is deferred. This first table read fixes its WAL snapshot while
        // the writer lock still excludes every engine write, so the definition,
        // source row and items describe one table state.
        let establish_snapshot = format!("SELECT 1 FROM {ddb_table} LIMIT 1");
        let _: Option<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(establish_snapshot))
            .fetch_optional(&mut *read_tx)
            .await
            .map_err(db_err)?;
        drop(writer);

        let mut last_rowid = 0_i64;
        let mut item_count = 0_i64;
        let mut size_bytes = 0_i64;
        loop {
            let batch = next_batch(&mut read_tx, &ddb_table, "rowid", None, last_rowid).await?;
            let Some(&(tail, _)) = batch.last() else {
                break;
            };
            last_rowid = tail;

            let mut prepared = Vec::with_capacity(batch.len());
            for (_, item_data) in batch {
                let item: Item = parse_json(&item_data, "item")?;
                let pk = composite_pk_to_text(&item, &key_schema)?;
                let size =
                    i64::try_from(extenddb_core::types::item_size_bytes(&item)).unwrap_or(i64::MAX);
                prepared.push((pk, item_data, size));
            }

            let _writer = self.write_lock.lock().await;
            let mut write_tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_err)?;
            let creating: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM backups \
                 WHERE backup_arn = ? AND backup_status = 'CREATING')",
            )
            .bind(backup_arn)
            .fetch_one(&mut *write_tx)
            .await
            .map_err(db_err)?;
            if !creating {
                return Err(StorageError::Validation(format!(
                    "Backup not found: {backup_arn}"
                )));
            }
            for (pk, item_data, size) in prepared {
                sqlx::query(
                    "INSERT INTO backup_items (backup_arn, pk, sk, item_data) \
                     VALUES (?, ?, NULL, ?)",
                )
                .bind(backup_arn)
                .bind(pk)
                .bind(item_data)
                .execute(&mut *write_tx)
                .await
                .map_err(db_err)?;
                item_count = item_count.saturating_add(1);
                size_bytes = size_bytes.saturating_add(size);
            }
            write_tx.commit().await.map_err(db_err)?;
        }
        read_tx.commit().await.map_err(db_err)?;

        let _writer = self.write_lock.lock().await;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let updated = sqlx::query(
            "UPDATE backups SET backup_status = 'AVAILABLE', item_count = ?, \
             backup_size_bytes = ? WHERE backup_arn = ? AND backup_status = 'CREATING'",
        )
        .bind(item_count)
        .bind(size_bytes)
        .bind(backup_arn)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?
        .rows_affected();
        if updated != 1 {
            return Err(StorageError::Validation(format!(
                "Backup not found: {backup_arn}"
            )));
        }
        tx.commit().await.map_err(db_err)?;

        Ok(BackupDetails {
            backup_arn: backup_arn.to_owned(),
            backup_name: backup_name.to_owned(),
            backup_status: "AVAILABLE".to_owned(),
            backup_type: "USER".to_owned(),
            backup_size_bytes: size_bytes,
            backup_creation_date_time: created_at,
        })
    }

    /// In-memory SQLite has one connection, so it cannot hold a read snapshot
    /// and open a writer transaction concurrently. Keep its backup atomic on
    /// that connection; there is no second connection whose writes could make
    /// progress, and item memory remains bounded by one batch.
    async fn create_backup_single_connection(
        &self,
        account_id: &str,
        table_name: &str,
        backup_name: &str,
        backup_arn: &str,
        created_at: f64,
    ) -> Result<BackupDetails, StorageError> {
        let _writer = self.write_lock.lock().await;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let row: Option<(String, String, String, String)> = sqlx::query_as(
            "SELECT table_id, key_schema, attribute_definitions, billing_mode \
             FROM tables WHERE account_id = ? AND table_name = ? AND table_status = 'ACTIVE'",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let (table_id, key_schema_json, attr_defs, billing_mode) =
            row.ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;
        let key_schema: Vec<KeySchemaElement> = parse_json(&key_schema_json, "key schema")?;
        let definition = Self::capture_table_definition(&mut tx, &table_id).await?;
        let definition = serde_json::to_string(&definition.to_json()?)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        sqlx::query(
            "INSERT INTO backups (backup_arn, backup_name, table_id, table_name, account_id, \
             backup_status, backup_size_bytes, item_count, key_schema, attribute_definitions, \
             billing_mode, created_at) VALUES (?, ?, ?, ?, ?, 'CREATING', 0, 0, ?, ?, ?, ?)",
        )
        .bind(backup_arn)
        .bind(backup_name)
        .bind(&table_id)
        .bind(table_name)
        .bind(account_id)
        .bind(&key_schema_json)
        .bind(&attr_defs)
        .bind(&billing_mode)
        .bind(format_epoch_seconds(created_at))
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        sqlx::query("INSERT INTO backup_definitions (backup_arn, definition) VALUES (?, ?)")
            .bind(backup_arn)
            .bind(definition)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

        let ddb_table = data_table_name(&table_id);
        let mut last_rowid = 0_i64;
        let mut item_count = 0_i64;
        let mut size_bytes = 0_i64;
        loop {
            let batch = next_batch(&mut tx, &ddb_table, "rowid", None, last_rowid).await?;
            let Some(&(tail, _)) = batch.last() else {
                break;
            };
            last_rowid = tail;
            for (_, item_data) in batch {
                let item: Item = parse_json(&item_data, "item")?;
                let pk = composite_pk_to_text(&item, &key_schema)?;
                size_bytes = size_bytes.saturating_add(
                    i64::try_from(extenddb_core::types::item_size_bytes(&item)).unwrap_or(i64::MAX),
                );
                sqlx::query(
                    "INSERT INTO backup_items (backup_arn, pk, sk, item_data) \
                     VALUES (?, ?, NULL, ?)",
                )
                .bind(backup_arn)
                .bind(pk)
                .bind(item_data)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                item_count = item_count.saturating_add(1);
            }
        }
        sqlx::query(
            "UPDATE backups SET backup_status = 'AVAILABLE', item_count = ?, \
             backup_size_bytes = ? WHERE backup_arn = ? AND backup_status = 'CREATING'",
        )
        .bind(item_count)
        .bind(size_bytes)
        .bind(backup_arn)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        Ok(BackupDetails {
            backup_arn: backup_arn.to_owned(),
            backup_name: backup_name.to_owned(),
            backup_status: "AVAILABLE".to_owned(),
            backup_type: "USER".to_owned(),
            backup_size_bytes: size_bytes,
            backup_creation_date_time: created_at,
        })
    }

    async fn remove_incomplete_backup(&self, backup_arn: &str) -> Result<bool, StorageError> {
        let _writer = self.write_lock.lock().await;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(db_err)?;
        let removed =
            sqlx::query("DELETE FROM backups WHERE backup_arn = ? AND backup_status = 'CREATING'")
                .bind(backup_arn)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?
                .rows_affected()
                > 0;
        tx.commit().await.map_err(db_err)?;
        Ok(removed)
    }
}

impl LegacyBackupReader for SqliteEngine {
    #[allow(
        clippy::disallowed_methods,
        reason = "its only caller is the engine's backup runtime, which the wasm build does not \
                  compile"
    )]
    fn create(
        &self,
        account_id: &str,
        table_name: &str,
        backup_name: &str,
        job_permit: JobPermit,
    ) -> BoxFuture<'_, Result<BackupDetails, StorageError>> {
        let engine = self.clone();
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        let backup_name = backup_name.to_owned();
        Box::pin(async move {
            // Admission: at most backup_server_slot_count backups run at once,
            // so a flood of CreateBackups cannot hold every pooled connection
            // (each holds its snapshot reader for its whole duration). The
            // slot is tried, not waited for. The permit travels with the
            // detached task and is released when the copy ends, whatever
            // happened to the request.
            let permit = acquire_backup_permit(
                &engine.backup_server_slots,
                engine.backup_server_slot_count,
            )?;
            // Detach the operation from the request future. Once the CREATING
            // row commits, dropping an HTTP request must not drop the copy and
            // strand wire-visible state. A dropped JoinHandle leaves its Tokio
            // task running, so the copy reaches AVAILABLE or executes cleanup.
            let task = tokio::spawn(async move {
                let _permit = permit;
                let _job_permit = job_permit;
                // One id gives the ARN and the creation time, so the ARN, the
                // reported time, and the ListBackups cursor agree.
                let backup_id = extenddb_storage::util::new_backup_id();
                let backup_arn = extenddb_storage::util::backup_arn(
                    &engine.region,
                    &account_id,
                    &table_name,
                    &backup_id,
                );
                let created_at = extenddb_storage::util::backup_creation_date_time(&backup_id)
                    .ok_or_else(|| {
                        StorageError::Internal(format!("backup id {backup_id} has no timestamp"))
                    })?;
                // The in-process slot that marks the CREATING row as owned,
                // taken before the row exists and held until the row is
                // AVAILABLE or removed. The id is fresh, so the slot is free.
                let _slot = JobSlots::take(&engine.job_slots, legacy_backup_slot_key(&backup_arn))
                    .ok_or_else(|| {
                        StorageError::Internal(format!(
                            "backup {backup_arn} is already being created"
                        ))
                    })?;
                let created = if engine.in_memory {
                    engine
                        .create_backup_single_connection(
                            &account_id,
                            &table_name,
                            &backup_name,
                            &backup_arn,
                            created_at,
                        )
                        .await
                } else {
                    engine
                        .create_backup_from_wal_snapshot(
                            &account_id,
                            &table_name,
                            &backup_name,
                            &backup_arn,
                            created_at,
                        )
                        .await
                };
                if let Err(error) = created {
                    if let Err(cleanup) = engine.remove_incomplete_backup(&backup_arn).await {
                        tracing::error!(
                            "backup {backup_arn} failed ({error}); could not remove its CREATING \
                             row: {cleanup}; the reconciler removes it once this task is gone"
                        );
                    }
                    return Err(error);
                }
                created
            });
            task.await.map_err(|error| {
                StorageError::Internal(format!("SQLite backup task failed: {error}"))
            })?
        })
    }

    fn describe(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupDescription, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            #[allow(clippy::type_complexity)]
            let row: Option<(
                String,
                String,
                String,
                String,
                i64,
                i64,
                String,
                String,
                String,
                String,
                Option<String>,
                Option<String>,
            )> = sqlx::query_as(
                "SELECT b.backup_name, b.backup_status, b.table_id, b.table_name, \
                 b.backup_size_bytes, b.item_count, b.key_schema, b.billing_mode, \
                 COALESCE(t.table_arn, \
                   'arn:aws:dynamodb:' || ? || ':' || b.account_id || ':table/' || b.table_name), \
                 b.created_at, \
                 CASE WHEN json_valid(d.definition) \
                   AND json_type(d.definition, '$.TableCreationDateTime') = 'text' \
                   THEN json_extract(d.definition, '$.TableCreationDateTime') END, \
                 t.creation_date_time \
                 FROM backups b LEFT JOIN tables t ON t.table_id = b.table_id \
                 LEFT JOIN backup_definitions d ON d.backup_arn = b.backup_arn \
                 WHERE b.backup_arn = ? AND b.account_id = ? \
                 AND b.backup_status != 'DELETED'",
            )
            .bind(&self.region)
            .bind(&backup_arn)
            .bind(&account_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let (
                name,
                status,
                table_id,
                table_name,
                size,
                count,
                ks,
                billing,
                table_arn,
                created,
                recorded,
                table_created,
            ) = row.ok_or_else(|| {
                StorageError::Validation(format!("Backup not found: {backup_arn}"))
            })?;

            let key_schema: Vec<KeySchemaElement> =
                serde_json::from_str(&ks).map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(BackupDescription {
                backup_details: BackupDetails {
                    backup_arn: backup_arn.clone(),
                    backup_name: name,
                    backup_status: status,
                    backup_type: "USER".to_owned(),
                    backup_size_bytes: size,
                    backup_creation_date_time: ts_to_epoch(&created),
                },
                source_table_details: SourceTableDetails {
                    table_name,
                    table_id,
                    table_arn,
                    key_schema,
                    item_count: count,
                    table_size_bytes: size,
                    billing_mode: Some(billing),
                    table_creation_date_time: source_table_creation(
                        recorded.as_deref(),
                        table_created.as_deref(),
                        ts_to_epoch(&created),
                    ),
                    // Filled by the engine from backup_restore_source for an
                    // AVAILABLE backup.
                    ..SourceTableDetails::default()
                },
                source_table_feature_details: None,
            })
        })
    }

    fn list(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> BoxFuture<'_, Result<Vec<BackupSummary>, StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.map(str::to_owned);
        Box::pin(async move {
            #[allow(clippy::type_complexity)]
            let rows: Vec<(String, String, String, String, i64, String, String, String)> =
                if let Some(tn) = table_name {
                    sqlx::query_as(
                        "SELECT b.backup_arn, b.backup_name, b.table_name, b.backup_status, \
                         b.backup_size_bytes, \
                         COALESCE(t.table_arn, 'arn:aws:dynamodb:' || ? || ':' || b.account_id || ':table/' || b.table_name), \
                         b.created_at, b.table_id FROM backups b LEFT JOIN tables t ON t.table_id = b.table_id \
                         WHERE b.account_id = ? AND b.table_name = ? AND b.backup_status != 'DELETED' \
                         ORDER BY b.created_at DESC",
                    )
                    .bind(&self.region)
                    .bind(&account_id)
                    .bind(tn)
                    .fetch_all(&self.pool)
                    .await
                } else {
                    sqlx::query_as(
                        "SELECT b.backup_arn, b.backup_name, b.table_name, b.backup_status, \
                         b.backup_size_bytes, \
                         COALESCE(t.table_arn, 'arn:aws:dynamodb:' || ? || ':' || b.account_id || ':table/' || b.table_name), \
                         b.created_at, b.table_id FROM backups b LEFT JOIN tables t ON t.table_id = b.table_id \
                         WHERE b.account_id = ? AND b.backup_status != 'DELETED' \
                         ORDER BY b.created_at DESC",
                    )
                    .bind(&self.region)
                    .bind(&account_id)
                    .fetch_all(&self.pool)
                    .await
                }
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows
                .into_iter()
                .map(
                    |(arn, name, tn, status, size, table_arn, created, table_id)| BackupSummary {
                        backup_arn: arn,
                        backup_name: name,
                        table_name: tn,
                        table_id,
                        table_arn,
                        backup_status: status,
                        backup_type: "USER".to_owned(),
                        backup_size_bytes: size,
                        backup_creation_date_time: ts_to_epoch(&created),
                    },
                )
                .collect())
        })
    }

    fn delete(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupDescription, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            // Resolves account-scoped, so a backup owned by another account is
            // reported missing here and the writes below never run.
            let desc = self.describe(&account_id, &backup_arn).await?;
            // A CREATING row whose create is dead (no task of this process
            // holds its slot) is deletable: nothing will ever finish it, and
            // the reconciler removes it through this path. One whose create
            // is running is not a backup yet.
            let dead_creating = desc.backup_details.backup_status == "CREATING"
                && !self.job_slots.holds(&legacy_backup_slot_key(&backup_arn));
            if desc.backup_details.backup_status != "AVAILABLE" && !dead_creating {
                return Err(StorageError::Validation(format!(
                    "Backup not found: {backup_arn}"
                )));
            }

            // D1: every writer holds the engine write lock. The item delete
            // below is a bulk statement (one row per backed-up item), which is
            // exactly the slow-commit shape that can hold the SQLite file lock
            // past a concurrent locked writer's busy_timeout.
            let _writer = self.write_lock.lock().await;

            // One transaction, so a restore never sees the backup AVAILABLE
            // with its rows gone. The account predicate is repeated on every
            // write rather than relying on the lookup above, so the
            // statements are correct on their own terms.
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_err)?;
            // The status again, under the write lock: a concurrent
            // DeleteBackup that took the lock first has left the backup
            // DELETED (or removed a dead CREATING row), and this one answers
            // not found, as a DeleteBackup after it does; only the delete
            // that changes the row answers DELETED.
            let status: Option<String> = sqlx::query_scalar(
                "SELECT backup_status FROM backups WHERE backup_arn = ? AND account_id = ?",
            )
            .bind(&backup_arn)
            .bind(&account_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if status.as_deref() != Some(desc.backup_details.backup_status.as_str()) {
                return Err(StorageError::Validation(format!(
                    "Backup not found: {backup_arn}"
                )));
            }
            // Refuse while a restore from this backup is still running, as the
            // service does. Under the write lock, which the restore also takes
            // to record itself, so the check cannot miss one.
            if let Some(table) =
                crate::backup_catalog::creating_restore_target(&mut *tx, &backup_arn).await?
            {
                return Err(crate::backup_catalog::backup_in_use(&table, &backup_arn));
            }
            sqlx::query(
                "DELETE FROM backup_items WHERE backup_arn = ?1 AND EXISTS (\
                 SELECT 1 FROM backups b WHERE b.backup_arn = ?1 AND b.account_id = ?2)",
            )
            .bind(&backup_arn)
            .bind(&account_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            sqlx::query(
                "DELETE FROM backup_definitions WHERE backup_arn = ?1 AND EXISTS (\
                 SELECT 1 FROM backups b WHERE b.backup_arn = ?1 AND b.account_id = ?2)",
            )
            .bind(&backup_arn)
            .bind(&account_id)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            if dead_creating {
                // Never a backup: no tombstone, as the failed create would
                // have left none.
                sqlx::query(
                    "DELETE FROM backups WHERE backup_arn = ? AND account_id = ? \
                     AND backup_status = 'CREATING'",
                )
                .bind(&backup_arn)
                .bind(&account_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            } else {
                sqlx::query(
                    "UPDATE backups SET backup_status = 'DELETED' \
                     WHERE backup_arn = ? AND account_id = ?",
                )
                .bind(&backup_arn)
                .bind(&account_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            tx.commit().await.map_err(db_err)?;
            Ok(BackupDescription {
                backup_details: BackupDetails {
                    backup_status: "DELETED".to_owned(),
                    ..desc.backup_details
                },
                source_table_details: desc.source_table_details,
                source_table_feature_details: None,
            })
        })
    }

    fn restore_source(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupRestoreSource, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            #[allow(clippy::type_complexity)]
            let row: Option<(
                String,
                String,
                String,
                String,
                String,
                String,
                Option<String>,
                i64,
                i64,
                String,
                Option<String>,
                Option<String>,
            )> = sqlx::query_as(
                "SELECT b.table_name, b.table_id, \
                 COALESCE(t.table_arn, \
                   'arn:aws:dynamodb:' || ? || ':' || b.account_id || ':table/' || b.table_name), \
                 b.key_schema, b.attribute_definitions, b.billing_mode, \
                 b.provisioned_throughput, b.item_count, b.backup_size_bytes, b.created_at, \
                 d.definition, t.creation_date_time \
                 FROM backups b \
                 LEFT JOIN tables t ON t.table_id = b.table_id \
                 LEFT JOIN backup_definitions d ON d.backup_arn = b.backup_arn \
                 WHERE b.backup_arn = ? AND b.account_id = ? AND b.backup_status = 'AVAILABLE'",
            )
            .bind(&self.region)
            .bind(&backup_arn)
            .bind(&account_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
            let (
                table_name,
                table_id,
                table_arn,
                ks,
                ad,
                billing_mode,
                row_throughput,
                item_count,
                size,
                created,
                definition,
                table_created,
            ) = row.ok_or_else(|| {
                StorageError::Validation(format!("Backup not found: {backup_arn}"))
            })?;
            // An unknown definition version is an error, never a legacy backup.
            let definition = definition
                .map(|d| {
                    BackupTableDefinition::from_json(
                        parse_json(&d, "table definition")?,
                        &backup_arn,
                    )
                })
                .transpose()?;
            let provisioned_throughput = match &definition {
                Some(d) => d.provisioned_throughput.clone(),
                None => {
                    let v: Option<serde_json::Value> = row_throughput
                        .as_deref()
                        .map(|s| parse_json(s, "backup throughput"))
                        .transpose()?;
                    throughput_from_catalog(v.as_ref())
                }
            };
            let created = ts_to_epoch(&created);
            // As DescribeBackup reports it.
            let table_creation_date_time = source_table_creation(
                definition
                    .as_ref()
                    .and_then(|d| d.table_creation_date_time.as_deref()),
                table_created.as_deref(),
                created,
            );
            Ok(BackupRestoreSource {
                backup_arn,
                backup_creation_date_time: created,
                source_table_name: table_name,
                source_table_arn: table_arn,
                source_table_id: table_id,
                key_schema: parse_json(&ks, "key schema")?,
                attribute_definitions: parse_json::<Vec<AttributeDefinition>>(
                    &ad,
                    "attribute definitions",
                )?,
                billing_mode,
                provisioned_throughput,
                item_count,
                table_size_bytes: size,
                table_creation_date_time,
                definition,
                // This backend never recorded vector indexes outside the
                // definition, so a pre-0.0.4 backup has none to report.
                legacy_vector_index_count: 0,
            })
        })
    }

    #[allow(
        clippy::disallowed_methods,
        reason = "its only caller is the engine's backup runtime, which the wasm build does not \
                  compile"
    )]
    fn restore(
        &self,
        account_id: &str,
        request: RestoreRequest,
        permit: JobPermit,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let engine = self.clone();
        let account_id = account_id.to_owned();
        Box::pin(async move {
            // The whole restore runs in a task that owns its inputs, so the
            // request future being dropped (a client timeout) stops neither the
            // registration nor the copy. The request waits only until the
            // CREATING target and its job record have committed. The job
            // permit lives with the claim and is freed when the copy ends.
            let (registered_tx, registered_rx) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                let RestoreRequest {
                    backup_arn,
                    source_table_arn,
                    restore_date_time,
                    input,
                } = request;
                // One write transaction: re-check the backup is AVAILABLE and
                // owned by the account, insert the CREATING target, record the
                // restore with its job record under a fresh generation (the
                // insert is the claim). DeleteBackup takes the same lock, so
                // it sees either no target or a CREATING target that names
                // this backup.
                let generation = new_generation();
                let registration = RestoreRegistration {
                    backup_arn: &backup_arn,
                    source_table_arn: &source_table_arn,
                    restore_date_time,
                    owner_generation: generation,
                };
                let registered = engine
                    .create_table_for_restore(&account_id, input, &registration)
                    .await
                    .map(|mut desc| {
                        desc.restore_summary = Some(extenddb_core::types::RestoreSummary {
                            source_backup_arn: Some(backup_arn.clone()),
                            source_table_arn: Some(source_table_arn.clone()),
                            restore_date_time,
                            restore_in_progress: true,
                        });
                        desc
                    });
                let desc = match registered {
                    Ok(desc) => desc,
                    Err(error) => {
                        let _ = registered_tx.send(Err(error));
                        return;
                    }
                };
                let claim =
                    SqliteJobClaim::for_restore(&engine, &desc.table_id, generation, permit);
                // A closed receiver means the request is gone; the copy goes on.
                let _ = registered_tx.send(Ok(desc.clone()));
                engine.finish_restore(&desc, &backup_arn, &claim).await;
            });
            registered_rx.await.map_err(|_| {
                StorageError::Internal(
                    "SQLite restore task ended before registering the restore".to_owned(),
                )
            })?
        })
    }

    /// CREATING `backups` rows no running create holds: a create commits its
    /// row before the copy and holds an in-process slot for it until the row
    /// is AVAILABLE or removed, so a row with no slot was left by a create
    /// that died or by a process that stopped (a restart frees every slot).
    /// A slot no task holds is proof of death here, so `stale_after` plays no
    /// part.
    ///
    /// The removal is this call's (`removed: true`), one write transaction
    /// under the engine write lock: the CREATING rows are read, the slot
    /// check runs and the row, its items and its definition are deleted
    /// `WHERE backup_status = 'CREATING'`, all while no other writer can
    /// commit. A create commits AVAILABLE under the same lock and frees its
    /// slot only after that commit, so a create that finishes between a read
    /// and a later removal (the window a report-then-`delete` pair leaves,
    /// where `delete` also removes an AVAILABLE backup) cannot lose its
    /// backup: either its slot is still held when this write runs, or its
    /// row is AVAILABLE and the status predicate excludes it. No tombstone
    /// is left: a backup that never finished was never visible as one.
    fn abandoned_creating_backups(
        &self,
        _stale_after: std::time::Duration,
    ) -> BoxFuture<'_, Result<Vec<AbandonedLegacyBackup>, StorageError>> {
        Box::pin(async move {
            let _writer = self.write_lock.lock().await;
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_err)?;
            let creating: Vec<(String, String)> = sqlx::query_as(
                "SELECT account_id, backup_arn FROM backups WHERE backup_status = 'CREATING' \
                 ORDER BY backup_arn",
            )
            .fetch_all(&mut *tx)
            .await
            .map_err(db_err)?;
            let mut removed = Vec::new();
            for (account_id, backup_arn) in creating {
                if self.job_slots.holds(&legacy_backup_slot_key(&backup_arn)) {
                    continue;
                }
                let gone = sqlx::query(
                    "DELETE FROM backups WHERE backup_arn = ? AND account_id = ? \
                     AND backup_status = 'CREATING'",
                )
                .bind(&backup_arn)
                .bind(&account_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?
                .rows_affected();
                if gone != 1 {
                    continue;
                }
                for table in ["backup_items", "backup_definitions"] {
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DELETE FROM {table} WHERE backup_arn = ?"
                    )))
                    .bind(&backup_arn)
                    .execute(&mut *tx)
                    .await
                    .map_err(db_err)?;
                }
                removed.push(AbandonedLegacyBackup {
                    account_id,
                    backup_arn,
                    removed: true,
                });
            }
            tx.commit().await.map_err(db_err)?;
            Ok(removed)
        })
    }

    fn list_all(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        Box::pin(self.legacy_keys("backup_status <> 'DELETED'"))
    }

    /// A replacement deletes the `backups` row, so every DELETED row is a
    /// DeleteBackup's.
    fn list_deleted(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        Box::pin(self.legacy_keys("backup_status = 'DELETED'"))
    }

    fn holder_status<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<Option<BackupStatus>, StorageError>> {
        Box::pin(async move {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT backup_status FROM backups WHERE backup_arn = ? AND account_id = ?",
            )
            .bind(backup_arn)
            .bind(account_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?;
            status.as_deref().map(BackupStatus::parse).transpose()
        })
    }

    /// The DELETED `backups` row goes, under the engine write lock (the
    /// DeleteBackup removed its items and definition); a row in any other
    /// status is left.
    fn remove_deleted<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        Box::pin(async move {
            let _writer = self.write_lock.lock().await;
            let removed = sqlx::query(
                "DELETE FROM backups WHERE backup_arn = ? AND account_id = ? \
                 AND backup_status = 'DELETED'",
            )
            .bind(backup_arn)
            .bind(account_id)
            .execute(&self.pool)
            .await
            .map_err(db_err)?
            .rows_affected();
            Ok(removed == 1)
        })
    }

    /// The source as `restore_source` reads it, then the items in keyset
    /// batches on `backup_items.id`, as the restore's copy reads them
    /// (`copy_backup_items`): each batch in its own read transaction that
    /// first re-checks AVAILABLE, at most [`COPY_BATCH_ITEMS`] rows or
    /// [`COPY_BATCH_BYTES`] of item text (one row over the budget is still
    /// read whole). No transaction is held between batches.
    fn items(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<LegacyBackupItems, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            let source = self.restore_source(&account_id, &backup_arn).await?;
            let backup_name: String = sqlx::query_scalar(
                "SELECT backup_name FROM backups WHERE backup_arn = ? AND account_id = ? \
                 AND backup_status = 'AVAILABLE'",
            )
            .bind(&backup_arn)
            .bind(&account_id)
            .fetch_optional(&self.pool)
            .await
            .map_err(db_err)?
            .ok_or_else(|| StorageError::Validation(format!("Backup not found: {backup_arn}")))?;
            // A backup taken before catalog 0.0.4 has no definition, and this
            // backend recorded vector indexes nowhere else.
            let vector_state = if source.definition.is_some() {
                LegacyVectorState::NoneRecorded
            } else {
                LegacyVectorState::Unknown
            };
            let cursor = LegacyItemsCursor {
                pool: self.pool.clone(),
                backup_arn,
                last_id: 0,
                batch: std::collections::VecDeque::new(),
                done: false,
            };
            Ok(LegacyBackupItems {
                backup_name,
                source,
                vector_state,
                items: Box::pin(futures::stream::unfold(cursor, LegacyItemsCursor::next)),
            })
        })
    }

    /// One `BEGIN IMMEDIATE` transaction under the engine write lock, the
    /// lock DeleteBackup and a restore's registration take: the status, the
    /// in-use rule, `insert_backup_row`'s insert, then the items, the
    /// definition and the `backups` row deleted.
    fn replace_with_index_row<'a>(
        &'a self,
        row: &'a BackupRow,
    ) -> BoxFuture<'a, Result<Replaced, StorageError>> {
        Box::pin(async move {
            let _writer = self.write_lock.lock().await;
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(db_err)?;
            let status: Option<String> = sqlx::query_scalar(
                "SELECT backup_status FROM backups WHERE backup_arn = ? AND account_id = ?",
            )
            .bind(&row.backup_arn)
            .bind(&row.account_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            let same = |held: &Option<(String, String, StoreIdentity)>| {
                held.as_ref().is_some_and(|(account_id, arn, store)| {
                    *account_id == row.account_id && *arn == row.backup_arn && *store == row.store
                })
            };
            let held_elsewhere = |arn: &str, store: &StoreIdentity| {
                StorageError::AlreadyExists(format!(
                    "backup id {} has a row under {arn} in the {} store at {:?} ({})",
                    row.backup_id, store.store_kind, store.store_root, store.store_id
                ))
            };
            if status.as_deref() != Some("AVAILABLE") {
                let held =
                    crate::backup_catalog::index_row_holding(&mut tx, &row.backup_id).await?;
                tx.rollback().await.map_err(db_err)?;
                // Another row of the id is answered as such whatever the
                // in-catalog backup's status, as on the AVAILABLE path: the
                // caller keeps the copy, which may be that row's prefix.
                return match held {
                    _ if same(&held) => Ok(Replaced::AlreadyReplaced),
                    Some((_, arn, store)) => Err(held_elsewhere(&arn, &store)),
                    None => Ok(Replaced::NotAvailable(match status {
                        Some(status) => format!("the in-catalog backup is {status}"),
                        None => format!("Backup not found: {}", row.backup_arn),
                    })),
                };
            }
            if let Some(table) =
                crate::backup_catalog::creating_restore_target(&mut *tx, &row.backup_arn).await?
            {
                tx.rollback().await.map_err(db_err)?;
                return Ok(Replaced::InUse(table));
            }
            let outcome = if crate::backup_catalog::insert_unowned_row(&mut tx, row).await? {
                Replaced::Replaced
            } else {
                let held =
                    crate::backup_catalog::index_row_holding(&mut tx, &row.backup_id).await?;
                if !same(&held) {
                    tx.rollback().await.map_err(db_err)?;
                    return Err(match held {
                        Some((_, arn, store)) => held_elsewhere(&arn, &store),
                        None => StorageError::Internal(format!(
                            "the insert of backup {} met a conflict and no row",
                            row.backup_arn
                        )),
                    });
                }
                Replaced::AlreadyReplaced
            };
            for table in ["backup_items", "backup_definitions"] {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DELETE FROM {table} WHERE backup_arn = ?"
                )))
                .bind(&row.backup_arn)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            }
            // The row itself goes, not to DELETED: a DELETED `backups` row
            // is then always a DeleteBackup's, whose prefix `backup sync`
            // never adopts.
            sqlx::query("DELETE FROM backups WHERE backup_arn = ? AND account_id = ?")
                .bind(&row.backup_arn)
                .bind(&row.account_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
            tx.commit().await.map_err(db_err)?;
            Ok(outcome)
        })
    }
}

impl SqliteEngine {
    /// The `backups` rows `filter` keeps, of every account, by creation
    /// time and then ARN.
    async fn legacy_keys(&self, filter: &str) -> Result<Vec<LegacyBackupKey>, StorageError> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT account_id, backup_arn, backup_status FROM backups WHERE {filter} \
             ORDER BY created_at, backup_arn"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(db_err)?;
        rows.into_iter()
            .map(|(account_id, backup_arn, status)| {
                Ok(LegacyBackupKey {
                    account_id,
                    backup_arn,
                    status: BackupStatus::parse(&status)?,
                })
            })
            .collect()
    }
}

/// Where `items`' stream is: the last `backup_items.id` read and the batch
/// not yet handed out.
struct LegacyItemsCursor {
    pool: sqlx::SqlitePool,
    backup_arn: String,
    last_id: i64,
    batch: std::collections::VecDeque<String>,
    done: bool,
}

impl LegacyItemsCursor {
    async fn next(mut self) -> Option<(Result<Item, StorageError>, Self)> {
        if self.done {
            return None;
        }
        if self.batch.is_empty() {
            match self.read_batch().await {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    self.done = true;
                    return Some((Err(e), self));
                }
            }
        }
        let item_json = self.batch.pop_front()?;
        let item = parse_json::<Item>(&item_json, "backup item");
        if item.is_err() {
            self.done = true;
        }
        Some((item, self))
    }

    /// The next batch after `last_id`, in its own read transaction that
    /// re-checks the backup is AVAILABLE; `Ok(false)` past the last row.
    async fn read_batch(&mut self) -> Result<bool, StorageError> {
        let mut tx = self.pool.begin().await.map_err(db_err)?;
        let available: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM backups WHERE backup_arn = ? \
             AND backup_status = 'AVAILABLE')",
        )
        .bind(&self.backup_arn)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_err)?;
        if !available {
            return Err(StorageError::Validation(format!(
                "Backup not found: {}",
                self.backup_arn
            )));
        }
        let batch = next_batch(
            &mut tx,
            "backup_items",
            "id",
            Some(("backup_arn = ?", self.backup_arn.as_str())),
            self.last_id,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        let Some(&(tail, _)) = batch.last() else {
            self.done = true;
            return Ok(false);
        };
        self.last_id = tail;
        self.batch = batch.into_iter().map(|(_, item_json)| item_json).collect();
        Ok(true)
    }
}

#[cfg(test)]
mod restore_tests {
    use std::time::Duration;

    use extenddb_core::types::{Item, TableDescription, TableKeyInfo};
    use extenddb_storage::error::StorageError;
    use extenddb_storage::{
        DataEngine, JobPermit, LegacyBackupReader, RestoreRequest, RestoreTableOverrides,
    };
    use serde_json::json;

    use super::{
        BACKUP_SERVER_SLOTS_NAME, JobBound, acquire_backup_permit, backup_server_slot_count,
        limit_exceeded_message,
    };
    use crate::SqliteEngine;
    use crate::create_table::RestoreRegistration;

    const ACCOUNT: &str = "000000000000";

    /// What the engine does before it calls `restore_table_from_backup`:
    /// resolve the backup, run the refusals, build the target's input.
    async fn restore_request(
        engine: &SqliteEngine,
        target: &str,
        backup_arn: &str,
    ) -> Result<RestoreRequest, StorageError> {
        let source = engine.restore_source(ACCOUNT, backup_arn).await?;
        source.ensure_restorable()?;
        let input = source.restore_input(target, &RestoreTableOverrides::default());
        Ok(RestoreRequest {
            backup_arn: backup_arn.to_owned(),
            source_table_arn: source.source_table_arn.clone(),
            restore_date_time: source.backup_creation_date_time,
            input,
        })
    }

    /// The ARN of a backup that does not exist, with a well-formed id: `arn`
    /// with its last hex digit changed.
    fn flip_last_hex(arn: &str) -> String {
        let (head, last) = arn.split_at(arn.len() - 1);
        format!("{head}{}", if last == "0" { "1" } else { "0" })
    }

    /// Start a restore; returns the CREATING description without waiting for
    /// the copy.
    async fn start_restore(
        engine: &SqliteEngine,
        target: &str,
        backup_arn: &str,
    ) -> Result<TableDescription, StorageError> {
        let request = restore_request(engine, target, backup_arn).await?;
        engine
            .restore(ACCOUNT, request, JobPermit::detached())
            .await
    }

    /// Poll the target's catalog row until its detached copy is done: `true`
    /// once ACTIVE, `false` once the row is gone (the copy failed and removed
    /// it). Panics if neither happens within 60 s.
    async fn wait_for_copy(engine: &SqliteEngine, table_id: &str) -> bool {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let status: Option<String> =
                    sqlx::query_scalar("SELECT table_status FROM tables WHERE table_id = ?")
                        .bind(table_id)
                        .fetch_optional(&engine.pool)
                        .await
                        .expect("target status");
                match status.as_deref() {
                    Some("ACTIVE") => return true,
                    None => return false,
                    Some("CREATING") => tokio::time::sleep(Duration::from_millis(5)).await,
                    Some(other) => panic!("restore target in unexpected status {other}"),
                }
            }
        })
        .await
        .expect("the detached restore copy must finish within 60 s")
    }

    /// Restore and wait for the copy; an error if the copy removed the target.
    async fn restore(
        engine: &SqliteEngine,
        target: &str,
        backup_arn: &str,
    ) -> Result<TableDescription, StorageError> {
        let desc = start_restore(engine, target, backup_arn).await?;
        assert_eq!(
            desc.table_status,
            extenddb_core::types::TableStatus::Creating
        );
        if wait_for_copy(engine, &desc.table_id).await {
            Ok(desc)
        } else {
            Err(StorageError::Internal(format!(
                "restore into {target} failed and removed the target"
            )))
        }
    }

    async fn engine() -> SqliteEngine {
        let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        sqlx::query("INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0') ON CONFLICT(key) DO UPDATE SET value = excluded.value")
            .execute(&engine.pool)
            .await
            .expect("delay");
        sqlx::query("INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '0') ON CONFLICT(key) DO UPDATE SET value = excluded.value")
            .execute(&engine.pool)
            .await
            .expect("propagation");
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
            .bind(ACCOUNT)
            .execute(&engine.pool)
            .await
            .expect("account");
        engine
    }

    /// A provisioned two-part-key table with one GSI and one LSI.
    async fn indexed_table(engine: &SqliteEngine, name: &str) -> String {
        let input: extenddb_core::types::CreateTableInput = serde_json::from_value(json!({
            "TableName": name,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "N"},
                {"AttributeName": "g", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"}
            ],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 9},
            "GlobalSecondaryIndexes": [{
                "IndexName": "gi",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "li",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }))
        .expect("input");
        let desc = engine
            .create_table_impl(ACCOUNT, input, false)
            .await
            .expect("create");
        let key_info = TableKeyInfo {
            table_name: name.to_owned(),
            account_id: ACCOUNT.to_owned(),
            table_id: desc.table_id.clone(),
            key_schema: desc.key_schema.clone(),
            base_key_schema: desc.key_schema.clone(),
            attribute_definitions: desc.attribute_definitions.clone(),
            ..Default::default()
        };
        for i in 0..30 {
            let mut item = json!({"pk": {"S": format!("p{}", i % 3)}, "sk": {"N": i.to_string()}});
            if i % 2 == 0 {
                item["g"] = json!({"S": format!("g{}", i % 4)});
            }
            if i % 3 == 0 {
                item["l"] = json!({"S": format!("l{i}")});
            }
            let item: Item = serde_json::from_value(item).expect("item");
            engine
                .put_item(
                    &key_info,
                    item,
                    false,
                    None,
                    &extenddb_core::expression::ExpressionMaps::default(),
                    None,
                )
                .await
                .expect("put");
        }
        desc.table_id
    }

    async fn count(engine: &SqliteEngine, table: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(&engine.pool)
            .await
            .expect("count")
    }

    async fn index_tables(engine: &SqliteEngine, table_id: &str) -> Vec<(String, String)> {
        sqlx::query_as(
            "SELECT index_name, index_id FROM indexes WHERE table_id = ? ORDER BY index_name",
        )
        .bind(table_id)
        .fetch_all(&engine.pool)
        .await
        .expect("indexes")
    }

    #[tokio::test]
    async fn restore_recreates_indexes_and_throughput() {
        let engine = engine().await;
        let src = indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");

        let (status, pt): (String, Option<String>) = sqlx::query_as(
            "SELECT table_status, provisioned_throughput FROM tables WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .fetch_one(&engine.pool)
        .await
        .expect("row");
        assert_eq!(status, "ACTIVE");
        let pt: serde_json::Value = serde_json::from_str(&pt.expect("throughput")).expect("json");
        assert_eq!(pt["ReadCapacityUnits"], 7);
        assert_eq!(pt["WriteCapacityUnits"], 9);

        // Same indexes, each holding the same number of rows as the source's.
        let src_idx = index_tables(&engine, &src).await;
        let dst_idx = index_tables(&engine, &desc.table_id).await;
        assert_eq!(
            src_idx.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
            vec!["gi", "li"]
        );
        assert_eq!(
            dst_idx.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>(),
            src_idx.iter().map(|(n, _)| n.clone()).collect::<Vec<_>>()
        );
        for ((_, s), (_, d)) in src_idx.iter().zip(&dst_idx) {
            let (s, d) = (
                crate::data::index_table_name(s),
                crate::data::index_table_name(d),
            );
            assert_eq!(count(&engine, &d).await, count(&engine, &s).await);
            assert!(count(&engine, &d).await > 0);
        }
        assert_eq!(
            count(&engine, &crate::data::data_table_name(&desc.table_id)).await,
            30
        );
    }

    /// The job record's status column for a target.
    async fn job_status(engine: &SqliteEngine, table_id: &str) -> Option<String> {
        sqlx::query_scalar("SELECT status FROM table_restores WHERE table_id = ?")
            .bind(table_id)
            .fetch_optional(&engine.pool)
            .await
            .expect("read the job status")
    }

    /// A restore target whose owner died is found by the reconciler only once
    /// its job record's heartbeat is older than the stale window, whatever
    /// the table's age; failing the record and removing the target each
    /// happen once; a key with the wrong table id never removes a table
    /// re-created under the name.
    #[tokio::test]
    async fn abandoned_restore_is_removed_only_when_its_heartbeat_is_stale() {
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::{RestoreKind, RestoreTargetKey};
        let stale = Duration::from_secs(300);
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        assert_eq!(
            job_status(&engine, &desc.table_id).await.as_deref(),
            Some("DONE"),
            "a finished restore's record is DONE"
        );
        let index_ids: Vec<String> = index_tables(&engine, &desc.table_id)
            .await
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        let key = RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: "dst".to_owned(),
            table_id: desc.table_id.clone(),
        };

        // The state a process killed mid-copy leaves: the target CREATING with
        // no scheduled transition, its job record RUNNING with a heartbeat
        // `age_secs` old.
        let crash = |age_secs: i64| {
            let pool = engine.pool.clone();
            let id = desc.table_id.clone();
            async move {
                sqlx::query(
                    "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
                     WHERE table_id = ?",
                )
                .bind(&id)
                .execute(&pool)
                .await
                .expect("simulate a crash");
                sqlx::query(
                    "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
                     heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ? || ' seconds') \
                     WHERE table_id = ?",
                )
                .bind(-age_secs)
                .bind(&id)
                .execute(&pool)
                .await
                .expect("age the heartbeat");
            }
        };

        // A fresh heartbeat: a live restore, even though the table is old.
        crash(1).await;
        sqlx::query(
            "UPDATE tables SET creation_date_time = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', \
             '-10 minutes')",
        )
        .execute(&engine.pool)
        .await
        .expect("age every table");
        assert!(
            engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty()
        );
        assert_eq!(
            status_of(&engine, &desc.table_id).await.as_deref(),
            Some("CREATING")
        );

        // A stale heartbeat: dead.
        crash(600).await;
        let dead = engine.list_dead_restore_jobs(stale).await.expect("list");
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].target, key);
        assert_eq!(dead[0].kind, RestoreKind::Legacy);
        assert_eq!(dead[0].source_backup_arn, backup.backup_arn);
        assert!(dead[0].heartbeat_at > 0.0);
        assert!(
            engine
                .fail_restore_job(
                    &key,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail")
        );
        assert_eq!(
            job_status(&engine, &desc.table_id).await.as_deref(),
            Some("FAILED")
        );
        let reason: Option<String> =
            sqlx::query_scalar("SELECT failure_reason FROM table_restores WHERE table_id = ?")
                .bind(&desc.table_id)
                .fetch_one(&engine.pool)
                .await
                .expect("reason");
        assert_eq!(reason.as_deref(), Some("owner dead"));
        assert!(
            !engine
                .fail_restore_job(
                    &key,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail again"),
            "a record that is no longer RUNNING is not written twice"
        );
        assert!(engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(status_of(&engine, &desc.table_id).await, None);
        let mut leftover = vec![desc.table_id.clone()];
        leftover.extend(index_ids);
        for id in leftover {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
            )
            .bind(format!("_ddb_{id}"))
            .fetch_one(&engine.pool)
            .await
            .expect("exists");
            assert!(!exists, "data table _ddb_{id} left behind");
        }
        let registrations: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM table_restores WHERE table_id = ?")
                .bind(&desc.table_id)
                .fetch_one(&engine.pool)
                .await
                .expect("registrations");
        assert_eq!(registrations, 0, "the record goes with its target");
        assert!(
            !engine
                .remove_restore_target(&key)
                .await
                .expect("remove again"),
            "a removed target is removed once"
        );

        // An ACTIVE table is never a candidate, the name is free again, and a
        // key with the wrong table id (a table re-created under the name)
        // does not remove the new table.
        let again = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore again");
        assert!(
            engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty()
        );
        assert!(!engine.remove_restore_target(&key).await.expect("stale key"));
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = ?",
        )
        .bind(&again.table_id)
        .execute(&engine.pool)
        .await
        .expect("make it a target again");
        assert!(
            !engine.remove_restore_target(&key).await.expect("stale key"),
            "the old table id never removes the new table"
        );
        assert_eq!(
            status_of(&engine, &again.table_id).await.as_deref(),
            Some("CREATING")
        );
    }

    /// `remove_restore_target` acts only on the table its full key names: an
    /// ACTIVE table is never removed, and a CREATING target is left alone by a
    /// key with its table id under another account or another name; the full
    /// key removes it.
    #[tokio::test]
    async fn a_target_is_removed_only_while_creating_and_only_under_its_full_key() {
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::RestoreTargetKey;
        const OTHER_ACCOUNT: &str = "111111111111";
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        let data_table = crate::data::data_table_name(&desc.table_id);
        let key = RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: "dst".to_owned(),
            table_id: desc.table_id.clone(),
        };

        // ACTIVE with the full key: the ordering where the copy's flip won.
        assert!(!engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(
            status_of(&engine, &desc.table_id).await.as_deref(),
            Some("ACTIVE")
        );

        // CREATING, the right id, the wrong account or name: nothing.
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .execute(&engine.pool)
        .await
        .expect("make it a target");
        let other_account = RestoreTargetKey {
            account_id: OTHER_ACCOUNT.to_owned(),
            ..key.clone()
        };
        let other_name = RestoreTargetKey {
            table_name: "other".to_owned(),
            ..key.clone()
        };
        for wrong in [&other_account, &other_name] {
            assert!(
                !engine
                    .remove_restore_target(wrong)
                    .await
                    .expect("remove under the wrong key"),
                "{wrong:?}"
            );
            assert_eq!(
                status_of(&engine, &desc.table_id).await.as_deref(),
                Some("CREATING"),
                "{wrong:?}"
            );
            assert_eq!(count(&engine, &data_table).await, 30, "{wrong:?}");
        }

        // The full key removes it.
        assert!(engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(status_of(&engine, &desc.table_id).await, None);
    }

    /// The FAILED-target duty's listing: a FAILED record whose table is still
    /// a CREATING restore target (the FAILED write landed and the removal did
    /// not) is not listed while the record is fresh (the task that failed it
    /// may still be removing the target), is listed once `completed_at` is
    /// older than the stale window, as FAILED, and its target is then removed
    /// with no second FAILED write; a FAILED record without a `completed_at`
    /// is aged by its heartbeat; a FAILED record whose table is DELETING or
    /// ACTIVE is never listed.
    #[tokio::test]
    async fn a_failed_record_whose_target_removal_failed_is_listed_once_stale_and_removed() {
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::{JobStatus, RestoreKind, RestoreTargetKey};
        let stale = Duration::from_secs(300);
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        let key = RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: "dst".to_owned(),
            table_id: desc.table_id.clone(),
        };
        let set_record = |sql: &'static str| {
            let pool = engine.pool.clone();
            let id = desc.table_id.clone();
            async move {
                sqlx::query(sql)
                    .bind(&id)
                    .execute(&pool)
                    .await
                    .expect("set the record");
            }
        };
        let set_table_status = |status: &'static str| {
            let pool = engine.pool.clone();
            let id = desc.table_id.clone();
            async move {
                sqlx::query(
                    "UPDATE tables SET table_status = ?, status_transition_at = NULL \
                     WHERE table_id = ?",
                )
                .bind(status)
                .bind(&id)
                .execute(&pool)
                .await
                .expect("set the table status");
            }
        };
        let listed = || async { engine.list_dead_restore_jobs(stale).await.expect("list") };

        // The state a dead restore leaves once the reconciler (or the copy's
        // own failure path) failed its record and the target's removal did
        // not land.
        set_table_status("CREATING").await;
        set_record(
            "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
             heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') \
             WHERE table_id = ?",
        )
        .await;
        let dead = listed().await;
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].status, JobStatus::Running);
        assert!(
            engine
                .fail_restore_job(
                    &key,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail")
        );
        assert_eq!(
            job_status(&engine, &desc.table_id).await.as_deref(),
            Some("FAILED")
        );
        assert_eq!(
            status_of(&engine, &desc.table_id).await.as_deref(),
            Some("CREATING")
        );

        // Fresh: `fail_restore_job` stamped `completed_at` a moment ago, and
        // whoever failed it may still be removing the target.
        assert!(
            listed().await.is_empty(),
            "a FAILED record within the stale window is left to its writer"
        );
        // Stale: listed, as FAILED, for the FAILED-target duty.
        set_record(
            "UPDATE table_restores SET completed_at = \
             strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') WHERE table_id = ?",
        )
        .await;
        let dead = listed().await;
        assert_eq!(dead.len(), 1, "{dead:?}");
        assert_eq!(dead[0].target, key);
        assert_eq!(dead[0].status, JobStatus::Failed);
        assert_eq!(dead[0].kind, RestoreKind::Legacy);
        assert_eq!(dead[0].source_backup_arn, backup.backup_arn);
        // A FAILED record without `completed_at` is aged by its heartbeat:
        // fresh, not listed; stale, listed.
        set_record(
            "UPDATE table_restores SET completed_at = NULL, \
             heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') WHERE table_id = ?",
        )
        .await;
        assert!(
            listed().await.is_empty(),
            "a FAILED record with a fresh heartbeat and no completed_at is fresh"
        );
        set_record(
            "UPDATE table_restores SET heartbeat_at = \
             strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') WHERE table_id = ?",
        )
        .await;
        assert_eq!(listed().await.len(), 1);
        // A FAILED record whose table the removal already moved to DELETING
        // (the claim landed, the drop did not) is the control plane's row.
        set_table_status("DELETING").await;
        assert!(
            listed().await.is_empty(),
            "a DELETING table is not a target"
        );
        set_table_status("CREATING").await;

        // The reconciler's FAILED-target duty: no second FAILED write, the
        // target removed, with its record and its data tables.
        assert!(
            !engine
                .fail_restore_job(
                    &key,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail again"),
            "a FAILED record is not RUNNING and is not written FAILED again"
        );
        assert!(engine.remove_restore_target(&key).await.expect("remove"));
        assert_eq!(status_of(&engine, &desc.table_id).await, None);
        let data_table: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
        )
        .bind(format!("_ddb_{}", desc.table_id))
        .fetch_one(&engine.pool)
        .await
        .expect("exists");
        assert!(!data_table, "data table left behind");
        let registrations: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM table_restores WHERE table_id = ?")
                .bind(&desc.table_id)
                .fetch_one(&engine.pool)
                .await
                .expect("registrations");
        assert_eq!(registrations, 0, "the record goes with its target");
        assert!(listed().await.is_empty());
        engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("the backup is free once the target is gone");

        // A FAILED record whose table is ACTIVE (a flip that won against a
        // late FAILED write) is nobody's duty.
        let backup = engine
            .create(ACCOUNT, "src", "bkp2", JobPermit::detached())
            .await
            .expect("backup again");
        let again = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore again");
        assert_eq!(
            status_of(&engine, &again.table_id).await.as_deref(),
            Some("ACTIVE")
        );
        sqlx::query(
            "UPDATE table_restores SET status = 'FAILED', completed_at = \
             strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') WHERE table_id = ?",
        )
        .bind(&again.table_id)
        .execute(&engine.pool)
        .await
        .expect("fail the record of an ACTIVE table");
        assert!(
            listed().await.is_empty(),
            "a FAILED record of an ACTIVE table is not listed"
        );
    }

    /// A CREATING backup row is abandoned only while no task of this process
    /// holds its slot: a running create is left alone and its row is not
    /// deletable; a dead one (a crash, or the previous run) is removed with
    /// its rows by the call that reports it (`removed: true`), with no
    /// tombstone, and the reconciler then only logs it. A finished backup is
    /// never reported.
    #[tokio::test]
    async fn an_abandoned_creating_backup_is_removed_by_the_call_that_reports_it() {
        use crate::backup_catalog::{JobSlots, legacy_backup_slot_key};
        let stale = Duration::from_secs(300);
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        assert!(
            engine
                .abandoned_creating_backups(stale)
                .await
                .expect("list")
                .is_empty(),
            "an AVAILABLE backup is not abandoned"
        );
        sqlx::query("UPDATE backups SET backup_status = 'CREATING' WHERE backup_arn = ?")
            .bind(&backup.backup_arn)
            .execute(&engine.pool)
            .await
            .expect("simulate a crash");
        let listed = engine
            .list(ACCOUNT, Some("src"))
            .await
            .expect("list CREATING backup");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].backup_status, "CREATING");
        let described = engine
            .describe(ACCOUNT, &backup.backup_arn)
            .await
            .expect("describe CREATING backup");
        assert_eq!(described.backup_details.backup_status, "CREATING");

        // The slot a running create holds: not abandoned, not deletable.
        let held = JobSlots::take(
            &engine.job_slots,
            legacy_backup_slot_key(&backup.backup_arn),
        )
        .expect("free slot");
        assert!(
            engine
                .abandoned_creating_backups(stale)
                .await
                .expect("list")
                .is_empty(),
            "a CREATING row whose create is running is not abandoned"
        );
        let err = engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("a backup still being created is not deletable");
        assert!(
            matches!(&err, StorageError::Validation(m) if m.starts_with("Backup not found")),
            "{err:?}"
        );
        assert_eq!(
            engine
                .describe(ACCOUNT, &backup.backup_arn)
                .await
                .expect("still there")
                .backup_details
                .backup_status,
            "CREATING"
        );
        drop(held);

        // No slot: dead. Removed with its rows by this call.
        let abandoned = engine
            .abandoned_creating_backups(stale)
            .await
            .expect("list");
        assert_eq!(abandoned.len(), 1, "{abandoned:?}");
        assert_eq!(abandoned[0].account_id, ACCOUNT);
        assert_eq!(abandoned[0].backup_arn, backup.backup_arn);
        assert!(
            abandoned[0].removed,
            "SQLite removes the row in the reporting call"
        );
        let leftovers: (i64, i64, i64) = sqlx::query_as(
            "SELECT \
             (SELECT COUNT(*) FROM backups WHERE backup_arn = ?1), \
             (SELECT COUNT(*) FROM backup_items WHERE backup_arn = ?1), \
             (SELECT COUNT(*) FROM backup_definitions WHERE backup_arn = ?1)",
        )
        .bind(&backup.backup_arn)
        .fetch_one(&engine.pool)
        .await
        .expect("leftovers");
        assert_eq!(
            leftovers,
            (0, 0, 0),
            "a backup that never finished leaves no tombstone"
        );
        assert!(
            engine
                .abandoned_creating_backups(stale)
                .await
                .expect("second list")
                .is_empty()
        );
        let err = engine
            .describe(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("gone");
        assert!(
            matches!(&err, StorageError::Validation(m) if m.starts_with("Backup not found")),
            "{err:?}"
        );
    }

    /// The window between a read of the CREATING rows and the removal: a
    /// create that commits AVAILABLE and frees its slot in between keeps its
    /// backup. The removal runs under the engine write lock and deletes only
    /// `backup_status = 'CREATING'` rows, so with the lock held by the test
    /// (as a committing create holds it) the reconciler's call waits, and
    /// once the row is AVAILABLE and the lock free it reports nothing and
    /// removes nothing: the backup and its items are intact. A second
    /// CREATING row with no slot beside it is removed by the same call, so the
    /// write ran and its status predicate is what spared the first.
    #[tokio::test]
    async fn a_create_that_commits_available_during_the_abandoned_scan_keeps_its_backup() {
        use crate::backup_catalog::{JobSlots, legacy_backup_slot_key};
        let stale = Duration::from_secs(300);
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let finishing = engine
            .create(ACCOUNT, "src", "finishing", JobPermit::detached())
            .await
            .expect("backup");
        let dead = engine
            .create(ACCOUNT, "src", "dead", JobPermit::detached())
            .await
            .expect("backup");
        let items_of = |arn: String| {
            let pool = engine.pool.clone();
            async move {
                sqlx::query_scalar::<_, i64>(
                    "SELECT COUNT(*) FROM backup_items WHERE backup_arn = ?",
                )
                .bind(arn)
                .fetch_one(&pool)
                .await
                .expect("count")
            }
        };
        let item_count = items_of(finishing.backup_arn.clone()).await;
        assert!(item_count > 0);
        for arn in [&finishing.backup_arn, &dead.backup_arn] {
            sqlx::query("UPDATE backups SET backup_status = 'CREATING' WHERE backup_arn = ?")
                .bind(arn)
                .execute(&engine.pool)
                .await
                .expect("simulate two creates mid-copy");
        }
        // `finishing` is a running create: its slot is held until its row is
        // AVAILABLE. `dead` has no slot.
        let slot = JobSlots::take(
            &engine.job_slots,
            legacy_backup_slot_key(&finishing.backup_arn),
        )
        .expect("free slot");

        // The reconciler's scan arrives while a writer holds the lock; the
        // create commits AVAILABLE and frees its slot before the lock is
        // released.
        let writer = engine.write_lock.lock().await;
        let scan = {
            let engine = engine.clone();
            tokio::spawn(async move { engine.abandoned_creating_backups(stale).await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!scan.is_finished(), "the scan waits for the write lock");
        sqlx::query("UPDATE backups SET backup_status = 'AVAILABLE' WHERE backup_arn = ?")
            .bind(&finishing.backup_arn)
            .execute(&engine.pool)
            .await
            .expect("the create commits AVAILABLE");
        drop(slot);
        drop(writer);
        let abandoned = scan.await.unwrap().expect("scan");
        assert_eq!(
            abandoned
                .iter()
                .map(|a| a.backup_arn.as_str())
                .collect::<Vec<_>>(),
            [dead.backup_arn.as_str()],
            "only the row with no slot and still CREATING is removed"
        );
        assert_eq!(
            engine
                .describe(ACCOUNT, &finishing.backup_arn)
                .await
                .expect("the finished backup is intact")
                .backup_details
                .backup_status,
            "AVAILABLE"
        );
        assert_eq!(items_of(finishing.backup_arn.clone()).await, item_count);
        assert_eq!(items_of(dead.backup_arn.clone()).await, 0);
        assert!(
            engine
                .abandoned_creating_backups(stale)
                .await
                .expect("second scan")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn failed_backup_copy_removes_its_creating_row() {
        let (engine, path) = file_engine().await;
        let source = plain_table(&engine, "source").await;
        let table = crate::data::data_table_name(&source.table_id);
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {table} (pk, item_data) VALUES ('broken', 'not json')"
        )))
        .execute(&engine.pool)
        .await
        .expect("corrupt source row");

        engine
            .create(ACCOUNT, "source", "broken", JobPermit::detached())
            .await
            .expect_err("invalid source item must fail the backup");
        let leftovers: (i64, i64, i64) = sqlx::query_as(
            "SELECT \
             (SELECT COUNT(*) FROM backups WHERE backup_name = 'broken'), \
             (SELECT COUNT(*) FROM backup_definitions d \
              JOIN backups b ON b.backup_arn = d.backup_arn WHERE b.backup_name = 'broken'), \
             (SELECT COUNT(*) FROM backup_items i \
              JOIN backups b ON b.backup_arn = i.backup_arn WHERE b.backup_name = 'broken')",
        )
        .fetch_one(&engine.pool)
        .await
        .expect("leftovers");
        assert_eq!(leftovers, (0, 0, 0));
        close_file_engine(engine, &path).await;
    }

    #[tokio::test]
    async fn failed_copy_removes_the_target() {
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        // Corrupt one backup row so the copy fails part-way.
        sqlx::query(
            "UPDATE backup_items SET item_data = '{\"pk\": {\"S\": \"x\"}}' \
             WHERE id = (SELECT MAX(id) FROM backup_items WHERE backup_arn = ?)",
        )
        .bind(&backup.backup_arn)
        .execute(&engine.pool)
        .await
        .expect("corrupt");
        let before: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'")
                .fetch_one(&engine.pool)
                .await
                .expect("tables");
        // The registration succeeds; the detached copy fails part-way and
        // removes the target it created.
        let desc = start_restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("registration");
        assert!(
            !wait_for_copy(&engine, &desc.table_id).await,
            "an item without its sort key cannot restore"
        );
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tables WHERE table_name = 'dst'")
            .fetch_one(&engine.pool)
            .await
            .expect("rows");
        assert_eq!(rows, 0);
        let after: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'")
                .fetch_one(&engine.pool)
                .await
                .expect("tables");
        assert_eq!(
            after, before,
            "the target's data and index tables are dropped"
        );
    }

    #[tokio::test]
    async fn restore_intent_is_committed_with_target() {
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let input = serde_json::from_value(json!({
            "TableName": "dst",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");

        // This is the state exposed between target creation and the first copy
        // batch. Both rows must become visible together, before restore gives
        // DeleteBackup any chance to acquire the write lock.
        let desc = engine
            .create_table_for_restore(
                ACCOUNT,
                input,
                &RestoreRegistration {
                    backup_arn: &backup.backup_arn,
                    source_table_arn: "arn:aws:dynamodb:us-east-1:000000000000:table/src",
                    restore_date_time: backup.backup_creation_date_time,
                    owner_generation: extenddb_storage::backup_catalog::new_generation(),
                },
            )
            .await
            .expect("create restore target");
        let mut tx = engine.pool.begin().await.expect("read transaction");
        let state: (bool, bool) = sqlx::query_as(
            "SELECT \
             EXISTS(SELECT 1 FROM tables WHERE table_id = ? AND table_status = 'CREATING'), \
             EXISTS(SELECT 1 FROM table_restores \
                    WHERE table_id = ? AND source_backup_arn = ?)",
        )
        .bind(&desc.table_id)
        .bind(&desc.table_id)
        .bind(&backup.backup_arn)
        .fetch_one(&mut *tx)
        .await
        .expect("restore state");
        tx.commit().await.expect("read commit");
        assert_eq!(state, (true, true));

        let err = engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("restore intent must block deletion");
        assert!(
            matches!(err, extenddb_storage::error::StorageError::BackupInUse(_)),
            "{err:?}"
        );

        assert!(engine.abort_restore(&desc.table_id).await.expect("abort"));
        let intents: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM table_restores WHERE source_backup_arn = ?")
                .bind(&backup.backup_arn)
                .fetch_one(&engine.pool)
                .await
                .expect("intent count");
        assert_eq!(intents, 0, "target cleanup must remove restore intent");
        engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("backup is deletable after abort");
    }

    async fn create(engine: &SqliteEngine, input: serde_json::Value) -> String {
        let input: extenddb_core::types::CreateTableInput =
            serde_json::from_value(input).expect("input");
        engine
            .create_table_impl(ACCOUNT, input, false)
            .await
            .expect("create")
            .table_id
    }

    #[tokio::test]
    async fn multipart_key_backup_is_refused() {
        let engine = engine().await;
        create(
            &engine,
            json!({
                "TableName": "m",
                "KeySchema": [
                    {"AttributeName": "a", "KeyType": "HASH"},
                    {"AttributeName": "b", "KeyType": "HASH"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "a", "AttributeType": "S"},
                    {"AttributeName": "b", "AttributeType": "S"}
                ],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .await;
        let backup = engine
            .create(ACCOUNT, "m", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        // The refusal is the engine's (`ensure_restorable` in `restore`); this
        // checks the backend reports the backup's two-part key so it fires.
        let err = restore(&engine, "m2", &backup.backup_arn)
            .await
            .expect_err("refused");
        assert!(
            matches!(err, extenddb_storage::error::StorageError::Unsupported(_)),
            "{err:?}"
        );
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tables WHERE table_name = 'm2'")
            .fetch_one(&engine.pool)
            .await
            .expect("rows");
        assert_eq!(rows, 0);
    }

    /// SSE and the on-demand limits are carried by the restore; the table
    /// class is not (the service restores STANDARD, so the restored row has
    /// no class; the engine's `restore_input` drops it).
    #[tokio::test]
    async fn restore_keeps_sse_and_on_demand_limits_but_not_table_class() {
        let engine = engine().await;
        create(
            &engine,
            json!({
                "TableName": "c",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
                "TableClass": "STANDARD_INFREQUENT_ACCESS",
                "SSESpecification": {"Enabled": true, "SSEType": "KMS"},
                "OnDemandThroughput": {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 50}
            }),
        )
        .await;
        let backup = engine
            .create(ACCOUNT, "c", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        restore(&engine, "c2", &backup.backup_arn)
            .await
            .expect("restore");
        let read = |name: &'static str| {
            let pool = engine.pool.clone();
            async move {
                let row: (String, Option<String>, Option<String>, Option<String>) = sqlx::query_as(
                    "SELECT billing_mode, table_class, sse_specification, on_demand_throughput \
                     FROM tables WHERE table_name = ?",
                )
                .bind(name)
                .fetch_one(&pool)
                .await
                .expect("row");
                let json = |v: Option<String>| {
                    v.map(|s| serde_json::from_str::<serde_json::Value>(&s).expect("json"))
                };
                (row.0, row.1, json(row.2), json(row.3))
            }
        };
        let want = read("c").await;
        assert_eq!(want.1.as_deref(), Some("STANDARD_INFREQUENT_ACCESS"));
        assert!(want.2.is_some() && want.3.is_some(), "{want:?}");
        let got = read("c2").await;
        assert_eq!(got.1, None, "the restore does not carry the table class");
        assert_eq!((got.0, got.2, got.3), (want.0, want.2, want.3));
    }

    #[tokio::test]
    async fn restore_crosses_batch_boundaries_and_keeps_n_key_order() {
        let engine = engine().await;
        let src = indexed_table(&engine, "src").await;
        let (src_gsi_before,) = (index_tables(&engine, &src).await[0].1.clone(),);
        let base = crate::data::data_table_name(&src);
        // Add rows straight into the source, well past one read batch, with N
        // sort keys whose encoded order differs from their text order.
        let key_info = TableKeyInfo {
            table_name: "src".to_owned(),
            account_id: ACCOUNT.to_owned(),
            table_id: src.clone(),
            key_schema: serde_json::from_value(json!([
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ]))
            .expect("ks"),
            ..Default::default()
        };
        let mut key_info = key_info;
        key_info.base_key_schema = key_info.key_schema.clone();
        key_info.attribute_definitions = serde_json::from_value(json!([
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"}
        ]))
        .expect("ad");
        // More rows than one read batch (500), so the restore commits
        // several batches.
        for i in 0..700 {
            let n = if i % 2 == 0 {
                format!("-{i}.5")
            } else {
                format!("{}", i * 1000)
            };
            let item: Item = serde_json::from_value(json!({
                "pk": {"S": "bulk"}, "sk": {"N": n}, "g": {"S": "gbulk"}
            }))
            .expect("item");
            engine
                .put_item(
                    &key_info,
                    item,
                    false,
                    None,
                    &extenddb_core::expression::ExpressionMaps::default(),
                    None,
                )
                .await
                .expect("put");
        }
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        let dst = crate::data::data_table_name(&desc.table_id);
        assert_eq!(count(&engine, &dst).await, count(&engine, &base).await);
        assert_eq!(count(&engine, &dst).await, 730);
        // The physical rows are identical to the ones the write path made,
        // sort-key encoding included, so key order is preserved.
        let rows = |t: String| {
            let pool = engine.pool.clone();
            async move {
                sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                    "SELECT pk || '|' || sk_n || '|' || item_data FROM {t} ORDER BY pk, sk_n"
                )))
                .fetch_all(&pool)
                .await
                .expect("rows")
            }
        };
        assert_eq!(rows(dst).await, rows(base).await);
        let dst_gsi = index_tables(&engine, &desc.table_id).await[0].1.clone();
        let gsi_rows = |id: String| {
            let pool = engine.pool.clone();
            async move {
                sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(format!(
                    "SELECT pk || '|' || base_pk || '|' || base_sk_n || '|' || item_data \
                     FROM {} ORDER BY 1",
                    crate::data::index_table_name(&id)
                )))
                .fetch_all(&pool)
                .await
                .expect("gsi rows")
            }
        };
        assert_eq!(gsi_rows(dst_gsi).await, gsi_rows(src_gsi_before).await);
    }

    /// A database with the schema catalog 0.0.3 shipped, holding a backup in
    /// the row shape 0.0.3 wrote (`pk` empty, `sk` NULL, no definition), is
    /// brought to the latest migration by the runner, as `extenddb migrate
    /// --yes` does; the old backup then restores as it did before: keys and
    /// items, no secondary indexes.
    #[tokio::test]
    async fn a_0_0_3_database_migrates_and_its_backups_restore() {
        let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        sqlx::raw_sql(include_str!("../testdata/schema_0_0_3.sql"))
            .execute(&engine.pool)
            .await
            .expect("0.0.3 schema");
        sqlx::query("INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0') ON CONFLICT(key) DO UPDATE SET value = excluded.value")
            .execute(&engine.pool)
            .await
            .expect("delay");
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
            .bind(ACCOUNT)
            .execute(&engine.pool)
            .await
            .expect("account");
        let on_pool = crate::migrations::SqliteMigrations::on_pool(engine.pool.clone(), ":memory:")
            .expect("one connection");
        let runner = extenddb_storage::migrations::Runner::new(&on_pool, "test");
        assert!(
            matches!(
                runner.status().await.expect("status"),
                extenddb_storage::migrations::CatalogStatus::Behind { version: None, .. }
            ),
            "a 0.0.3 database has no ledger"
        );

        // A backup exactly as the 0.0.3 binary wrote one.
        let arn = format!("arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/old/backup/1-00000000");
        sqlx::query(
            "INSERT INTO backups (backup_arn, backup_name, table_id, table_name, account_id, \
             backup_status, backup_size_bytes, item_count, key_schema, attribute_definitions, \
             billing_mode) VALUES (?, 'b', 'gone', 'old', ?, 'AVAILABLE', 0, 3, ?, ?, \
             'PROVISIONED')",
        )
        .bind(&arn)
        .bind(ACCOUNT)
        .bind(r#"[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]"#)
        .bind(r#"[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}]"#)
        .execute(&engine.pool)
        .await
        .expect("old backup row");
        for i in 0..3 {
            sqlx::query(
                "INSERT INTO backup_items (backup_arn, pk, sk, item_data) VALUES (?, '', NULL, ?)",
            )
            .bind(&arn)
            .bind(format!(
                r#"{{"pk":{{"S":"a"}},"sk":{{"N":"{i}"}},"v":{{"S":"x{i}"}}}}"#
            ))
            .execute(&engine.pool)
            .await
            .expect("old backup item");
        }

        // Migration 1 rebuilds backup_items and says how many rows it copied.
        let report = runner.migrate().await.expect("migrate");
        let baseline_notes = report.applied[0].notes.join("\n");
        assert!(
            baseline_notes.contains("copying 3 row(s)"),
            "{baseline_notes}"
        );
        assert!(
            matches!(
                runner.status().await.expect("status after"),
                extenddb_storage::migrations::CatalogStatus::Current { .. }
            ),
            "current after the run"
        );
        let id_is_primary_key: i64 = sqlx::query_scalar(
            "SELECT pk FROM pragma_table_info('backup_items') WHERE name = 'id'",
        )
        .fetch_one(&engine.pool)
        .await
        .expect("backup_items id");
        assert_eq!(id_is_primary_key, 1);
        let migrated_items: Vec<(i64, String)> =
            sqlx::query_as("SELECT id, item_data FROM backup_items ORDER BY id")
                .fetch_all(&engine.pool)
                .await
                .expect("migrated backup items");
        assert_eq!(
            migrated_items.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert!(migrated_items[0].1.contains("x0"));
        assert!(migrated_items[1].1.contains("x1"));
        assert!(migrated_items[2].1.contains("x2"));
        let desc = restore(&engine, "new", &arn)
            .await
            .expect("restore a 0.0.3 backup");
        assert!(index_tables(&engine, &desc.table_id).await.is_empty());
        assert_eq!(
            count(&engine, &crate::data::data_table_name(&desc.table_id)).await,
            3
        );
        let pt: String =
            sqlx::query_scalar("SELECT provisioned_throughput FROM tables WHERE table_id = ?")
                .bind(&desc.table_id)
                .fetch_one(&engine.pool)
                .await
                .expect("throughput");
        let pt: serde_json::Value = serde_json::from_str(&pt).expect("json");
        assert_eq!(
            (
                pt["ReadCapacityUnits"].as_i64(),
                pt["WriteCapacityUnits"].as_i64()
            ),
            (Some(5), Some(5))
        );
    }

    #[tokio::test]
    async fn batches_are_cut_by_stored_bytes() {
        let engine = engine().await;
        sqlx::query("CREATE TABLE t (item_data TEXT NOT NULL)")
            .execute(&engine.pool)
            .await
            .expect("table");
        // One row over the budget on its own, then small rows, then two rows
        // that together exceed it.
        let big = "x".repeat(super::COPY_BATCH_BYTES + 10);
        let half = "y".repeat(super::COPY_BATCH_BYTES / 2 + 10);
        let mut rows = vec![big.clone()];
        rows.extend((0..10).map(|i| format!("small-{i}")));
        rows.push(half.clone());
        rows.push(half.clone());
        for r in &rows {
            sqlx::query("INSERT INTO t (item_data) VALUES (?)")
                .bind(r)
                .execute(&engine.pool)
                .await
                .expect("insert");
        }
        let mut tx = engine.pool.begin().await.expect("tx");
        let mut last = 0;
        let mut seen: Vec<String> = Vec::new();
        let mut batches: Vec<usize> = Vec::new();
        loop {
            let batch = super::next_batch(&mut tx, "t", "rowid", None, last)
                .await
                .expect("batch");
            let Some(&(tail, _)) = batch.last() else {
                break;
            };
            let bytes: usize = batch.iter().map(|(_, d)| d.len()).sum();
            assert!(
                batch.len() == 1 || bytes <= super::COPY_BATCH_BYTES,
                "{bytes}"
            );
            batches.push(batch.len());
            seen.extend(batch.into_iter().map(|(_, d)| d));
            last = tail;
        }
        assert_eq!(seen, rows, "every row once, in order");
        // The oversized row alone; then small rows and one half; then the other half.
        assert_eq!(batches, vec![1, 11, 1]);
    }

    #[tokio::test]
    async fn delete_table_refuses_a_restore_in_progress() {
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        // Back to the state the target is in while its copy runs.
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .execute(&engine.pool)
        .await
        .expect("in progress");
        let err = extenddb_storage::TableEngine::delete_table(
            &engine,
            ACCOUNT,
            extenddb_core::types::DeleteTableInput {
                table_name: "dst".to_owned(),
            },
        )
        .await
        .expect_err("refused");
        assert!(
            matches!(err, extenddb_storage::error::StorageError::IndexesInUse(_)),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn restore_summary_and_backup_in_use() {
        use extenddb_storage::TableEngine;
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        let describe = |name: &'static str| {
            let engine = &engine;
            async move {
                engine
                    .describe_table(
                        ACCOUNT,
                        extenddb_core::types::DescribeTableInput {
                            table_name: name.to_owned(),
                        },
                    )
                    .await
                    .expect("describe")
            }
        };
        let done = describe("dst").await.restore_summary.expect("summary");
        assert_eq!(
            done.source_backup_arn.as_deref(),
            Some(backup.backup_arn.as_str())
        );
        let src_arn = describe("src").await.table_arn;
        assert_eq!(done.source_table_arn.as_deref(), Some(src_arn.as_str()));
        // The backup's creation time, as the service reports it.
        assert_eq!(done.restore_date_time, backup.backup_creation_date_time);
        assert!(!done.restore_in_progress);
        assert!(done.restore_date_time > 0.0);
        assert!(describe("src").await.restore_summary.is_none());

        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .execute(&engine.pool)
        .await
        .expect("in progress");
        assert!(
            describe("dst")
                .await
                .restore_summary
                .expect("summary")
                .restore_in_progress
        );
        let err = engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("in use");
        assert!(
            matches!(err, extenddb_storage::error::StorageError::BackupInUse(_)),
            "{err:?}"
        );

        sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_id = ?")
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("finished");
        engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("deletable once the restore is done");
        let after = describe("dst").await.restore_summary.expect("summary");
        assert_eq!(
            after.source_backup_arn.as_deref(),
            Some(backup.backup_arn.as_str())
        );
    }

    async fn file_engine() -> (SqliteEngine, std::path::PathBuf) {
        file_engine_with_pool_size(4).await
    }

    async fn file_engine_with_pool_size(pool_size: u32) -> (SqliteEngine, std::path::PathBuf) {
        let target = std::env::var_os("CARGO_TARGET_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target")
            });
        assert!(target.is_dir(), "cargo target directory must exist");
        let path = target.join(format!("backup-test-{}.sqlite", uuid::Uuid::new_v4()));
        let engine = crate::test_engine::file_engine(&path, pool_size, 0, ACCOUNT).await;
        (engine, path)
    }

    async fn close_file_engine(engine: SqliteEngine, path: &std::path::Path) {
        engine.pool.close().await;
        drop(engine);
        for suffix in ["", "-wal", "-shm", ".lock"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    async fn plain_table(engine: &SqliteEngine, name: &str) -> TableKeyInfo {
        let table_id = create(
            engine,
            json!({
                "TableName": name,
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .await;
        let key_schema: Vec<extenddb_core::types::KeySchemaElement> =
            serde_json::from_value(json!([
                {"AttributeName": "pk", "KeyType": "HASH"}
            ]))
            .expect("key schema");
        TableKeyInfo {
            table_name: name.to_owned(),
            account_id: ACCOUNT.to_owned(),
            table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions: serde_json::from_value(json!([
                {"AttributeName": "pk", "AttributeType": "S"}
            ]))
            .expect("attribute definitions"),
            ..Default::default()
        }
    }

    async fn fill_table(engine: &SqliteEngine, key_info: &TableKeyInfo, count: i64) {
        let table = crate::data::data_table_name(&key_info.table_id);
        let sql = format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?) \
             INSERT INTO {table} (pk, item_data) \
             SELECT 'p' || i, json_object('pk', json_object('S', 'p' || i), \
                    'payload', json_object('S', ?)) FROM n"
        );
        let payload = "x".repeat(1024);
        let _writer = engine.write_lock.lock().await;
        let mut tx = engine
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .expect("write transaction");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(count)
            .bind(payload)
            .execute(&mut *tx)
            .await
            .expect("fill table");
        tx.commit().await.expect("commit fill");
    }

    #[tokio::test]
    async fn backup_batches_do_not_stall_an_unrelated_writer() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Instant;

        let (engine, path) = file_engine_with_pool_size(1).await;
        assert!(!engine.in_memory);
        assert_eq!(
            engine.pool.options().get_max_connections(),
            2,
            "file backups require concurrent WAL reader and batch writer connections"
        );
        let source = plain_table(&engine, "source").await;
        fill_table(&engine, &source, 5_000).await;
        let writer_key = plain_table(&engine, "writer").await;

        let stop = Arc::new(AtomicBool::new(false));
        let completions = Arc::new(Mutex::new(Vec::new()));
        let task_engine = engine.clone();
        let task_stop = Arc::clone(&stop);
        let task_completions = Arc::clone(&completions);
        let writer = tokio::spawn(async move {
            let mut i = 0_u64;
            while !task_stop.load(Ordering::Relaxed) {
                let item: Item = serde_json::from_value(json!({
                    "pk": {"S": format!("w{i}")}
                }))
                .expect("writer item");
                task_engine
                    .put_item(
                        &writer_key,
                        item,
                        false,
                        None,
                        &extenddb_core::expression::ExpressionMaps::default(),
                        None,
                    )
                    .await
                    .expect("writer put");
                task_completions
                    .lock()
                    .expect("completion lock")
                    .push(Instant::now());
                i += 1;
            }
        });
        while completions.lock().expect("completion lock").len() < 20 {
            tokio::task::yield_now().await;
        }

        let started = Instant::now();
        engine
            .create(ACCOUNT, "source", "concurrent", JobPermit::detached())
            .await
            .expect("backup");
        let finished = Instant::now();
        while completions
            .lock()
            .expect("completion lock")
            .last()
            .is_none_or(|t| *t <= finished)
        {
            tokio::task::yield_now().await;
        }
        stop.store(true, Ordering::Relaxed);
        writer.await.expect("writer task");

        {
            let times = completions.lock().expect("completion lock");
            assert!(
                times.iter().any(|t| *t > started && *t < finished),
                "the unrelated writer must make progress while the backup runs"
            );
            let backup_duration = finished.duration_since(started);
            let max_gap = times
                .windows(2)
                .filter(|pair| pair[0] <= finished && pair[1] >= started)
                .map(|pair| pair[1].duration_since(pair[0]))
                .max()
                .expect("writer gaps across backup");
            assert!(
                max_gap < backup_duration.mul_f64(0.75),
                "writer gap {max_gap:?} must be well below backup duration {backup_duration:?}"
            );
        }
        close_file_engine(engine, &path).await;
    }

    #[tokio::test]
    async fn backup_excludes_items_written_after_its_snapshot() {
        let (engine, path) = file_engine().await;
        let source = plain_table(&engine, "source").await;
        fill_table(&engine, &source, 5_000).await;

        let backup_engine = engine.clone();
        let backup = tokio::spawn(async move {
            backup_engine
                .create(ACCOUNT, "source", "snapshot", JobPermit::detached())
                .await
        });
        loop {
            let status: Option<String> = sqlx::query_scalar(
                "SELECT backup_status FROM backups WHERE backup_name = 'snapshot'",
            )
            .fetch_optional(&engine.pool)
            .await
            .expect("backup status");
            match status.as_deref() {
                Some("CREATING") => break,
                Some("AVAILABLE") => panic!("backup completed before the concurrent write"),
                None => tokio::task::yield_now().await,
                Some(other) => panic!("unexpected backup status {other}"),
            }
        }

        let late_item: Item = serde_json::from_value(json!({
            "pk": {"S": "late"}, "payload": {"S": "after snapshot"}
        }))
        .expect("late item");
        engine
            .put_item(
                &source,
                late_item,
                false,
                None,
                &extenddb_core::expression::ExpressionMaps::default(),
                None,
            )
            .await
            .expect("late put");
        assert!(
            !backup.is_finished(),
            "the source write must complete while backup copying continues"
        );
        let details = backup.await.expect("backup task").expect("backup");

        let backed_up: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM backup_items WHERE backup_arn = ?")
                .bind(&details.backup_arn)
                .fetch_one(&engine.pool)
                .await
                .expect("backup count");
        assert_eq!(backed_up, 5_000);
        let late_backed_up: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM backup_items \
             WHERE backup_arn = ? AND item_data LIKE '%after snapshot%')",
        )
        .bind(&details.backup_arn)
        .fetch_one(&engine.pool)
        .await
        .expect("late item lookup");
        assert!(!late_backed_up);
        let empty_keys: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM backup_items WHERE backup_arn = ? AND pk = ''",
        )
        .bind(&details.backup_arn)
        .fetch_one(&engine.pool)
        .await
        .expect("backup keys");
        assert_eq!(empty_keys, 0, "backup rows must retain their primary keys");
        close_file_engine(engine, &path).await;
    }

    #[tokio::test]
    async fn cancelled_create_backup_finishes_with_all_items() {
        let (engine, path) = file_engine_with_pool_size(2).await;
        let source = plain_table(&engine, "source").await;
        const SOURCE_ITEMS: i64 = 10_000;
        fill_table(&engine, &source, SOURCE_ITEMS).await;

        let request_engine = engine.clone();
        let request = tokio::spawn(async move {
            request_engine
                .create(
                    ACCOUNT,
                    "source",
                    "cancelled-request",
                    JobPermit::detached(),
                )
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let status: Option<String> = sqlx::query_scalar(
                    "SELECT backup_status FROM backups WHERE backup_name = 'cancelled-request'",
                )
                .fetch_optional(&engine.pool)
                .await
                .expect("backup status");
                match status.as_deref() {
                    Some("CREATING") => break,
                    Some(other) => panic!("unexpected backup status before cancellation: {other}"),
                    None => tokio::task::yield_now().await,
                }
            }
        })
        .await
        .expect("backup must enter CREATING");

        // This drops the request future that is awaiting CreateBackup's inner
        // JoinHandle. The detached copy task must remain alive.
        request.abort();
        assert!(
            request
                .await
                .expect_err("request was cancelled")
                .is_cancelled()
        );

        let (backup_arn, item_count): (String, i64) =
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                loop {
                    let row: Option<(String, String, i64)> = sqlx::query_as(
                        "SELECT backup_arn, backup_status, item_count FROM backups \
                         WHERE backup_name = 'cancelled-request'",
                    )
                    .fetch_optional(&engine.pool)
                    .await
                    .expect("backup row");
                    match row {
                        Some((arn, status, count)) if status == "AVAILABLE" => break (arn, count),
                        Some((_, status, _)) if status == "CREATING" => {
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                        Some((_, status, _)) => panic!("unexpected final backup status: {status}"),
                        None => panic!("detached backup disappeared"),
                    }
                }
            })
            .await
            .expect("detached backup must leave CREATING");
        assert_eq!(item_count, SOURCE_ITEMS);
        let copied: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM backup_items WHERE backup_arn = ?")
                .bind(&backup_arn)
                .fetch_one(&engine.pool)
                .await
                .expect("copied item count");
        assert_eq!(copied, SOURCE_ITEMS);

        close_file_engine(engine, &path).await;
    }

    /// A table with a GSI and an LSI, filled straight through SQL with
    /// `count` items of about 1 KiB, each carrying both index keys. The
    /// source's own index tables stay empty; a backup reads only `item_data`.
    async fn bulk_indexed_table(engine: &SqliteEngine, name: &str, count: i64) -> String {
        let table_id = create(
            engine,
            json!({
                "TableName": name,
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "g", "AttributeType": "S"},
                    {"AttributeName": "l", "AttributeType": "S"}
                ],
                "BillingMode": "PAY_PER_REQUEST",
                "GlobalSecondaryIndexes": [{
                    "IndexName": "gi",
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }],
                "LocalSecondaryIndexes": [{
                    "IndexName": "li",
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "l", "KeyType": "RANGE"}
                    ],
                    "Projection": {"ProjectionType": "KEYS_ONLY"}
                }]
            }),
        )
        .await;
        let table = crate::data::data_table_name(&table_id);
        let sql = format!(
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < ?) \
             INSERT INTO {table} (pk, sk_s, item_data) \
             SELECT 'p' || (i % 50), 's' || i, json_object(\
                 'pk', json_object('S', 'p' || (i % 50)), \
                 'sk', json_object('S', 's' || i), \
                 'g', json_object('S', 'g' || (i % 7)), \
                 'l', json_object('S', 'l' || i), \
                 'payload', json_object('S', ?)) FROM n"
        );
        let _writer = engine.write_lock.lock().await;
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(count)
            .bind("x".repeat(1024))
            .execute(&engine.pool)
            .await
            .expect("fill table");
        table_id
    }

    /// Rows in the target's base table and in each of its index tables.
    async fn target_counts(engine: &SqliteEngine, table_id: &str) -> (i64, Vec<(String, i64)>) {
        let base = count(engine, &crate::data::data_table_name(table_id)).await;
        let mut indexes = Vec::new();
        for (name, id) in index_tables(engine, table_id).await {
            indexes.push((
                name,
                count(engine, &crate::data::index_table_name(&id)).await,
            ));
        }
        (base, indexes)
    }

    async fn status_of(engine: &SqliteEngine, table_id: &str) -> Option<String> {
        sqlx::query_scalar("SELECT table_status FROM tables WHERE table_id = ?")
            .bind(table_id)
            .fetch_optional(&engine.pool)
            .await
            .expect("status")
    }

    /// Items in the bulk tests: more than four copy batches (500 items each).
    const BULK_ITEMS: i64 = 2_400;

    /// RestoreTableFromBackup returns once the target is registered, while
    /// the copy is still running, and the detached copy then fills the base
    /// table, the GSI, and the LSI across several batches and flips the
    /// target ACTIVE.
    #[tokio::test]
    async fn restore_returns_creating_and_the_detached_copy_finishes() {
        let (engine, path) = file_engine().await;
        bulk_indexed_table(&engine, "src", BULK_ITEMS).await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        assert!(
            BULK_ITEMS > i64::try_from(super::COPY_BATCH_ITEMS).expect("batch") * 2,
            "the copy must span at least two batches"
        );

        let desc = start_restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");
        // The targeted assertion: at return the copy has not finished. A
        // restore that copied inside the request returns an ACTIVE, full table.
        assert_eq!(
            status_of(&engine, &desc.table_id).await.as_deref(),
            Some("CREATING"),
            "the restore must return before its copy completes"
        );
        let (at_return, _) = target_counts(&engine, &desc.table_id).await;
        assert!(at_return < BULK_ITEMS, "copied {at_return} before return");
        assert_eq!(
            desc.table_status,
            extenddb_core::types::TableStatus::Creating
        );
        let summary = desc.restore_summary.clone().expect("summary");
        assert!(summary.restore_in_progress);

        // Liveness: the copy moves and completes.
        assert!(
            wait_for_copy(&engine, &desc.table_id).await,
            "target removed"
        );
        let (base, indexes) = target_counts(&engine, &desc.table_id).await;
        assert_eq!(base, BULK_ITEMS);
        assert_eq!(
            indexes,
            vec![("gi".to_owned(), BULK_ITEMS), ("li".to_owned(), BULK_ITEMS)]
        );
        // ItemCount and TableSizeBytes are 0 at ACTIVE, as the service
        // reports a restored table (measured: 0 and 0 on a restore of a
        // source that reported 20 items).
        let counts: (i64, i64) =
            sqlx::query_as("SELECT item_count, table_size_bytes FROM tables WHERE table_id = ?")
                .bind(&desc.table_id)
                .fetch_one(&engine.pool)
                .await
                .expect("item count");
        assert_eq!(counts, (0, 0), "the restored table's counts at ACTIVE");
        close_file_engine(engine, &path).await;
    }

    /// The request future is dropped after its first poll, before it can
    /// return (a client that disconnects). The restore still registers,
    /// copies, and reaches ACTIVE with every item.
    #[tokio::test]
    async fn a_dropped_restore_request_still_reaches_active() {
        use futures::FutureExt;
        let (engine, path) = file_engine().await;
        bulk_indexed_table(&engine, "src", BULK_ITEMS).await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let request = restore_request(&engine, "dst", &backup.backup_arn)
            .await
            .expect("request");

        let polled_once = engine
            .restore(ACCOUNT, request, JobPermit::detached())
            .now_or_never();
        assert!(
            polled_once.is_none(),
            "the restore cannot complete in one poll; this test needs it pending"
        );
        // The future is gone. The restore it started must appear and finish.
        let table_id: String = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let id: Option<String> =
                    sqlx::query_scalar("SELECT table_id FROM tables WHERE table_name = 'dst'")
                        .fetch_optional(&engine.pool)
                        .await
                        .expect("target");
                match id {
                    Some(id) => break id,
                    None => tokio::time::sleep(Duration::from_millis(5)).await,
                }
            }
        })
        .await
        .expect("the dropped request's restore must still create the target");
        assert!(
            wait_for_copy(&engine, &table_id).await,
            "the dropped request's restore must reach ACTIVE"
        );
        let (base, indexes) = target_counts(&engine, &table_id).await;
        assert_eq!(base, BULK_ITEMS);
        assert_eq!(
            indexes,
            vec![("gi".to_owned(), BULK_ITEMS), ("li".to_owned(), BULK_ITEMS)]
        );
        close_file_engine(engine, &path).await;
    }

    /// While the detached copy runs, DeleteBackup of the source is
    /// BackupInUse and DeleteTable of the target is refused; once the target
    /// is ACTIVE both succeed.
    #[tokio::test]
    async fn backup_and_target_are_protected_while_the_copy_runs() {
        use extenddb_storage::TableEngine;
        let (engine, path) = file_engine().await;
        bulk_indexed_table(&engine, "src", BULK_ITEMS).await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let desc = start_restore(&engine, "dst", &backup.backup_arn)
            .await
            .expect("restore");

        let err = engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("the source backup is in use while the copy runs");
        assert!(matches!(err, StorageError::BackupInUse(_)), "{err:?}");
        let delete_target = || {
            engine.delete_table(
                ACCOUNT,
                extenddb_core::types::DeleteTableInput {
                    table_name: "dst".to_owned(),
                },
            )
        };
        let err = delete_target()
            .await
            .expect_err("the target cannot be deleted while it is restored");
        assert!(
            matches!(&err, StorageError::IndexesInUse(m) if m.contains("being restored")),
            "{err:?}"
        );
        // Both refusals were observed during the copy, not after it.
        assert_eq!(
            status_of(&engine, &desc.table_id).await.as_deref(),
            Some("CREATING")
        );

        assert!(
            wait_for_copy(&engine, &desc.table_id).await,
            "target removed"
        );
        assert_eq!(
            count(&engine, &crate::data::data_table_name(&desc.table_id)).await,
            BULK_ITEMS
        );
        engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("deletable once the restore is done");
        delete_target()
            .await
            .expect("the target is deletable once ACTIVE");
        close_file_engine(engine, &path).await;
    }

    /// A target registered but never copied (a process that exited between
    /// registration and copy) holds its backup in use. At startup every
    /// RUNNING record's heartbeat is aged to the epoch, so the reconciler's
    /// duties find the restore dead on their first run, fail it and remove
    /// the target, its registration with it, which frees the source backup.
    #[tokio::test]
    async fn a_restart_ages_an_interrupted_restore_so_the_reconciler_removes_it() {
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::{RestoreKind, RestoreTargetKey, UNOWNED_GENERATION};
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let request = restore_request(&engine, "dst", &backup.backup_arn)
            .await
            .expect("request");
        let generation = extenddb_storage::backup_catalog::new_generation();
        let desc = engine
            .create_table_for_restore(
                ACCOUNT,
                request.input,
                &RestoreRegistration {
                    backup_arn: &request.backup_arn,
                    source_table_arn: &request.source_table_arn,
                    restore_date_time: request.restore_date_time,
                    owner_generation: generation,
                },
            )
            .await
            .expect("register without a copy");
        let err = engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("registered restore holds the backup");
        assert!(matches!(err, StorageError::BackupInUse(_)), "{err:?}");
        let stale = Duration::from_secs(300);
        assert!(
            engine
                .list_dead_restore_jobs(stale)
                .await
                .expect("list")
                .is_empty(),
            "a record registered a moment ago is not stale"
        );

        // The startup step: the previous process owned every RUNNING record.
        let aged = engine
            .expire_restore_job_heartbeats()
            .await
            .expect("expire");
        assert_eq!(aged, vec![("dst".to_owned(), RestoreKind::Legacy)]);
        let (heartbeat, record_generation): (String, i64) = sqlx::query_as(
            "SELECT heartbeat_at, owner_generation FROM table_restores WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .fetch_one(&engine.pool)
        .await
        .expect("record");
        assert_eq!(heartbeat, "1970-01-01T00:00:00.000Z");
        assert_eq!(
            record_generation,
            i64::try_from(generation).unwrap(),
            "aging touches the heartbeat alone"
        );
        assert!(
            engine
                .expire_restore_job_heartbeats()
                .await
                .expect("expire again")
                .is_empty(),
            "a record is reported once"
        );

        // The reconciler's duties on the first cycle.
        let dead = engine.list_dead_restore_jobs(stale).await.expect("list");
        assert_eq!(dead.len(), 1, "{dead:?}");
        let target = RestoreTargetKey {
            account_id: ACCOUNT.to_owned(),
            table_name: "dst".to_owned(),
            table_id: desc.table_id.clone(),
        };
        assert_eq!(dead[0].target, target);
        assert_eq!(dead[0].heartbeat_at, 0.0);
        assert_ne!(dead[0].owner_generation, UNOWNED_GENERATION);
        assert!(
            engine
                .fail_restore_job(
                    &target,
                    dead[0].owner_generation,
                    dead[0].heartbeat_at,
                    "owner dead"
                )
                .await
                .expect("fail")
        );
        assert!(engine.remove_restore_target(&target).await.expect("remove"));
        assert_eq!(status_of(&engine, &desc.table_id).await, None);
        let registrations: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM table_restores WHERE table_id = ?")
                .bind(&desc.table_id)
                .fetch_one(&engine.pool)
                .await
                .expect("registrations");
        assert_eq!(registrations, 0);
        engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("the backup is free once the target is gone");
    }

    /// table_restores records the source table ARN and the restore time the
    /// engine passed, and DescribeTable reports both unchanged.
    #[tokio::test]
    async fn the_registration_records_the_source_table_arn_and_restore_time() {
        use extenddb_storage::TableEngine;
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let mut request = restore_request(&engine, "dst", &backup.backup_arn)
            .await
            .expect("request");
        // Distinct from both the backup's time and now, so only the passed
        // value can produce it.
        request.restore_date_time = 1_791_976_431.438;
        request.source_table_arn = "arn:aws:dynamodb:us-east-1:000000000000:table/elsewhere".into();
        let desc = engine
            .restore(ACCOUNT, request, JobPermit::detached())
            .await
            .expect("restore");
        assert!(wait_for_copy(&engine, &desc.table_id).await);

        let (arn, source_table_arn, at): (String, Option<String>, String) = sqlx::query_as(
            "SELECT source_backup_arn, source_table_arn, restore_date_time \
             FROM table_restores WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .fetch_one(&engine.pool)
        .await
        .expect("registration");
        assert_eq!(arn, backup.backup_arn);
        assert_eq!(
            source_table_arn.as_deref(),
            Some("arn:aws:dynamodb:us-east-1:000000000000:table/elsewhere")
        );
        assert_eq!(at, "2026-10-14T11:13:51.438000Z");

        let summary = engine
            .describe_table(
                ACCOUNT,
                extenddb_core::types::DescribeTableInput {
                    table_name: "dst".to_owned(),
                },
            )
            .await
            .expect("describe")
            .restore_summary
            .expect("summary");
        assert_eq!(summary.restore_date_time, 1_791_976_431.438);
        assert_eq!(
            summary.source_table_arn.as_deref(),
            Some("arn:aws:dynamodb:us-east-1:000000000000:table/elsewhere")
        );
    }

    /// Backup ids come from the shared helper (14-digit zero-padded epoch
    /// milliseconds, 8 hex), and the creation time CreateBackup,
    /// DescribeBackup, ListBackups, and backup_restore_source report is the
    /// id's own instant, to the millisecond. ListBackups carries the table id.
    #[tokio::test]
    async fn backup_ids_and_times_come_from_the_shared_helper() {
        let engine = engine().await;
        let src = indexed_table(&engine, "src").await;
        // A backup whose millisecond part is non-zero shows the time is not
        // truncated to the second; 999 in 1000 are, so a few tries suffice.
        let mut fractional = None;
        for i in 0..20 {
            let backup = engine
                .create(ACCOUNT, "src", &format!("bkp{i}"), JobPermit::detached())
                .await
                .expect("backup");
            let id = backup.backup_arn.rsplit('/').next().expect("id").to_owned();
            assert_eq!(id.len(), 23, "{id}");
            assert!(id.starts_with('0'), "zero-padded: {id}");
            let from_id = extenddb_storage::util::backup_creation_date_time(&backup.backup_arn)
                .expect("id in the shared shape");
            assert_eq!(backup.backup_creation_date_time, from_id);
            assert_eq!(
                backup.backup_arn,
                extenddb_storage::util::backup_arn("us-east-1", ACCOUNT, "src", &id)
            );
            let described = engine
                .describe(ACCOUNT, &backup.backup_arn)
                .await
                .expect("describe");
            assert_eq!(described.backup_details.backup_creation_date_time, from_id);
            let source = engine
                .restore_source(ACCOUNT, &backup.backup_arn)
                .await
                .expect("source");
            assert_eq!(source.backup_creation_date_time, from_id);
            if from_id.fract() != 0.0 {
                fractional = Some(backup.backup_arn);
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let fractional = fractional.expect("some backup with a non-zero millisecond");
        let listed = engine.list(ACCOUNT, Some("src")).await.expect("list");
        let summary = listed
            .iter()
            .find(|b| b.backup_arn == fractional)
            .expect("listed");
        assert_eq!(
            summary.backup_creation_date_time,
            extenddb_storage::util::backup_creation_date_time(&fractional).expect("time")
        );
        assert!(summary.backup_creation_date_time.fract() != 0.0);
        assert!(listed.iter().all(|b| b.table_id == src), "{listed:?}");
    }

    /// backup_restore_source reports the source table and the captured
    /// definition, including the TTL and stream settings DescribeBackup shows.
    #[tokio::test]
    async fn the_restore_source_carries_the_definition_ttl_and_stream() {
        use extenddb_storage::{MetadataEngine, TableEngine};
        let engine = engine().await;
        let src = indexed_table(&engine, "src").await;
        engine
            .update_ttl(ACCOUNT, "src", "expires", true)
            .await
            .expect("ttl");
        sqlx::query(
            "UPDATE tables SET stream_specification = \
             '{\"StreamEnabled\":true,\"StreamViewType\":\"NEW_IMAGE\"}' WHERE table_id = ?",
        )
        .bind(&src)
        .execute(&engine.pool)
        .await
        .expect("stream");
        let backup = engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("backup");
        let source = engine
            .restore_source(ACCOUNT, &backup.backup_arn)
            .await
            .expect("source");
        let table = engine
            .describe_table(
                ACCOUNT,
                extenddb_core::types::DescribeTableInput {
                    table_name: "src".to_owned(),
                },
            )
            .await
            .expect("describe");
        assert_eq!(source.source_table_name, "src");
        assert_eq!(source.source_table_id, src);
        assert_eq!(source.source_table_arn, table.table_arn);
        assert_eq!(source.item_count, 30);
        assert_eq!(source.billing_mode, "PROVISIONED");
        let pt = source.provisioned_throughput.clone().expect("throughput");
        assert_eq!((pt.read_capacity_units, pt.write_capacity_units), (7, 9));
        let definition = source.definition.clone().expect("definition");
        assert_eq!(definition.global_secondary_indexes.len(), 1);
        assert_eq!(definition.local_secondary_indexes.len(), 1);
        let ttl = definition.time_to_live.expect("ttl");
        assert_eq!(
            ttl.time_to_live_status,
            extenddb_core::types::TimeToLiveStatus::Enabled
        );
        assert_eq!(ttl.attribute_name.as_deref(), Some("expires"));
        let stream = definition.stream_specification.expect("stream");
        assert!(stream.stream_enabled);
        assert_eq!(source.legacy_vector_index_count, 0);

        // Not AVAILABLE, or another account's: not found.
        for (account, arn) in [
            ("111111111111", backup.backup_arn.as_str()),
            (
                ACCOUNT,
                "arn:aws:dynamodb:us-east-1:000000000000:table/src/backup/x",
            ),
        ] {
            let err = engine
                .restore_source(account, arn)
                .await
                .expect_err("not found");
            assert!(
                matches!(&err, StorageError::Validation(m) if m.starts_with("Backup not found")),
                "{err:?}"
            );
        }
    }

    /// `DescribeBackup` and the restore source report the backed-up table's
    /// `CreationDateTime` as `DescribeTable` reports it, and keep it once the
    /// table is deleted, as `DynamoDB` does (measured in us-east-1 on
    /// 2027-01-02). A backup whose definition does not record it, as an
    /// earlier release's does not, reports the table's row while the table
    /// exists and its own creation time after. On both create paths: the
    /// in-memory engine's single connection and the file's WAL snapshot.
    #[tokio::test]
    async fn a_backup_reports_the_tables_creation_time() {
        use extenddb_storage::TableEngine;
        async fn reported(engine: &SqliteEngine, arn: &str) -> (f64, f64) {
            let described = engine.describe(ACCOUNT, arn).await.expect("describe");
            let source = engine.restore_source(ACCOUNT, arn).await.expect("source");
            (
                described.source_table_details.table_creation_date_time,
                source.table_creation_date_time,
            )
        }
        let (file, path) = file_engine().await;
        for engine in [engine().await, file.clone()] {
            let table_id = plain_table(&engine, "src").await.table_id;
            // A stored time with milliseconds, long before the backup.
            sqlx::query(
                "UPDATE tables SET creation_date_time = '2026-11-14T10:00:00.250Z' \
                 WHERE table_id = ?",
            )
            .bind(&table_id)
            .execute(&engine.pool)
            .await
            .expect("creation time");
            let table = engine
                .describe_table(
                    ACCOUNT,
                    extenddb_core::types::DescribeTableInput {
                        table_name: "src".to_owned(),
                    },
                )
                .await
                .expect("describe table");
            let table_time = table.creation_date_time.expect("creation time");
            assert!(
                (table_time - 1_794_650_400.0).abs() < f64::EPSILON,
                "{table_time}"
            );
            let recorded = engine
                .create(ACCOUNT, "src", "recorded", JobPermit::detached())
                .await
                .expect("backup");
            let earlier = engine
                .create(ACCOUNT, "src", "earlier", JobPermit::detached())
                .await
                .expect("backup");
            // What a backup an earlier release took holds: no recorded time.
            sqlx::query(
                "UPDATE backup_definitions \
                 SET definition = json_remove(definition, '$.TableCreationDateTime') \
                 WHERE backup_arn = ?",
            )
            .bind(&earlier.backup_arn)
            .execute(&engine.pool)
            .await
            .expect("earlier definition");
            for backup in [&recorded, &earlier] {
                assert_eq!(
                    reported(&engine, &backup.backup_arn).await,
                    (table_time, table_time),
                    "{}",
                    backup.backup_name
                );
            }

            engine
                .delete_table(
                    ACCOUNT,
                    extenddb_core::types::DeleteTableInput {
                        table_name: "src".to_owned(),
                    },
                )
                .await
                .expect("delete table");
            assert_eq!(
                reported(&engine, &recorded.backup_arn).await,
                (table_time, table_time)
            );
            let backup_time = earlier.backup_creation_date_time;
            assert_eq!(
                reported(&engine, &earlier.backup_arn).await,
                (backup_time, backup_time)
            );

            // A table created again under the name is another table: the
            // fallback reads the row of the backed-up table's id only.
            let again = plain_table(&engine, "src").await.table_id;
            sqlx::query(
                "UPDATE tables SET creation_date_time = '2026-12-01T00:00:00.000Z' \
                 WHERE table_id = ?",
            )
            .bind(&again)
            .execute(&engine.pool)
            .await
            .expect("creation time of the new table");
            assert_eq!(
                reported(&engine, &recorded.backup_arn).await,
                (table_time, table_time)
            );
            assert_eq!(
                reported(&engine, &earlier.backup_arn).await,
                (backup_time, backup_time)
            );
        }
        close_file_engine(file, &path).await;
    }

    /// A backup whose definition row is not JSON is still described, with the
    /// table's time as for a definition that records none, and deleted, as the
    /// engine's `DeleteBackup` expects of a damaged row.
    #[tokio::test]
    async fn a_backup_whose_definition_is_not_json_is_still_deleted() {
        use extenddb_storage::TableEngine;
        let engine = engine().await;
        plain_table(&engine, "src").await;
        let table_time = engine
            .describe_table(
                ACCOUNT,
                extenddb_core::types::DescribeTableInput {
                    table_name: "src".to_owned(),
                },
            )
            .await
            .expect("describe table")
            .creation_date_time
            .expect("creation time");
        let backup = engine
            .create(ACCOUNT, "src", "damaged", JobPermit::detached())
            .await
            .expect("backup");
        sqlx::query("UPDATE backup_definitions SET definition = '{not json' WHERE backup_arn = ?")
            .bind(&backup.backup_arn)
            .execute(&engine.pool)
            .await
            .expect("damage");
        let described = engine
            .describe(ACCOUNT, &backup.backup_arn)
            .await
            .expect("describe");
        let reported = described.source_table_details.table_creation_date_time;
        assert!((reported - table_time).abs() < f64::EPSILON, "{reported}");
        engine
            .delete(ACCOUNT, &backup.backup_arn)
            .await
            .expect("delete");
        let err = engine
            .describe(ACCOUNT, &backup.backup_arn)
            .await
            .expect_err("deleted");
        assert!(
            matches!(&err, StorageError::Validation(m) if m.starts_with("Backup not found")),
            "{err:?}"
        );
    }

    /// A configured pool_size the file backend raises is logged once, with
    /// the reason; one it keeps is not.
    #[tokio::test]
    async fn a_raised_pool_size_is_logged() {
        let (guard, logs) = crate::schema::log_capture::capture();
        let (engine, path) = file_engine_with_pool_size(1).await;
        close_file_engine(engine, &path).await;
        let (engine, path) = file_engine_with_pool_size(3).await;
        close_file_engine(engine, &path).await;
        drop(guard);
        let logs = logs.lock().expect("logs").clone();
        let raised: Vec<&String> = logs
            .iter()
            .filter(|l| l.contains("pool_size") && l.contains("raised"))
            .collect();
        assert_eq!(raised.len(), 1, "{logs:#?}");
        assert!(raised[0].starts_with("INFO"), "{raised:?}");
        assert!(raised[0].contains("pool_size 1 raised to 2"), "{raised:?}");
        assert!(raised[0].contains("pool_size >= 3"), "{raised:?}");
    }

    /// A server whose `backup.max_concurrent_jobs` is over the slot count of
    /// its configured pool raises the pool, once, with a warning naming both
    /// numbers, so the slot count meets the jobs; a pool whose slots already
    /// meet them, and an engine opened with no jobs, are left as configured
    /// and log nothing; the jobs over the slot cap raise the pool to the cap.
    #[tokio::test]
    async fn a_pool_raised_for_the_jobs_is_logged_and_its_slots_meet_them() {
        use super::pool_size_for_jobs;
        assert_eq!(pool_size_for_jobs(10, 4), 10, "the defaults need no raise");
        assert_eq!(pool_size_for_jobs(4, 4), 10);
        assert_eq!(pool_size_for_jobs(4, 1), 4);
        assert_eq!(pool_size_for_jobs(4, 2), 6);
        assert_eq!(pool_size_for_jobs(2, 0), 2);
        // An odd pool whose slots are exactly the jobs is kept: 11 holds 4
        // slots, and a strict comparison would lower it to 10.
        assert_eq!(pool_size_for_jobs(11, 4), 11);
        assert_eq!(pool_size_for_jobs(9, 4), 10, "9 holds 3 slots");
        assert_eq!(pool_size_for_jobs(10, 16), 34);
        assert_eq!(
            pool_size_for_jobs(10, 1024),
            34,
            "the slot cap bounds the raise"
        );
        for (pool, jobs) in [(1, 0), (4, 1), (4, 4), (10, 4), (3, 16), (10, 1024)] {
            assert!(
                backup_server_slot_count(pool_size_for_jobs(pool, jobs)) >= jobs.min(16),
                "pool {pool}, jobs {jobs}"
            );
        }

        let target = std::env::var_os("CARGO_TARGET_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target")
            });
        let path = target.join(format!("backup-test-{}.sqlite", uuid::Uuid::new_v4()));
        let path = path.to_str().expect("UTF-8 path").to_owned();
        let (guard, logs) = crate::schema::log_capture::capture();
        let raised = SqliteEngine::new_for_server(&path, 4, 4, "us-east-1", 409_600)
            .await
            .expect("engine");
        assert_eq!(
            raised.backup_server_slot_count, 4,
            "the slots meet the jobs"
        );
        assert!(
            raised.backup_server_slots.available_permits() == 4,
            "the semaphore has the raised count"
        );
        close_file_engine(raised, std::path::Path::new(&path)).await;
        let kept = SqliteEngine::new_for_server(&path, 10, 4, "us-east-1", 409_600)
            .await
            .expect("engine");
        assert_eq!(kept.backup_server_slot_count, 4);
        close_file_engine(kept, std::path::Path::new(&path)).await;
        let memory = SqliteEngine::new_for_server(":memory:", 10, 4, "us-east-1", 409_600)
            .await
            .expect("engine");
        assert_eq!(
            memory.backup_server_slot_count, 1,
            "an in-memory database has one connection and one slot whatever the jobs"
        );
        drop(memory);
        drop(guard);
        let logs = logs.lock().expect("logs").clone();
        let raised: Vec<&String> = logs
            .iter()
            .filter(|l| l.contains("pool_size") && l.contains("raised"))
            .collect();
        assert_eq!(raised.len(), 1, "{logs:#?}");
        assert!(raised[0].starts_with("WARN"), "{raised:?}");
        assert!(
            raised[0].contains("pool_size 4 raised to 10 for backup.max_concurrent_jobs = 4"),
            "{raised:?}"
        );
        assert!(raised[0].contains("has 4 server slots"), "{raised:?}");
    }

    /// The pool-raise warning says what the raised pool's slots admit: with
    /// the jobs within the slot cap, every job the permit admits; over the
    /// cap (16), the jobs the slot bound refuses, 17 to `max_concurrent_jobs`,
    /// as the limits document states it (a line saying the slot refused no
    /// admitted job at 20 jobs was wrong: it refuses the 17th).
    #[test]
    fn the_pool_raise_warning_names_the_jobs_the_slot_cap_refuses() {
        use super::{pool_raise_message, pool_size_for_jobs};
        let at_8 = pool_raise_message(10, pool_size_for_jobs(10, 8), 8);
        assert!(
            at_8.starts_with(
                "SQLite pool_size 10 raised to 18 for backup.max_concurrent_jobs = 8: a pool of \
                 18 has 8 server slots, one per running backup job, so "
            ),
            "{at_8}"
        );
        assert!(
            at_8.ends_with(
                "so the slot bound refuses no job the max_concurrent_jobs permit admitted"
            ),
            "{at_8}"
        );
        let at_20 = pool_raise_message(10, pool_size_for_jobs(10, 20), 20);
        assert!(
            at_20.starts_with(
                "SQLite pool_size 10 raised to 34 for backup.max_concurrent_jobs = 20: a pool of \
                 34 has 16 server slots, one per running backup job, so "
            ),
            "{at_20}"
        );
        assert!(
            at_20.ends_with(
                "so the slots are capped at 16, so jobs 17 to 20 are refused by the slot bound"
            ),
            "{at_20}"
        );
        assert!(!at_20.contains("refuses no job"), "{at_20}");
    }

    /// A flood of CreateBackups from one account on the default pool of 10
    /// does not starve another account's reads: at most
    /// `backup_server_slot_count` backups run at once (observed as CREATING
    /// rows), every read of the other account succeeds and none waits for
    /// the pool's acquire timeout, and every backup either completes or is
    /// refused with `LimitExceeded`. Before the bound, 16 concurrent backups
    /// each held a reader connection and the other account's reads answered
    /// an internal error after the 30 s acquire timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_backup_flood_does_not_starve_another_accounts_reads() {
        use extenddb_storage::TableEngine;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Instant;

        const FLOOD: usize = 16;
        let (engine, path) = file_engine_with_pool_size(10).await;
        assert_eq!(engine.backup_server_slot_count, 4);
        let source = plain_table(&engine, "source").await;
        fill_table(&engine, &source, 3_000).await;
        const OTHER: &str = "111111111111";
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'other')")
            .bind(OTHER)
            .execute(&engine.pool)
            .await
            .expect("other account");
        let other_input: extenddb_core::types::CreateTableInput = serde_json::from_value(json!({
            "TableName": "theirs",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");
        engine
            .create_table_impl(OTHER, other_input, false)
            .await
            .expect("other table");

        // The other account reads continuously; each read's latency and
        // outcome is recorded.
        let stop = Arc::new(AtomicBool::new(false));
        let reads: Arc<Mutex<Vec<Result<Duration, String>>>> = Arc::default();
        let reader = {
            let engine = engine.clone();
            let stop = Arc::clone(&stop);
            let reads = Arc::clone(&reads);
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    let started = Instant::now();
                    let result = engine
                        .describe_table(
                            OTHER,
                            extenddb_core::types::DescribeTableInput {
                                table_name: "theirs".to_owned(),
                            },
                        )
                        .await
                        .map(|_| started.elapsed())
                        .map_err(|e| e.to_string());
                    reads.lock().expect("reads").push(result);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
        };
        // Sample how many backups are CREATING at once.
        let peak = Arc::new(Mutex::new(0_i64));
        let sampler = {
            let engine = engine.clone();
            let stop = Arc::clone(&stop);
            let peak = Arc::clone(&peak);
            tokio::spawn(async move {
                while !stop.load(Ordering::Relaxed) {
                    let creating: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM backups WHERE backup_status = 'CREATING'",
                    )
                    .fetch_one(&engine.pool)
                    .await
                    .unwrap_or(0);
                    {
                        let mut peak = peak.lock().expect("peak");
                        *peak = (*peak).max(creating);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
        };

        let started = Instant::now();
        let outcomes = futures::future::join_all((0..FLOOD).map(|i| {
            let engine = engine.clone();
            async move {
                engine
                    .create(
                        ACCOUNT,
                        "source",
                        &format!("flood{i}"),
                        JobPermit::detached(),
                    )
                    .await
            }
        }))
        .await;
        let flood_took = started.elapsed();
        stop.store(true, Ordering::Relaxed);
        reader.await.expect("reader");
        sampler.await.expect("sampler");

        let mut completed = 0;
        for (i, outcome) in outcomes.iter().enumerate() {
            match outcome {
                Ok(_) => completed += 1,
                Err(StorageError::LimitExceeded(m)) => {
                    assert!(m.contains("on this server (at most 4"), "{m}");
                }
                Err(other) => panic!("backup {i}: {other}"),
            }
        }
        assert!(completed > 0, "some backups complete: {outcomes:?}");
        let peak = *peak.lock().expect("peak");
        assert!(
            (1..=4).contains(&peak),
            "at most backup_server_slot_count backups run at once, observed {peak}"
        );
        let reads = reads.lock().expect("reads").clone();
        assert!(reads.len() > 1, "the reader moved: {} reads", reads.len());
        let errors: Vec<&String> = reads.iter().filter_map(|r| r.as_ref().err()).collect();
        assert!(
            errors.is_empty(),
            "the other account's reads failed: {errors:?}"
        );
        let slowest = reads
            .iter()
            .filter_map(|r| r.as_ref().ok())
            .max()
            .copied()
            .expect("a read");
        assert!(
            slowest < Duration::from_secs(5),
            "the other account's slowest read took {slowest:?} during a flood of {FLOOD} backups \
             ({completed} completed in {flood_took:?})"
        );
        close_file_engine(engine, &path).await;
    }

    /// While a target restored from a backup is CREATING, a second
    /// restore of that backup is `BackupInUse`, and a restore into that
    /// target's name is `TableBeingRestored` naming the target and its source
    /// backup; once the target is ACTIVE a restore of the backup is accepted
    /// and a restore into the name is `TableAlreadyExists`.
    #[tokio::test]
    async fn a_restore_is_refused_while_a_target_of_its_backup_is_creating() {
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let b1 = engine
            .create(ACCOUNT, "src", "b1", JobPermit::detached())
            .await
            .expect("backup 1");
        let b2 = engine
            .create(ACCOUNT, "src", "b2", JobPermit::detached())
            .await
            .expect("backup 2");
        let desc = restore(&engine, "dst", &b1.backup_arn)
            .await
            .expect("first restore");
        // Put the target back into the CREATING window its copy has.
        sqlx::query(
            "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
             WHERE table_id = ?",
        )
        .bind(&desc.table_id)
        .execute(&engine.pool)
        .await
        .expect("in progress");

        let second = start_restore(&engine, "dst2", &b1.backup_arn).await;
        assert!(
            matches!(&second, Err(StorageError::BackupInUse(m))
                if *m == format!("Backup is being used to restore another table: {}", b1.backup_arn)),
            "a second restore of a backup with a CREATING target answers the service's text: \
             {second:?}"
        );
        let none: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tables WHERE account_id = ? AND table_name = 'dst2'",
        )
        .bind(ACCOUNT)
        .fetch_one(&engine.pool)
        .await
        .expect("count");
        assert_eq!(none, 0, "the refused restore created nothing");
        let into_target = start_restore(&engine, "dst", &b2.backup_arn).await;
        match into_target {
            Err(StorageError::TableBeingRestored {
                table_name,
                backup_arn,
            }) => {
                assert_eq!(table_name, "dst");
                assert_eq!(backup_arn, b1.backup_arn);
            }
            other => panic!("a restore into a CREATING restore target: {other:?}"),
        }
        // The same backup into the same name: the name is what is refused,
        // not the backup (the service answers TableInUseException).
        let same = start_restore(&engine, "dst", &b1.backup_arn).await;
        match same {
            Err(StorageError::TableBeingRestored {
                table_name,
                backup_arn,
            }) => {
                assert_eq!(table_name, "dst");
                assert_eq!(backup_arn, b1.backup_arn);
            }
            other => panic!("the same backup into its CREATING target: {other:?}"),
        }
        // The name is checked before the backup: a backup that does not
        // exist, restored into that name, is refused as the name too.
        let mut missing = restore_request(&engine, "dst", &b2.backup_arn)
            .await
            .expect("request");
        missing.backup_arn = flip_last_hex(&b2.backup_arn);
        match engine
            .restore(ACCOUNT, missing, JobPermit::detached())
            .await
        {
            Err(StorageError::TableBeingRestored {
                table_name,
                backup_arn,
            }) => {
                assert_eq!(table_name, "dst");
                assert_eq!(backup_arn, b1.backup_arn);
            }
            other => panic!("a missing backup into a CREATING restore target: {other:?}"),
        }

        sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_id = ?")
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("finished");
        // The in-use rule reads the target's status, not the registration:
        // an ACTIVE former target with nothing else CREATING holds the backup
        // no longer, for the rule's own answer and for a second restore.
        let b1_key = extenddb_storage::backup_catalog::BackupKey::from_arn(
            &extenddb_core::backup_format::BackupArn::parse(&b1.backup_arn).expect("arn"),
        );
        assert_eq!(
            extenddb_storage::BackupCatalog::backup_in_use(&engine, &b1_key)
                .await
                .expect("in use"),
            None,
            "an ACTIVE former target does not hold its backup in use"
        );
        restore(&engine, "dst2", &b1.backup_arn)
            .await
            .expect("a restore once the first target is ACTIVE");
        let taken = start_restore(&engine, "dst", &b2.backup_arn).await;
        assert!(
            matches!(&taken, Err(StorageError::TableAlreadyExists(n)) if n == "dst"),
            "{taken:?}"
        );
    }

    /// The bound's arithmetic and its refusal, without a database: a full
    /// bound refuses with the one job-refusal text and does not wait.
    #[tokio::test]
    async fn backup_slots_follow_the_pool_and_refuse_without_waiting() {
        assert_eq!(backup_server_slot_count(2), 1);
        assert_eq!(backup_server_slot_count(3), 1);
        assert_eq!(backup_server_slot_count(4), 1);
        assert_eq!(backup_server_slot_count(10), 4);
        assert_eq!(backup_server_slot_count(20), 9);
        assert_eq!(backup_server_slot_count(34), 16);
        assert_eq!(backup_server_slot_count(1_000), 16);
        let slots = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
        let held = acquire_backup_permit(&slots, 1).expect("first");
        match acquire_backup_permit(&slots, 1) {
            Err(StorageError::LimitExceeded(m)) => {
                assert_eq!(
                    m,
                    limit_exceeded_message(JobBound::Counted {
                        name: BACKUP_SERVER_SLOTS_NAME,
                        limit: 1,
                    })
                );
                assert!(
                    m.contains(
                        "(at most 1 at once, the [storage.sqlite] pool_size snapshot-slot bound)"
                    ),
                    "{m}"
                );
            }
            other => panic!("a full bound refuses: {:?}", other.err()),
        }
        drop(held);
        let _freed = acquire_backup_permit(&slots, 1).expect("freed");
    }

    /// With every server slot held, CreateBackup is refused at once, with the
    /// `LimitExceededException` text the engine's `max_concurrent_jobs` permit
    /// answers, rather than waiting for a slot to free up; the refusal writes
    /// no row, and a freed slot admits the next create.
    #[tokio::test]
    async fn a_create_with_no_free_slot_is_refused_at_once_with_the_one_text() {
        use std::time::Instant;
        let engine = engine().await;
        indexed_table(&engine, "src").await;
        let held: Vec<tokio::sync::OwnedSemaphorePermit> = (0..engine.backup_server_slot_count)
            .map(|_| {
                std::sync::Arc::clone(&engine.backup_server_slots)
                    .try_acquire_owned()
                    .expect("a free slot")
            })
            .collect();
        assert_eq!(engine.backup_server_slots.available_permits(), 0);

        let started = Instant::now();
        let refused = tokio::time::timeout(
            Duration::from_secs(5),
            engine.create(ACCOUNT, "src", "bkp", JobPermit::detached()),
        )
        .await
        .expect("a create with no free slot is refused at once, not after a wait");
        match refused {
            Err(StorageError::LimitExceeded(m)) => {
                assert_eq!(
                    m,
                    limit_exceeded_message(JobBound::Counted {
                        name: BACKUP_SERVER_SLOTS_NAME,
                        limit: engine.backup_server_slot_count,
                    })
                );
            }
            other => panic!("a full bound refuses: {:?}", other.err()),
        }
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "refused in {:?}",
            started.elapsed()
        );
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM backups")
            .fetch_one(&engine.pool)
            .await
            .expect("rows");
        assert_eq!(rows, 0, "a refused create writes nothing");

        drop(held);
        engine
            .create(ACCOUNT, "src", "bkp", JobPermit::detached())
            .await
            .expect("admitted once a slot is free");
    }

    /// The catalog index: `backup_index` rows, their claim, the restore job
    /// record and the migration's backfill.
    mod catalog_index {
        use extenddb_core::backup_format::BackupArn;
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::{
            BackupRow, BackupStatus, DeleteStart, Heartbeat, JobStatus, RestoreTargetKey,
            StaleClock, StatusFields, StoreIdentity, StoreKind, TimeBounds, UNOWNED_GENERATION,
            WriteOutcome,
        };
        use futures::TryStreamExt;

        use super::*;

        const REGION: &str = "us-east-1";
        const OTHER_ACCOUNT: &str = "111111111111";

        fn store() -> StoreIdentity {
            StoreIdentity {
                store_kind: StoreKind::Filesystem,
                store_root: "/var/lib/extenddb/backups".to_owned(),
                store_id: "store-1".to_owned(),
            }
        }

        /// A row for a backup of `table` in `account` minted now, with the
        /// manifest fixture's source table.
        fn row(account: &str, table: &str, name: &str) -> BackupRow {
            let backup_id = extenddb_storage::util::new_backup_id();
            let backup_arn = extenddb_storage::util::backup_arn(REGION, account, table, &backup_id);
            let manifest: serde_json::Value = serde_json::from_str(include_str!(
                "../../core/testdata/extenddb-manifest/v1.json"
            ))
            .expect("fixture");
            BackupRow {
                backup_id: backup_id.clone(),
                account_id: account.to_owned(),
                table_name: table.to_owned(),
                backup_arn: backup_arn.clone(),
                backup_name: name.to_owned(),
                status: BackupStatus::Creating,
                store: store(),
                size_bytes: 0,
                item_count: 0,
                created_at: extenddb_storage::util::backup_creation_date_time(&backup_id).unwrap(),
                completed_at: None,
                failure_reason: None,
                source_table_details_json: manifest["source_table"].clone(),
                owner_generation: 0,
                heartbeat_at: 0.0,
            }
        }

        fn arn_of(row: &BackupRow) -> BackupArn {
            BackupArn::parse(&row.backup_arn).unwrap()
        }

        /// The claim: a second claim of the same backup is refused while the
        /// first is held, the heartbeat confirms the claim and refreshes the
        /// row, a status write is conditioned on the generation and the
        /// `from` status, and the row is read back by account, backup id,
        /// table and ARN.
        #[tokio::test]
        async fn claim_backup_excludes_a_second_owner_and_fences_its_writes() {
            let engine = engine().await;
            assert!(
                uuid::Uuid::parse_str(&engine.catalog_id().await.expect("id")).is_ok(),
                "the catalog has an id from the migration"
            );
            assert!(
                !engine
                    .check_maintenance_claim(std::time::Duration::from_secs(300))
                    .await
                    .expect("check")
            );
            let row = row(ACCOUNT, "Music", "nightly");
            let claim = engine.claim_backup(&row).await.expect("claim");
            assert_ne!(claim.generation(), UNOWNED_GENERATION);
            let second = engine.claim_backup(&row).await.err();
            assert!(
                matches!(second, Some(StorageError::AlreadyExists(_))),
                "{second:?}"
            );
            let stored = engine
                .read_backup_row(&arn_of(&row))
                .await
                .expect("read")
                .expect("the row exists");
            assert_eq!(stored.status, BackupStatus::Creating);
            assert_eq!(stored.owner_generation, claim.generation());
            assert_eq!(stored.store, store());
            assert!(
                (stored.created_at - row.created_at).abs() < 1e-6,
                "{} is the id's instant {}",
                stored.created_at,
                row.created_at
            );
            assert_eq!(
                stored.source_table_details_json,
                row.source_table_details_json
            );
            let before = stored.heartbeat_at;
            assert!(before > 0.0);
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_eq!(
                claim.heartbeat().await.expect("heartbeat"),
                Heartbeat::Confirmed
            );
            let after = engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .unwrap()
                .heartbeat_at;
            assert!(after > before, "{after} > {before}");

            // The same id under another account, table or region finds nothing.
            let other_account =
                BackupArn::new("aws", REGION, OTHER_ACCOUNT, "Music", &row.backup_id).unwrap();
            assert!(
                engine
                    .read_backup_row(&other_account)
                    .await
                    .unwrap()
                    .is_none()
            );
            let other_table =
                BackupArn::new("aws", REGION, ACCOUNT, "Other", &row.backup_id).unwrap();
            assert!(
                engine
                    .read_backup_row(&other_table)
                    .await
                    .unwrap()
                    .is_none()
            );
            let other_region =
                BackupArn::new("aws", "eu-west-1", ACCOUNT, "Music", &row.backup_id).unwrap();
            assert!(
                engine
                    .read_backup_row(&other_region)
                    .await
                    .unwrap()
                    .is_none()
            );

            // A write from the wrong state matches nothing; the right one
            // matches once, and the row then carries what it set.
            let fields = StatusFields {
                size_bytes: Some(1234),
                item_count: Some(5),
                failure_reason: None,
                source_table_details_json: None,
                completed: true,
            };
            assert_eq!(
                claim
                    .set_status(JobStatus::Running, JobStatus::Available, &fields)
                    .await
                    .unwrap(),
                WriteOutcome::NotMatched
            );
            assert_eq!(
                claim
                    .set_status(JobStatus::Creating, JobStatus::Available, &fields)
                    .await
                    .unwrap(),
                WriteOutcome::Matched
            );
            assert_eq!(
                claim
                    .set_status(JobStatus::Creating, JobStatus::Available, &fields)
                    .await
                    .unwrap(),
                WriteOutcome::NotMatched
            );
            let read = claim.read().await.expect("read");
            assert_eq!(read.status, JobStatus::Available);
            assert_eq!(read.owner_generation, claim.generation());
            assert!(read.heartbeat_at >= after);
            let stored = engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.status, BackupStatus::Available);
            assert_eq!(stored.size_bytes, 1234);
            assert_eq!(stored.item_count, 5);
            assert!(stored.completed_at.is_some());

            // A row another generation took over confirms nothing for this
            // claim.
            sqlx::query(
                "UPDATE backup_index SET owner_generation = owner_generation + 1 \
                 WHERE backup_id = ?",
            )
            .bind(&row.backup_id)
            .execute(&engine.pool)
            .await
            .expect("take over");
            assert_eq!(claim.heartbeat().await.expect("heartbeat"), Heartbeat::Lost);
            assert_eq!(
                claim
                    .set_status(
                        JobStatus::Available,
                        JobStatus::Failed,
                        &StatusFields::default()
                    )
                    .await
                    .unwrap(),
                WriteOutcome::NotMatched
            );
            drop(claim);
            // The slot went with the claim: the row can be claimed by a
            // successor only through its insert, which the existing row
            // refuses.
            let third = engine.claim_backup(&row).await.err();
            assert!(
                matches!(third, Some(StorageError::AlreadyExists(_))),
                "{third:?}"
            );
        }

        /// DeleteBackup's first step and the tombstone writes: only an
        /// AVAILABLE row moves to DELETING; a CREATING row answers its status;
        /// a backup a CREATING restore target reads answers the target's
        /// name; DELETING moves to DELETED once; a DELETED row is removed
        /// once; a missing row is "Backup not found".
        #[tokio::test]
        async fn start_backup_delete_checks_the_status_and_the_in_use_rule_under_the_lock() {
            let engine = engine().await;
            let row = row(ACCOUNT, "Music", "nightly");
            let key = row.key();
            assert!(matches!(
                engine.start_backup_delete(&key).await,
                Err(StorageError::Validation(m)) if m.contains("Backup not found")
            ));
            let claim = engine.claim_backup(&row).await.expect("claim");
            assert_eq!(
                engine.start_backup_delete(&key).await.unwrap(),
                DeleteStart::Status(BackupStatus::Creating)
            );
            assert_eq!(
                claim
                    .set_status(
                        JobStatus::Creating,
                        JobStatus::Available,
                        &StatusFields::default()
                    )
                    .await
                    .unwrap(),
                WriteOutcome::Matched
            );
            assert_eq!(engine.backup_in_use(&key).await.unwrap(), None);

            // A CREATING restore target registered from the backup: in use,
            // naming the target; an ACTIVE one is not.
            let target_id = indexed_table(&engine, "del_target").await;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
                 restore_date_time, status, kind, owner_generation, heartbeat_at) \
                 VALUES (?, ?, 'arn:aws:dynamodb:us-east-1:123456789012:table/Music', {NOW}, \
                 'RUNNING', 'manifest', 7, {NOW})",
                NOW = crate::backup_catalog::NOW
            )))
            .bind(&target_id)
            .bind(&row.backup_arn)
            .execute(&engine.pool)
            .await
            .expect("register a target");
            sqlx::query(
                "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
                 WHERE table_id = ?",
            )
            .bind(&target_id)
            .execute(&engine.pool)
            .await
            .expect("make it CREATING");
            assert_eq!(
                engine.backup_in_use(&key).await.unwrap().as_deref(),
                Some("del_target")
            );
            assert_eq!(
                engine.start_backup_delete(&key).await.unwrap(),
                DeleteStart::InUse("del_target".to_owned())
            );
            assert_eq!(
                engine.forget_available_backup_row(&key).await.unwrap(),
                extenddb_storage::backup_catalog::ForgetRow::InUse("del_target".to_owned()),
                "the outright removal keeps the in-use rule"
            );
            assert_eq!(
                engine
                    .read_backup_row(&arn_of(&row))
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                BackupStatus::Available,
                "a refused delete leaves the row AVAILABLE"
            );
            sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_id = ?")
                .bind(&target_id)
                .execute(&engine.pool)
                .await
                .expect("make it ACTIVE");
            assert_eq!(engine.backup_in_use(&key).await.unwrap(), None);

            assert_eq!(
                engine.start_backup_delete(&key).await.unwrap(),
                DeleteStart::Deleting
            );
            assert_eq!(
                engine.start_backup_delete(&key).await.unwrap(),
                DeleteStart::Status(BackupStatus::Deleting),
                "a retry finds the row DELETING"
            );
            assert_eq!(
                engine.forget_available_backup_row(&key).await.unwrap(),
                extenddb_storage::backup_catalog::ForgetRow::Status(BackupStatus::Deleting),
                "only an AVAILABLE row is removed outright"
            );
            // An AVAILABLE row goes outright, read and listed nowhere, with no
            // tombstone; a second removal finds no row.
            let mut adopted = self::row(ACCOUNT, "Music", "adopted");
            adopted.status = BackupStatus::Available;
            assert!(engine.insert_backup_row(&adopted).await.expect("insert"));
            assert_eq!(
                engine
                    .forget_available_backup_row(&adopted.key())
                    .await
                    .unwrap(),
                extenddb_storage::backup_catalog::ForgetRow::Removed
            );
            assert!(
                engine
                    .read_backup_row(&arn_of(&adopted))
                    .await
                    .unwrap()
                    .is_none()
            );
            for status in [None, Some(BackupStatus::Available)] {
                let listed: Vec<BackupRow> = engine
                    .list_backup_rows(status, &adopted.store)
                    .try_collect()
                    .await
                    .unwrap();
                assert!(
                    !listed.iter().any(|r| r.backup_arn == adopted.backup_arn),
                    "{status:?}"
                );
            }
            let by_account: Vec<BackupRow> = engine
                .list_account_backup_rows(&adopted.account_id, None, &TimeBounds::default())
                .try_collect()
                .await
                .unwrap();
            assert!(
                !by_account
                    .iter()
                    .any(|r| r.backup_arn == adopted.backup_arn)
            );
            assert!(matches!(
                engine.forget_available_backup_row(&adopted.key()).await,
                Err(StorageError::Validation(m)) if m.contains("Backup not found")
            ));
            assert!(
                !engine
                    .remove_backup_row(&key, row.store.store_kind, &row.store.store_root)
                    .await
                    .unwrap(),
                "DELETING is not a tombstone"
            );
            assert!(engine.set_backup_deleted(&key).await.unwrap());
            assert!(!engine.set_backup_deleted(&key).await.unwrap());
            let stored = engine
                .read_backup_row(&arn_of(&row))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.status, BackupStatus::Deleted);
            assert!(stored.completed_at.is_some());
            // A row another writer moved to another store after the caller read it
            // is left by a removal that names the store read.
            let moved_to = StoreIdentity {
                store_kind: row.store.store_kind,
                store_root: format!("{}-moved", row.store.store_root),
                store_id: "moved-1".to_owned(),
            };
            assert_eq!(
                engine
                    .rewrite_store(
                        row.store.store_kind,
                        &row.store.store_root,
                        std::slice::from_ref(&key),
                        &moved_to
                    )
                    .await
                    .unwrap(),
                1
            );
            assert!(
                !engine
                    .remove_backup_row(&key, row.store.store_kind, &row.store.store_root)
                    .await
                    .unwrap(),
                "a row moved to another store is left"
            );
            assert_eq!(
                engine
                    .read_backup_row(&arn_of(&row))
                    .await
                    .unwrap()
                    .map(|r| (r.status, r.store)),
                Some((BackupStatus::Deleted, moved_to.clone()))
            );
            // The same root under the other kind is another store: a removal that
            // names the kind it read leaves the row.
            let other_kind = StoreIdentity {
                store_kind: if moved_to.store_kind == StoreKind::S3 {
                    StoreKind::Filesystem
                } else {
                    StoreKind::S3
                },
                ..moved_to.clone()
            };
            assert_eq!(
                engine
                    .rewrite_store(
                        moved_to.store_kind,
                        &moved_to.store_root,
                        std::slice::from_ref(&key),
                        &other_kind
                    )
                    .await
                    .unwrap(),
                1
            );
            assert!(
                !engine
                    .remove_backup_row(&key, moved_to.store_kind, &moved_to.store_root)
                    .await
                    .unwrap(),
                "a row moved to the other kind is left"
            );
            let moved_to = other_kind;
            assert!(
                engine
                    .remove_backup_row(&key, moved_to.store_kind, &moved_to.store_root)
                    .await
                    .unwrap()
            );
            assert!(
                !engine
                    .remove_backup_row(&key, moved_to.store_kind, &moved_to.store_root)
                    .await
                    .unwrap()
            );
            assert!(
                engine
                    .read_backup_row(&arn_of(&row))
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(claim);
        }

        /// The listings: by account with an optional table and the time
        /// bounds (lower inclusive, upper exclusive) in (created_at, ARN)
        /// order, and by store and status.
        #[tokio::test]
        async fn the_listings_are_scoped_and_ordered() {
            let engine = engine().await;
            let mut rows = Vec::new();
            for (account, table, name) in [
                (ACCOUNT, "Music", "a"),
                (ACCOUNT, "Music", "b"),
                (ACCOUNT, "Other", "c"),
                (OTHER_ACCOUNT, "Music", "d"),
            ] {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let row = row(account, table, name);
                let claim = engine.claim_backup(&row).await.expect("claim");
                if name == "b" {
                    assert_eq!(
                        claim
                            .set_status(
                                JobStatus::Creating,
                                JobStatus::Failed,
                                &StatusFields::default()
                            )
                            .await
                            .unwrap(),
                        WriteOutcome::Matched
                    );
                }
                rows.push((row, claim));
            }
            let names = |listed: Vec<BackupRow>| -> Vec<String> {
                listed.into_iter().map(|r| r.backup_name).collect()
            };
            let all: Vec<BackupRow> = engine
                .list_account_backup_rows(ACCOUNT, None, &TimeBounds::default())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                names(all.clone()),
                ["a", "b", "c"],
                "every status, in creation order"
            );
            assert_eq!(all[1].status, BackupStatus::Failed);
            let music: Vec<BackupRow> = engine
                .list_account_backup_rows(ACCOUNT, Some("Music"), &TimeBounds::default())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(names(music), ["a", "b"]);
            let bounds = TimeBounds {
                lower: Some(rows[1].0.created_at),
                upper: Some(rows[2].0.created_at),
            };
            let bounded: Vec<BackupRow> = engine
                .list_account_backup_rows(ACCOUNT, None, &bounds)
                .try_collect()
                .await
                .unwrap();
            assert_eq!(names(bounded), ["b"], "lower inclusive, upper exclusive");
            let other: Vec<BackupRow> = engine
                .list_account_backup_rows(OTHER_ACCOUNT, None, &TimeBounds::default())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(names(other), ["d"]);

            let by_store: Vec<BackupRow> = engine
                .list_backup_rows(None, &store())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(names(by_store), ["a", "b", "c", "d"]);
            let failed: Vec<BackupRow> = engine
                .list_backup_rows(Some(BackupStatus::Failed), &store())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(names(failed), ["b"]);
            let elsewhere = StoreIdentity {
                store_id: "store-2".to_owned(),
                ..store()
            };
            let none: Vec<BackupRow> = engine
                .list_backup_rows(None, &elsewhere)
                .try_collect()
                .await
                .unwrap();
            assert!(none.is_empty(), "another store's rows are not listed");
            drop(rows);
        }

        /// A catalog at the shape before migration 6 holding a finished
        /// restore and a restore the stop interrupted (its target CREATING)
        /// migrates with the registrations backfilled: the finished one DONE,
        /// the interrupted one RUNNING with `heartbeat_at` at the epoch and
        /// the unowned generation, so the reconciler's first pass fails it
        /// and removes its target.
        #[tokio::test]
        async fn migration_6_backfills_the_registrations_and_the_reconciler_removes_the_interrupted_one()
         {
            let engine = engine().await;
            indexed_table(&engine, "bf_src").await;
            let backup = engine
                .create(ACCOUNT, "bf_src", "b", JobPermit::detached())
                .await
                .expect("backup");
            let finished = restore(&engine, "bf_done", &backup.backup_arn)
                .await
                .expect("restore");
            let interrupted = restore(&engine, "bf_cut", &backup.backup_arn)
                .await
                .expect("restore");
            let catalog_id = engine.catalog_id().await.expect("id");

            // Back to the shape before migration 6: the job record's columns
            // and index gone, the registrations as the old release wrote
            // them, the interrupted target CREATING, and migration 6's
            // ledger row deleted, so the next run applies migration 6 alone.
            let mut undo = String::from(
                "DROP INDEX IF EXISTS idx_table_restores_status; \
                 DELETE FROM extenddb_migrations WHERE id = 6;",
            );
            for column in [
                "status",
                "kind",
                "store_kind",
                "store_root",
                "store_id",
                "owner_generation",
                "heartbeat_at",
                "spool_host",
                "file_index",
                "items_applied",
                "failure_reason",
                "completed_at",
            ] {
                undo.push_str(&format!(
                    " ALTER TABLE table_restores DROP COLUMN {column};"
                ));
            }
            sqlx::raw_sql(sqlx::AssertSqlSafe(undo.as_str()))
                .execute(&engine.pool)
                .await
                .expect("drop the job record's columns");
            sqlx::query(
                "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
                 WHERE table_id = ?",
            )
            .bind(&interrupted.table_id)
            .execute(&engine.pool)
            .await
            .expect("interrupt the second restore");
            let on_pool =
                crate::migrations::SqliteMigrations::on_pool(engine.pool.clone(), ":memory:")
                    .expect("one connection");
            let runner = extenddb_storage::migrations::Runner::new(&on_pool, "test");
            let report = runner.migrate().await.expect("migrate again");
            assert_eq!(report.applied.iter().map(|a| a.id).collect::<Vec<_>>(), [6]);

            #[allow(clippy::type_complexity)]
            let records: Vec<(String, String, String, i64, String, Option<bool>)> = sqlx::query_as(
                "SELECT t.table_name, r.status, r.kind, r.owner_generation, r.heartbeat_at, \
                 r.completed_at = t.creation_date_time \
                 FROM table_restores r JOIN tables t ON t.table_id = r.table_id \
                 ORDER BY t.table_name",
            )
            .fetch_all(&engine.pool)
            .await
            .expect("read the records");
            assert_eq!(records.len(), 2, "{records:?}");
            let (name, status, kind, generation, heartbeat, completed) = &records[0];
            assert_eq!(name, "bf_cut");
            assert_eq!(status, "RUNNING");
            assert_eq!(kind, "legacy");
            assert_eq!(*generation, i64::try_from(UNOWNED_GENERATION).unwrap());
            assert_eq!(heartbeat, "1970-01-01T00:00:00.000Z", "the epoch, not NULL");
            assert_eq!(*completed, None);
            let (name, status, kind, _, _, completed) = &records[1];
            assert_eq!(name, "bf_done");
            assert_eq!(status, "DONE");
            assert_eq!(kind, "legacy");
            assert_eq!(
                *completed,
                Some(true),
                "completed when the table was created"
            );
            assert_eq!(
                engine.catalog_id().await.expect("id"),
                catalog_id,
                "a second run keeps the catalog id"
            );

            // The first reconciler pass: the interrupted restore is dead.
            let dead = engine
                .list_dead_restore_jobs(Duration::from_secs(300))
                .await
                .expect("list");
            assert_eq!(dead.len(), 1, "{dead:?}");
            assert_eq!(
                dead[0].target,
                RestoreTargetKey {
                    account_id: ACCOUNT.to_owned(),
                    table_name: "bf_cut".to_owned(),
                    table_id: interrupted.table_id.clone(),
                }
            );
            assert_eq!(dead[0].owner_generation, UNOWNED_GENERATION);
            assert_eq!(dead[0].heartbeat_at, 0.0);
            assert!(
                engine
                    .fail_restore_job(
                        &dead[0].target,
                        dead[0].owner_generation,
                        dead[0].heartbeat_at,
                        "owner dead"
                    )
                    .await
                    .unwrap()
            );
            assert!(engine.remove_restore_target(&dead[0].target).await.unwrap());
            assert_eq!(status_of(&engine, &interrupted.table_id).await, None);
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
            )
            .bind(crate::data::data_table_name(&interrupted.table_id))
            .fetch_one(&engine.pool)
            .await
            .expect("exists");
            assert!(!exists, "the interrupted target's data table is dropped");
            assert_eq!(
                status_of(&engine, &finished.table_id).await.as_deref(),
                Some("ACTIVE")
            );
        }

        /// The legacy restore registers through the job record: RUNNING under
        /// the claim's generation while the copy runs, DONE with the ACTIVE
        /// flip, and never dead while it runs.
        #[tokio::test]
        async fn a_legacy_restore_registers_a_running_job_record_and_finishes_it_done() {
            let (engine, path) = file_engine().await;
            bulk_indexed_table(&engine, "jr_src", BULK_ITEMS).await;
            let backup = engine
                .create(ACCOUNT, "jr_src", "b", JobPermit::detached())
                .await
                .expect("backup");
            let desc = start_restore(&engine, "jr_dst", &backup.backup_arn)
                .await
                .expect("registers");
            // At return the copy has not finished (several batches remain),
            // so the record is read while the restore runs.
            assert_eq!(
                status_of(&engine, &desc.table_id).await.as_deref(),
                Some("CREATING"),
                "the restore must return before its copy completes"
            );
            let record: (String, String, i64, f64) = sqlx::query_as(
                "SELECT status, kind, owner_generation, \
                 (julianday('now') - julianday(heartbeat_at)) * 86400.0 \
                 FROM table_restores WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .fetch_one(&engine.pool)
            .await
            .expect("record");
            assert_eq!(record.0, "RUNNING");
            assert_eq!(record.1, "legacy");
            assert_ne!(record.2, i64::try_from(UNOWNED_GENERATION).unwrap());
            assert!(record.3 < 60.0, "a fresh heartbeat: {} s old", record.3);
            assert!(
                engine
                    .list_dead_restore_jobs(Duration::from_secs(300))
                    .await
                    .unwrap()
                    .is_empty(),
                "a running restore is not dead"
            );
            assert!(
                wait_for_copy(&engine, &desc.table_id).await,
                "target removed"
            );
            let record: (String, Option<String>, Option<i64>) = sqlx::query_as(
                "SELECT status, completed_at, items_applied FROM table_restores \
                 WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .fetch_one(&engine.pool)
            .await
            .expect("record");
            assert_eq!(record.0, "DONE");
            assert!(record.1.is_some());
            assert_eq!(record.2, Some(BULK_ITEMS));
            close_file_engine(engine, &path).await;
        }

        /// A copy that fails marks its record FAILED with the reason before
        /// the target is removed; the removal cascades the record.
        #[tokio::test]
        async fn a_failed_legacy_restore_marks_its_record_failed_before_removing_the_target() {
            let engine = engine().await;
            indexed_table(&engine, "src").await;
            let backup = engine
                .create(ACCOUNT, "src", "bkp", JobPermit::detached())
                .await
                .expect("backup");
            // Corrupt one backup row so the copy fails part-way.
            sqlx::query(
                "UPDATE backup_items SET item_data = '{\"pk\": {\"S\": \"x\"}}' \
                 WHERE id = (SELECT MAX(id) FROM backup_items WHERE backup_arn = ?)",
            )
            .bind(&backup.backup_arn)
            .execute(&engine.pool)
            .await
            .expect("corrupt");
            let (logs_guard, logs) = crate::schema::log_capture::capture();
            let desc = start_restore(&engine, "dst", &backup.backup_arn)
                .await
                .expect("registration");
            assert!(
                !wait_for_copy(&engine, &desc.table_id).await,
                "an item without its sort key cannot restore"
            );
            drop(logs_guard);
            let registrations: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM table_restores WHERE table_id = ?")
                    .bind(&desc.table_id)
                    .fetch_one(&engine.pool)
                    .await
                    .expect("registrations");
            assert_eq!(registrations, 0, "the record went with the target");
            let logs = logs.lock().expect("logs").clone();
            assert!(
                logs.iter()
                    .any(|l| l.contains("removing the partial table")),
                "the FAILED write matched and the removal followed: {logs:#?}"
            );
            assert!(
                !logs.iter().any(|l| l.contains("left to its owner")),
                "{logs:#?}"
            );
            engine
                .delete(ACCOUNT, &backup.backup_arn)
                .await
                .expect("the backup is free");
        }

        /// `read_store_ids`: the distinct ids of the rows for a root, of
        /// every status, scoped to the kind and the root.
        #[tokio::test]
        async fn read_store_ids_lists_the_distinct_ids_of_a_root() {
            let engine = engine().await;
            let root = store().store_root.clone();
            assert!(
                engine
                    .read_store_ids(StoreKind::Filesystem, &root)
                    .await
                    .expect("ids")
                    .is_empty()
            );
            let first = row(ACCOUNT, "Music", "a");
            let _c1 = engine.claim_backup(&first).await.expect("claim");
            let second = row(ACCOUNT, "Music", "b");
            let c2 = engine.claim_backup(&second).await.expect("claim");
            c2.set_status(
                JobStatus::Creating,
                JobStatus::Failed,
                &StatusFields::default(),
            )
            .await
            .expect("fail");
            assert_eq!(
                engine
                    .read_store_ids(StoreKind::Filesystem, &root)
                    .await
                    .expect("ids"),
                ["store-1"],
                "two rows of one store, of two statuses, are one id"
            );
            let mut other = row(ACCOUNT, "Songs", "c");
            other.store.store_id = "store-2".to_owned();
            let _c3 = engine.claim_backup(&other).await.expect("claim");
            assert_eq!(
                engine
                    .read_store_ids(StoreKind::Filesystem, &root)
                    .await
                    .expect("ids"),
                ["store-1", "store-2"]
            );
            assert!(
                engine
                    .read_store_ids(StoreKind::S3, &root)
                    .await
                    .expect("ids")
                    .is_empty(),
                "another kind at the same root is another store"
            );
            assert!(
                engine
                    .read_store_ids(StoreKind::Filesystem, "/elsewhere")
                    .await
                    .expect("ids")
                    .is_empty()
            );
        }

        /// A row of `row(ACCOUNT, table, name)` with `status`, under the
        /// store of `kind`, `root` and `id`.
        fn row_at(
            table: &str,
            name: &str,
            status: BackupStatus,
            (kind, root, id): (StoreKind, &str, &str),
        ) -> BackupRow {
            let mut row = row(ACCOUNT, table, name);
            row.status = status;
            row.store = StoreIdentity {
                store_kind: kind,
                store_root: root.to_owned(),
                store_id: id.to_owned(),
            };
            row.size_bytes = 10;
            row.item_count = 2;
            row
        }

        /// The ARNs of `rows` in the listings' (`created_at`, `backup_arn`)
        /// order.
        fn in_listing_order(rows: &[&BackupRow]) -> Vec<String> {
            let mut rows = rows.to_vec();
            rows.sort_by(|a, b| {
                a.created_at
                    .total_cmp(&b.created_at)
                    .then_with(|| a.backup_arn.cmp(&b.backup_arn))
            });
            rows.into_iter().map(|r| r.backup_arn.clone()).collect()
        }

        /// `list_backup_rows_by_root`: every row of the kind and root,
        /// whatever its id, of every status or of one, whole and in the
        /// listings' order; nothing of a root that differs by one byte (a
        /// trailing `/`, one character fewer), of an S3 root that differs by
        /// its `?endpoint=` suffix, or of the other kind at the same label.
        #[tokio::test]
        async fn list_backup_rows_by_root_returns_every_id_and_status_of_the_root_and_nothing_else()
        {
            let engine = engine().await;
            let root = "/srv/backups-old";
            let at = |id| (StoreKind::Filesystem, root, id);
            let mut of_root = Vec::new();
            for (i, status) in [
                BackupStatus::Available,
                BackupStatus::Deleting,
                BackupStatus::Deleted,
                BackupStatus::Failed,
            ]
            .into_iter()
            .enumerate()
            {
                let id = if i % 2 == 0 { "store-1" } else { "store-2" };
                of_root.push(row_at("Music", &format!("r{i}"), status, at(id)));
            }
            // Inserted newest first: the order asserted is the listing's.
            for row in of_root.iter().rev() {
                assert!(engine.insert_backup_row(row).await.expect("insert"));
            }
            let creating = row_at("Music", "job", BackupStatus::Creating, at("store-1"));
            let _claim = engine.claim_backup(&creating).await.expect("claim");
            let slash = format!("{root}/");
            let s3 = "s3://bucket/prefix";
            let s3_endpoint = "s3://bucket/prefix?endpoint=http://127.0.0.1:9200";
            let others = [
                row_at(
                    "Music",
                    "slash",
                    BackupStatus::Available,
                    (StoreKind::Filesystem, &slash, "store-1"),
                ),
                row_at(
                    "Music",
                    "shorter",
                    BackupStatus::Available,
                    (StoreKind::Filesystem, "/srv/backups-ol", "store-1"),
                ),
                row_at(
                    "Music",
                    "kind",
                    BackupStatus::Available,
                    (StoreKind::S3, root, "store-1"),
                ),
                row_at(
                    "Music",
                    "s3",
                    BackupStatus::Available,
                    (StoreKind::S3, s3, "store-3"),
                ),
                row_at(
                    "Music",
                    "endpoint",
                    BackupStatus::Available,
                    (StoreKind::S3, s3_endpoint, "store-3"),
                ),
            ];
            for row in &others {
                assert!(engine.insert_backup_row(row).await.expect("insert"));
            }
            let listed = |kind: StoreKind, root: String, status: Option<BackupStatus>| {
                let engine = &engine;
                async move {
                    let rows: Vec<BackupRow> = engine
                        .list_backup_rows_by_root(kind, &root, status)
                        .try_collect()
                        .await
                        .expect("listing");
                    rows
                }
            };
            let arns = |rows: Vec<BackupRow>| -> Vec<String> {
                rows.into_iter().map(|r| r.backup_arn).collect()
            };
            let mut all: Vec<&BackupRow> = of_root.iter().collect();
            all.push(&creating);
            let whole = listed(StoreKind::Filesystem, root.to_owned(), None).await;
            assert_eq!(arns(whole.clone()), in_listing_order(&all));
            for row in &whole {
                assert_eq!(
                    Some(row),
                    engine
                        .read_backup_row(&arn_of(row))
                        .await
                        .expect("read")
                        .as_ref(),
                    "the listing returns rows whole"
                );
            }
            for status in BackupStatus::ALL {
                let of_status: Vec<&BackupRow> =
                    all.iter().copied().filter(|r| r.status == status).collect();
                assert_eq!(
                    arns(listed(StoreKind::Filesystem, root.to_owned(), Some(status)).await),
                    in_listing_order(&of_status),
                    "{status}"
                );
            }
            for (kind, label, row) in [
                (StoreKind::Filesystem, slash.as_str(), &others[0]),
                (StoreKind::Filesystem, "/srv/backups-ol", &others[1]),
                (StoreKind::S3, root, &others[2]),
                (StoreKind::S3, s3, &others[3]),
                (StoreKind::S3, s3_endpoint, &others[4]),
            ] {
                assert_eq!(
                    arns(listed(kind, label.to_owned(), None).await),
                    std::slice::from_ref(&row.backup_arn),
                    "{kind} {label}"
                );
            }
            assert!(
                listed(StoreKind::Filesystem, "/srv/backups".to_owned(), None)
                    .await
                    .is_empty()
            );
        }

        /// `rewrite_store`: of the keys given, the rows still of the old kind
        /// and root and not CREATING get the new store, with every other
        /// column left, and are counted; a CREATING row, a row of another
        /// root, a row of the other kind at the same label and a key with no
        /// row are left and not counted; a second call counts 0; a row
        /// another writer moved to a third root before the call is left
        /// there.
        #[tokio::test]
        async fn rewrite_store_moves_only_the_old_roots_rows_that_are_not_creating() {
            let engine = engine().await;
            let old = (StoreKind::Filesystem, "/srv/backups-old", "old-1");
            let to = StoreIdentity {
                store_kind: StoreKind::Filesystem,
                store_root: "/srv/backups-new".to_owned(),
                store_id: "new-1".to_owned(),
            };
            let mut movable = Vec::new();
            for (i, status) in [
                BackupStatus::Available,
                BackupStatus::Deleting,
                BackupStatus::Deleted,
                BackupStatus::Failed,
            ]
            .into_iter()
            .enumerate()
            {
                movable.push(row_at("Music", &format!("m{i}"), status, old));
            }
            let moved_away = row_at("Music", "away", BackupStatus::Available, old);
            let other_root = row_at(
                "Music",
                "other-root",
                BackupStatus::Available,
                (StoreKind::Filesystem, "/srv/backups-other", "old-1"),
            );
            let other_kind = row_at(
                "Music",
                "other-kind",
                BackupStatus::Available,
                (StoreKind::S3, "/srv/backups-old", "old-1"),
            );
            for row in movable
                .iter()
                .chain([&moved_away, &other_root, &other_kind])
            {
                assert!(engine.insert_backup_row(row).await.expect("insert"));
            }
            let creating = row_at("Music", "job", BackupStatus::Creating, old);
            let claim = engine.claim_backup(&creating).await.expect("claim");
            let stored = |row: &BackupRow| {
                let engine = &engine;
                let arn = arn_of(row);
                async move {
                    engine
                        .read_backup_row(&arn)
                        .await
                        .expect("read")
                        .expect("the row exists")
                }
            };
            let mut before = Vec::new();
            for row in &movable {
                before.push(stored(row).await);
            }
            // Another writer moves one row to a third root first.
            let third = StoreIdentity {
                store_kind: StoreKind::Filesystem,
                store_root: "/srv/backups-third".to_owned(),
                store_id: "third-1".to_owned(),
            };
            assert_eq!(
                engine
                    .rewrite_store(old.0, old.1, &[moved_away.key()], &third)
                    .await
                    .expect("rewrite"),
                1
            );
            let mut ghost = row_at("Music", "ghost", BackupStatus::Available, old).key();
            ghost.backup_id = extenddb_storage::util::new_backup_id();
            let keys: Vec<extenddb_storage::backup_catalog::BackupKey> = movable
                .iter()
                .chain([&creating, &moved_away, &other_root, &other_kind])
                .map(BackupRow::key)
                .chain([ghost])
                .collect();
            assert_eq!(
                engine
                    .rewrite_store(old.0, old.1, &keys, &to)
                    .await
                    .expect("rewrite"),
                4,
                "the four rows of the old root that are not CREATING"
            );
            for (row, before) in movable.iter().zip(&before) {
                assert_eq!(
                    stored(row).await,
                    BackupRow {
                        store: to.clone(),
                        ..before.clone()
                    },
                    "only the store changed"
                );
            }
            let creating_now = stored(&creating).await;
            assert_eq!(
                (creating_now.status, creating_now.store.store_root.as_str()),
                (BackupStatus::Creating, old.1)
            );
            assert_eq!(creating_now.owner_generation, claim.generation());
            assert_eq!(stored(&moved_away).await.store, third);
            assert_eq!(stored(&other_root).await.store, other_root.store);
            assert_eq!(stored(&other_kind).await.store, other_kind.store);
            assert_eq!(
                engine
                    .rewrite_store(old.0, old.1, &keys, &to)
                    .await
                    .expect("rewrite"),
                0,
                "a second call finds nothing left to move"
            );
            let listed: Vec<BackupRow> = engine
                .list_backup_rows(None, &to)
                .try_collect()
                .await
                .expect("listing");
            let movable_refs: Vec<&BackupRow> = movable.iter().collect();
            assert_eq!(
                listed.into_iter().map(|r| r.backup_arn).collect::<Vec<_>>(),
                in_listing_order(&movable_refs)
            );
            assert_eq!(
                engine.read_store_ids(old.0, old.1).await.expect("ids"),
                ["old-1"],
                "the CREATING row keeps the old root"
            );
            assert_eq!(
                engine
                    .rewrite_store(old.0, old.1, &[], &to)
                    .await
                    .expect("rewrite"),
                0
            );
        }

        /// `rewrite_store` moves every key or none: a statement that fails
        /// on a later key (a trigger here raises on the last one) rolls back
        /// the keys already rewritten in the same call; once the trigger is
        /// gone the same call moves them all.
        #[tokio::test]
        async fn a_rewrite_that_fails_on_a_later_key_moves_no_row() {
            let engine = engine().await;
            let old = (StoreKind::Filesystem, "/srv/backups-old", "old-1");
            let to = StoreIdentity {
                store_kind: StoreKind::Filesystem,
                store_root: "/srv/backups-new".to_owned(),
                store_id: "new-1".to_owned(),
            };
            let rows: Vec<BackupRow> = ["a", "b", "c"]
                .into_iter()
                .map(|name| row_at("Music", name, BackupStatus::Available, old))
                .collect();
            for row in &rows {
                assert!(engine.insert_backup_row(row).await.expect("insert"));
            }
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "CREATE TRIGGER refuse_the_last_key BEFORE UPDATE OF store_root ON backup_index \
                 WHEN OLD.backup_id = '{}' BEGIN SELECT RAISE(ABORT, 'refused'); END",
                rows[2].backup_id
            )))
            .execute(&engine.pool)
            .await
            .expect("create the trigger");
            let keys: Vec<_> = rows.iter().map(BackupRow::key).collect();
            let refused = engine
                .rewrite_store(old.0, old.1, &keys, &to)
                .await
                .expect_err("the last key's statement fails");
            assert!(refused.to_string().contains("refused"), "{refused}");
            let roots = || async {
                let mut roots = Vec::new();
                for row in &rows {
                    roots.push(
                        engine
                            .read_backup_row(&arn_of(row))
                            .await
                            .expect("read")
                            .expect("the row exists")
                            .store
                            .store_root,
                    );
                }
                roots
            };
            assert_eq!(roots().await, [old.1; 3], "no row moved");
            sqlx::query("DROP TRIGGER refuse_the_last_key")
                .execute(&engine.pool)
                .await
                .expect("drop the trigger");
            assert_eq!(
                engine
                    .rewrite_store(old.0, old.1, &keys, &to)
                    .await
                    .expect("rewrite"),
                3
            );
            assert_eq!(roots().await, [to.store_root.as_str(); 3]);
        }

        /// `summarize_store_roots`: one count per kind, root, id and status
        /// with a row, in the one order; two ids of one root, two statuses of
        /// one id, two roots and the two kinds are each counted apart.
        #[tokio::test]
        async fn summarize_store_roots_counts_the_rows_of_each_store_and_status() {
            use extenddb_storage::backup_catalog::StoreRootCount;
            let engine = engine().await;
            assert!(
                engine
                    .summarize_store_roots()
                    .await
                    .expect("summary")
                    .is_empty()
            );
            let a1 = (StoreKind::Filesystem, "/srv/a", "id-1");
            let a2 = (StoreKind::Filesystem, "/srv/a", "id-2");
            let b1 = (StoreKind::Filesystem, "/srv/b", "id-1");
            let s3 = (StoreKind::S3, "s3://bucket/a", "id-1");
            let rows = [
                row_at("Music", "1", BackupStatus::Available, a1),
                row_at("Music", "2", BackupStatus::Available, a1),
                row_at("Music", "3", BackupStatus::Failed, a1),
                row_at("Music", "4", BackupStatus::Available, a2),
                row_at("Music", "5", BackupStatus::Deleting, b1),
                row_at("Music", "7", BackupStatus::Available, b1),
                row_at("Music", "6", BackupStatus::Available, s3),
            ];
            for row in &rows {
                assert!(engine.insert_backup_row(row).await.expect("insert"));
            }
            let creating = row_at("Music", "job", BackupStatus::Creating, b1);
            let _claim = engine.claim_backup(&creating).await.expect("claim");
            let line = |(kind, root, id): (StoreKind, &str, &str), status, rows| StoreRootCount {
                store: StoreIdentity {
                    store_kind: kind,
                    store_root: root.to_owned(),
                    store_id: id.to_owned(),
                },
                status,
                rows,
            };
            assert_eq!(
                engine.summarize_store_roots().await.expect("summary"),
                [
                    line(a1, BackupStatus::Available, 2),
                    line(a1, BackupStatus::Failed, 1),
                    line(a2, BackupStatus::Available, 1),
                    line(b1, BackupStatus::Creating, 1),
                    line(b1, BackupStatus::Available, 1),
                    line(b1, BackupStatus::Deleting, 1),
                    line(s3, BackupStatus::Available, 1),
                ]
            );
        }

        /// `insert_backup_row`: the row lands as given, unowned, with
        /// `completed_at` and `heartbeat_at` on the database's clock; a
        /// second insert, an insert over a CREATING row a claim holds, and an
        /// insert of the id under another account (the unique `backup_id`)
        /// answer `false` and change nothing; a claim over the inserted row
        /// is refused; the row is read and listed like a created one.
        #[tokio::test]
        async fn insert_backup_row_inserts_an_unowned_row_only_when_absent() {
            let engine = engine().await;
            let mut adopted = row(ACCOUNT, "Music", "adopted");
            adopted.status = BackupStatus::Available;
            adopted.size_bytes = 1234;
            adopted.item_count = 5;
            // Ignored: the insert sets these three itself.
            adopted.owner_generation = 99;
            adopted.completed_at = None;
            adopted.heartbeat_at = 0.0;
            // A year before the id's instant: the two clock columns must be
            // the database's clock at the insert, not the row's `created_at`.
            adopted.created_at -= 365.0 * 86_400.0;
            assert!(engine.insert_backup_row(&adopted).await.expect("insert"));
            let stored = engine
                .read_backup_row(&arn_of(&adopted))
                .await
                .expect("read")
                .expect("the row exists");
            assert_eq!(stored.owner_generation, UNOWNED_GENERATION);
            let completed_at = stored.completed_at.expect("completed_at is set");
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the clock is after the epoch")
                .as_secs_f64();
            for at in [completed_at, stored.heartbeat_at] {
                assert!(
                    (at - now).abs() < 60.0,
                    "{at} is not the insert's instant {now}"
                );
            }
            assert!(
                (stored.created_at - adopted.created_at).abs() < 1e-3,
                "{} is the row's created_at {}",
                stored.created_at,
                adopted.created_at
            );
            assert_eq!(
                BackupRow {
                    owner_generation: 99,
                    completed_at: None,
                    heartbeat_at: 0.0,
                    created_at: adopted.created_at,
                    ..stored.clone()
                },
                adopted,
                "every other column is the row as given"
            );

            // A second insert of the key, with other values, writes nothing.
            let mut again = adopted.clone();
            again.backup_name = "again".to_owned();
            again.size_bytes = 1;
            again.status = BackupStatus::Failed;
            assert!(!engine.insert_backup_row(&again).await.expect("insert"));
            // The id under another account: the unique `backup_id`.
            let mut elsewhere = adopted.clone();
            elsewhere.account_id = OTHER_ACCOUNT.to_owned();
            elsewhere.backup_arn = extenddb_storage::util::backup_arn(
                REGION,
                OTHER_ACCOUNT,
                "Music",
                &adopted.backup_id,
            );
            assert!(!engine.insert_backup_row(&elsewhere).await.expect("insert"));
            assert!(
                engine
                    .read_backup_row(&arn_of(&elsewhere))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                engine.read_backup_row(&arn_of(&adopted)).await.unwrap(),
                Some(stored.clone()),
                "the refused inserts changed nothing"
            );
            let claimed = engine.claim_backup(&adopted).await.err();
            assert!(
                matches!(claimed, Some(StorageError::AlreadyExists(_))),
                "{claimed:?}"
            );

            // Over a CREATING row a live claim holds.
            let creating = row(ACCOUNT, "Music", "job");
            let claim = engine.claim_backup(&creating).await.expect("claim");
            let mut over = creating.clone();
            over.status = BackupStatus::Available;
            assert!(!engine.insert_backup_row(&over).await.expect("insert"));
            let job_row = engine
                .read_backup_row(&arn_of(&creating))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(job_row.status, BackupStatus::Creating);
            assert_eq!(job_row.owner_generation, claim.generation());

            // Read and listed like a created row.
            let arns = |rows: Vec<BackupRow>| -> Vec<String> {
                rows.into_iter().map(|r| r.backup_arn).collect()
            };
            let available: Vec<BackupRow> = engine
                .list_backup_rows(Some(BackupStatus::Available), &store())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(available, std::slice::from_ref(&stored));
            let creating_rows: Vec<BackupRow> = engine
                .list_backup_rows(Some(BackupStatus::Creating), &store())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                arns(creating_rows),
                std::slice::from_ref(&creating.backup_arn)
            );
            for table in [None, Some("Music")] {
                let listed: Vec<BackupRow> = engine
                    .list_account_backup_rows(ACCOUNT, table, &TimeBounds::default())
                    .try_collect()
                    .await
                    .unwrap();
                assert!(
                    listed.contains(&stored),
                    "{table:?}: {:?}",
                    arns(listed.clone())
                );
            }
            drop(claim);
        }

        /// `remove_dead_creating_backup_row`: a CREATING row whose heartbeat
        /// is older than the window is removed outright; one with a live
        /// owner, one that is not CREATING, and one that is gone are left,
        /// answering `false`.
        #[tokio::test]
        async fn a_dead_creating_row_is_removed_and_a_live_or_moved_one_is_kept() {
            let engine = engine().await;
            let stale = Duration::from_secs(300);
            let age = |backup_id: String| {
                let pool = engine.pool.clone();
                async move {
                    sqlx::query(
                        "UPDATE backup_index SET heartbeat_at = \
                         strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') WHERE backup_id = ?",
                    )
                    .bind(backup_id)
                    .execute(&pool)
                    .await
                    .expect("age");
                }
            };
            let creating = row(ACCOUNT, "Music", "a");
            let key = creating.key();
            let claim = engine.claim_backup(&creating).await.expect("claim");
            assert!(
                !engine
                    .remove_dead_creating_backup_row(&key, stale)
                    .await
                    .unwrap(),
                "a live owner keeps its row"
            );
            age(creating.backup_id.clone()).await;
            assert!(
                engine
                    .remove_dead_creating_backup_row(&key, stale)
                    .await
                    .unwrap()
            );
            assert!(
                engine
                    .read_backup_row(&arn_of(&creating))
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                !engine
                    .remove_dead_creating_backup_row(&key, stale)
                    .await
                    .unwrap(),
                "gone"
            );
            drop(claim);

            let available = row(ACCOUNT, "Music", "b");
            let claim = engine.claim_backup(&available).await.expect("claim");
            claim
                .set_status(
                    JobStatus::Creating,
                    JobStatus::Available,
                    &StatusFields::default(),
                )
                .await
                .expect("available");
            age(available.backup_id.clone()).await;
            assert!(
                !engine
                    .remove_dead_creating_backup_row(&available.key(), stale)
                    .await
                    .unwrap(),
                "only a CREATING row"
            );
            assert_eq!(
                engine
                    .read_backup_row(&arn_of(&available))
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                BackupStatus::Available
            );
        }

        /// `claim_dead_backup` by the slot rule: a CREATING row whose slot no
        /// task of this process holds is dead at once, whatever its heartbeat
        /// and whatever the stale window (a row the last process left, here
        /// inserted with a fresh heartbeat and tested with a window of an
        /// hour); a row whose claim a task holds is live and refused; a row
        /// whose claim dropped (the job's task ended by any route) is taken
        /// over at once. The successor holds the slot: a second taker and a
        /// `claim_backup` of the row are refused until the successor's claim
        /// drops. The takeover mints a fresh generation and leaves
        /// `heartbeat_at` as the dead owner wrote it. The successor's
        /// AVAILABLE write carries `source_table_details_json` when `Some`,
        /// leaves it when `None`, and stamps `completed_at`. An AVAILABLE row
        /// and a missing row are refused, and the slot taken for the test is
        /// given back.
        #[tokio::test]
        async fn claim_dead_backup_takes_over_a_row_whose_slot_no_task_holds() {
            let engine = engine().await;
            let stale = Duration::from_secs(3600);
            let slot_key = |row: &BackupRow| format!("backup:{}", row.backup_id);

            // A row the last process left: inserted directly, no slot held,
            // its heartbeat fresh. Dead at once.
            let left = row(ACCOUNT, "Music", "left");
            let source_table = serde_json::to_string(&left.source_table_details_json).unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO backup_index (backup_id, account_id, table_name, backup_arn, \
                 backup_name, status, store_kind, store_root, store_id, size_bytes, item_count, \
                 created_at, source_table_details_json, owner_generation, heartbeat_at) \
                 VALUES (?, ?, ?, ?, ?, 'CREATING', ?, ?, ?, 0, 0, ?, ?, 7, {NOW})",
                NOW = crate::backup_catalog::NOW
            )))
            .bind(&left.backup_id)
            .bind(&left.account_id)
            .bind(&left.table_name)
            .bind(&left.backup_arn)
            .bind(&left.backup_name)
            .bind(left.store.store_kind.as_str())
            .bind(&left.store.store_root)
            .bind(&left.store.store_id)
            .bind(crate::sqlite_util::format_epoch_seconds(left.created_at))
            .bind(&source_table)
            .execute(&engine.pool)
            .await
            .expect("a row of the last process");
            let before = engine
                .read_backup_row(&arn_of(&left))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(before.owner_generation, 7);
            assert!(!engine.job_slots.holds(&slot_key(&left)));
            let successor = engine
                .claim_dead_backup(&left.key(), stale)
                .await
                .expect("claim")
                .expect("a row with no slot holder is dead at once, fresh heartbeat or not");
            assert_ne!(successor.generation(), 7);
            assert_ne!(successor.generation(), UNOWNED_GENERATION);
            let after = engine
                .read_backup_row(&arn_of(&left))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after.owner_generation, successor.generation());
            assert_eq!(after.status, BackupStatus::Creating);
            assert_eq!(
                after.heartbeat_at, before.heartbeat_at,
                "the takeover left the heartbeat as the dead owner wrote it"
            );
            assert!(
                engine.job_slots.holds(&slot_key(&left)),
                "the successor holds the slot"
            );
            assert!(
                engine
                    .claim_dead_backup(&left.key(), stale)
                    .await
                    .expect("claim")
                    .is_none(),
                "a row another task holds is refused"
            );
            assert!(
                matches!(
                    engine.claim_backup(&left).await.err(),
                    Some(StorageError::AlreadyExists(m)) if m.contains("a live job owns")
                ),
                "a job's claim of a taken-over row meets the successor's slot"
            );
            assert_eq!(
                successor.heartbeat().await.expect("heartbeat"),
                Heartbeat::Confirmed
            );
            // The AVAILABLE write with the manifest's source table: the row
            // carries it; a later write with `None` leaves it.
            let mut details = left.source_table_details_json.clone();
            details["item_count"] = serde_json::json!(4242);
            let fields = StatusFields {
                size_bytes: Some(99),
                item_count: Some(4242),
                failure_reason: None,
                source_table_details_json: Some(details.clone()),
                completed: true,
            };
            assert_eq!(
                successor
                    .set_status(JobStatus::Creating, JobStatus::Available, &fields)
                    .await
                    .unwrap(),
                WriteOutcome::Matched
            );
            let stored = engine
                .read_backup_row(&arn_of(&left))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.status, BackupStatus::Available);
            assert_eq!(stored.size_bytes, 99);
            assert_eq!(stored.item_count, 4242);
            assert_eq!(
                stored.source_table_details_json, details,
                "the AVAILABLE write carries the source table it was given"
            );
            assert_ne!(
                stored.source_table_details_json,
                left.source_table_details_json
            );
            assert!(stored.completed_at.is_some(), "completed_at is stamped");
            assert_eq!(
                successor
                    .set_status(
                        JobStatus::Available,
                        JobStatus::Failed,
                        &StatusFields {
                            failure_reason: Some("later".to_owned()),
                            ..StatusFields::default()
                        }
                    )
                    .await
                    .unwrap(),
                WriteOutcome::Matched
            );
            let stored = engine
                .read_backup_row(&arn_of(&left))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                stored.source_table_details_json, details,
                "a write without the member leaves the column"
            );
            // Not CREATING any more: refused, and the slot taken for the test
            // is given back.
            drop(successor);
            assert!(
                !engine.job_slots.holds(&slot_key(&left)),
                "the claim's drop frees the slot"
            );
            assert!(
                engine
                    .claim_dead_backup(&left.key(), stale)
                    .await
                    .expect("claim")
                    .is_none(),
                "a row that is not CREATING is refused"
            );
            assert!(
                !engine.job_slots.holds(&slot_key(&left)),
                "a refusal leaves no slot behind"
            );

            // A live owner: its claim holds the slot, so it is refused
            // whatever the heartbeat; once the claim drops (the task ended),
            // the row is dead at once.
            let live = row(ACCOUNT, "Music", "live");
            let owner = engine.claim_backup(&live).await.expect("claim");
            sqlx::query(
                "UPDATE backup_index SET heartbeat_at = \
                 strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 day') WHERE backup_id = ?",
            )
            .bind(&live.backup_id)
            .execute(&engine.pool)
            .await
            .expect("age the heartbeat");
            assert!(
                engine
                    .claim_dead_backup(&live.key(), Duration::from_secs(1))
                    .await
                    .expect("claim")
                    .is_none(),
                "a held slot is a live owner, a day-old heartbeat or not"
            );
            assert_eq!(
                engine
                    .read_backup_row(&arn_of(&live))
                    .await
                    .unwrap()
                    .unwrap()
                    .owner_generation,
                owner.generation(),
                "a refusal leaves the generation"
            );
            drop(owner);
            let successor = engine
                .claim_dead_backup(&live.key(), stale)
                .await
                .expect("claim")
                .expect("the owner's task ended: dead at once");
            assert_ne!(successor.generation(), UNOWNED_GENERATION);
            drop(successor);

            // A missing row: refused, no slot left behind.
            let missing = row(ACCOUNT, "Music", "missing");
            assert!(
                engine
                    .claim_dead_backup(&missing.key(), stale)
                    .await
                    .expect("claim")
                    .is_none()
            );
            assert!(!engine.job_slots.holds(&slot_key(&missing)));
        }

        /// `list_backup_rows_older_than`: the rows of a store with a status
        /// whose clock column is older than the age on the database's clock.
        /// The two clocks are told apart by a row heartbeated at the start
        /// and FAILED after the window passed (as the reconciler fails a dead
        /// owner's row): listed on the heartbeat clock at once, not on the
        /// completed clock until its own window passes. A FAILED row without
        /// `completed_at` is never listed on the completed clock. A CREATING
        /// row and another store's row are not listed. The window is crossed
        /// by waiting, not by dating rows.
        #[tokio::test]
        async fn rows_older_than_are_listed_on_the_named_clock() {
            let engine = engine().await;
            let window = Duration::from_secs(1);
            // Names in the listing's order; two rows minted in one millisecond
            // share `created_at` and fall to ARN order, so the sets compare
            // sorted.
            let names = |listed: Vec<BackupRow>| -> Vec<String> {
                let mut names: Vec<String> = listed.into_iter().map(|r| r.backup_name).collect();
                names.sort();
                names
            };
            let older = |status: BackupStatus, clock: StaleClock| {
                let engine = engine.clone();
                async move {
                    let rows: Vec<BackupRow> = engine
                        .list_backup_rows_older_than(status, &store(), clock, window)
                        .try_collect()
                        .await
                        .expect("list");
                    names(rows)
                }
            };
            async fn fail(claim: &dyn extenddb_storage::backup_catalog::JobClaim, completed: bool) {
                let fields = StatusFields {
                    failure_reason: Some("test".to_owned()),
                    completed,
                    ..StatusFields::default()
                };
                assert_eq!(
                    claim
                        .set_status(JobStatus::Creating, JobStatus::Failed, &fields)
                        .await
                        .unwrap(),
                    WriteOutcome::Matched
                );
            }

            // All heartbeated now. `late` stays CREATING until the window has
            // passed; `unfinished` is FAILED without `completed_at`;
            // `creating` stays CREATING; `elsewhere` is another store's;
            // `gone` is DELETED now.
            let late = row(ACCOUNT, "Music", "late");
            let late_claim = engine.claim_backup(&late).await.expect("claim");
            let unfinished = row(ACCOUNT, "Music", "unfinished");
            let unfinished_claim = engine.claim_backup(&unfinished).await.expect("claim");
            fail(unfinished_claim.as_ref(), false).await;
            let creating = row(ACCOUNT, "Music", "creating");
            let _creating_claim = engine.claim_backup(&creating).await.expect("claim");
            let mut elsewhere = row(ACCOUNT, "Music", "elsewhere");
            elsewhere.store.store_id = "store-2".to_owned();
            let elsewhere_claim = engine.claim_backup(&elsewhere).await.expect("claim");
            fail(elsewhere_claim.as_ref(), true).await;
            let gone = row(ACCOUNT, "Music", "gone");
            let gone_claim = engine.claim_backup(&gone).await.expect("claim");
            assert_eq!(
                gone_claim
                    .set_status(
                        JobStatus::Creating,
                        JobStatus::Available,
                        &StatusFields::default()
                    )
                    .await
                    .unwrap(),
                WriteOutcome::Matched
            );
            assert_eq!(
                engine.start_backup_delete(&gone.key()).await.unwrap(),
                DeleteStart::Deleting
            );
            assert!(engine.set_backup_deleted(&gone.key()).await.unwrap());

            // Inside the window on every clock: nothing is older.
            assert!(
                older(BackupStatus::Failed, StaleClock::Heartbeat)
                    .await
                    .is_empty()
            );
            assert!(
                older(BackupStatus::Failed, StaleClock::Completed)
                    .await
                    .is_empty()
            );
            assert!(
                older(BackupStatus::Deleted, StaleClock::Completed)
                    .await
                    .is_empty()
            );

            tokio::time::sleep(window + Duration::from_millis(300)).await;
            // The reconciler's shape: the owner's last beat is past the
            // window, the FAILED write is now.
            fail(late_claim.as_ref(), true).await;
            assert_eq!(
                older(BackupStatus::Failed, StaleClock::Heartbeat).await,
                ["late", "unfinished"],
                "both heartbeats are past the window; the just-failed row is listed on the \
                 heartbeat clock at once"
            );
            assert!(
                older(BackupStatus::Failed, StaleClock::Completed)
                    .await
                    .is_empty(),
                "completed just now, or never"
            );
            assert_eq!(
                older(BackupStatus::Deleted, StaleClock::Completed).await,
                ["gone"]
            );
            let elsewhere_rows: Vec<BackupRow> = engine
                .list_backup_rows_older_than(
                    BackupStatus::Failed,
                    &elsewhere.store,
                    StaleClock::Heartbeat,
                    window,
                )
                .try_collect()
                .await
                .expect("list");
            assert_eq!(names(elsewhere_rows), ["elsewhere"], "scoped to the store");

            tokio::time::sleep(window + Duration::from_millis(300)).await;
            assert_eq!(
                older(BackupStatus::Failed, StaleClock::Completed).await,
                ["late"],
                "the completed window crossed on the database's clock; a row without \
                 completed_at is never listed on this clock"
            );
            drop(late_claim);
            drop(unfinished_claim);
            drop(elsewhere_claim);
            drop(gone_claim);
        }

        /// The maintenance claim: taken once, refused to a second holder
        /// naming the first, heartbeated, released; a holder whose heartbeat
        /// is older than the stale window is dead, so its claim is not
        /// reported held and is taken over, and its handle finds the claim
        /// lost.
        #[tokio::test]
        async fn the_maintenance_claim_excludes_a_second_holder_and_expires_when_stale() {
            let engine = engine().await;
            let stale = Duration::from_secs(300);
            let check = || engine.check_maintenance_claim(stale);
            assert!(!check().await.expect("check"));
            let first = engine
                .maintenance_claim("purge on host-a", stale)
                .await
                .expect("claim");
            assert_ne!(first.generation(), UNOWNED_GENERATION);
            assert!(check().await.expect("check"), "a live claim is held");
            match engine.maintenance_claim("purge on host-b", stale).await {
                Err(StorageError::AlreadyExists(m)) => {
                    assert!(m.contains("purge on host-a"), "{m}");
                }
                Err(other) => panic!("a second holder is refused with AlreadyExists: {other:?}"),
                Ok(_) => panic!("a second holder is refused"),
            }
            assert_eq!(
                first.heartbeat().await.expect("heartbeat"),
                Heartbeat::Confirmed
            );
            first.release().await.expect("release");
            assert!(!check().await.expect("check"), "released");
            first.release().await.expect("a second release is a no-op");

            // A dead holder: its heartbeat aged past the window.
            let dead = engine
                .maintenance_claim("purge on host-c", stale)
                .await
                .expect("claim");
            sqlx::query(
                "UPDATE backup_maintenance SET heartbeat_at = \
                 strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes')",
            )
            .execute(&engine.pool)
            .await
            .expect("age");
            assert!(!check().await.expect("check"), "a stale claim is not held");
            let taker = engine
                .maintenance_claim("purge on host-d", stale)
                .await
                .expect("a dead holder's claim is taken over");
            assert_ne!(taker.generation(), dead.generation());
            assert!(check().await.expect("check"));
            assert_eq!(
                dead.heartbeat().await.expect("heartbeat"),
                Heartbeat::Lost,
                "the dead holder's handle finds the claim lost"
            );
            dead.release()
                .await
                .expect("a release by a lost holder changes nothing");
            assert!(check().await.expect("check"), "the taker still holds it");
            let holder: String = sqlx::query_scalar("SELECT holder FROM backup_maintenance")
                .fetch_one(&engine.pool)
                .await
                .expect("holder");
            assert_eq!(holder, "purge on host-d");
            taker.release().await.expect("release");
            assert!(!check().await.expect("check"));
        }

        /// The maintenance claim's beat queues behind the engine write lock,
        /// and its bound starts once the beat holds it: a writer of this
        /// process holding the lock three bounds long delays the beat, which
        /// then confirms the claim; the claim says its beat parks before its
        /// bound. A beat on a claim taken over answers `Lost` within the
        /// bound. The bound is 1 s: after the release the beat's `UPDATE`
        /// must return within it on the wall clock, and with a bound of
        /// 200 ms a delay of 250 ms there failed the test (#3219).
        #[tokio::test]
        async fn the_maintenance_claims_beat_is_bounded_from_the_write_lock() {
            let engine = engine().await;
            let stale = Duration::from_secs(300);
            let claim = engine
                .maintenance_claim("purge on host-a", stale)
                .await
                .expect("claim");
            assert!(claim.heartbeat_parks_before_its_bound());
            let bound = Duration::from_secs(1);
            let writer = engine.write_lock.lock().await;
            let started = std::time::Instant::now();
            let (beat, ()) = tokio::join!(claim.heartbeat_within(bound), async move {
                tokio::time::sleep(3 * bound).await;
                drop(writer);
            });
            assert!(
                matches!(beat, Some(Ok(Heartbeat::Confirmed))),
                "the beat parked on the lock confirms once it holds it: {beat:?}"
            );
            assert!(started.elapsed() >= 3 * bound, "{:?}", started.elapsed());

            sqlx::query("UPDATE backup_maintenance SET owner_generation = owner_generation + 1")
                .execute(&engine.pool)
                .await
                .expect("take over");
            assert!(
                matches!(
                    claim.heartbeat_within(bound).await,
                    Some(Ok(Heartbeat::Lost))
                ),
                "a claim taken over is lost"
            );
        }

        /// The maintenance claim's beat waits for this process's write lock
        /// outside its bound and says so: with a writer holding the lock for
        /// three bounds (a replacement of a large in-catalog backup), the
        /// beat parks, then confirms once the lock is free, and the claim
        /// reports that its beat parks before its bound (so `HeldClaim`
        /// counts that beat in flight). The bound is 1 s, for the reason the
        /// test above gives.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn the_maintenance_beat_parks_on_the_write_lock_before_its_bound() {
            let engine = engine().await;
            let claim = engine
                .maintenance_claim("migrate-legacy on host-a", Duration::from_secs(300))
                .await
                .expect("claim");
            assert!(claim.heartbeat_parks_before_its_bound());
            let bound = Duration::from_secs(1);
            let held = engine.write_lock.lock().await;
            let started = std::time::Instant::now();
            let (outcome, ()) = tokio::join!(claim.heartbeat_within(bound), async move {
                tokio::time::sleep(3 * bound).await;
                drop(held);
            });
            assert!(
                started.elapsed() >= 3 * bound,
                "the beat waited for the lock"
            );
            assert!(
                matches!(outcome, Some(Ok(Heartbeat::Confirmed))),
                "the bound starts once the beat holds the lock"
            );
            claim.release().await.expect("release");
        }

        /// An engine that holds the serve lock (a command that opened the
        /// file as `serve` does: `backup purge --confirm`) takes over a
        /// maintenance claim whose heartbeat is young: under the lock the
        /// row's holder is dead whatever its heartbeat says. The holder that
        /// was taken over finds its claim lost. The same take on an engine
        /// without the lock is refused naming the holder.
        #[cfg(unix)]
        #[tokio::test]
        async fn under_the_serve_lock_a_live_looking_claim_is_taken_over() {
            let stale = Duration::from_secs(300);
            let unlocked = engine().await;
            let killed = unlocked
                .maintenance_claim("extenddb backup purge on host-a (pid 1)", stale)
                .await
                .expect("claim");
            let refused = unlocked
                .maintenance_claim("extenddb backup purge on host-a (pid 2)", stale)
                .await
                .err()
                .expect("a live claim is refused without the serve lock");
            assert!(refused.to_string().contains("(pid 1)"), "{refused}");

            let dir = std::env::temp_dir().join(format!(
                "extenddb-maintenance-serve-lock-{}",
                uuid::Uuid::new_v4().simple()
            ));
            std::fs::create_dir_all(&dir).expect("dir");
            let mut locked = unlocked.clone();
            locked.serve_lock = Some(std::sync::Arc::new(
                crate::serve_lock::ServeLock::try_acquire(&dir.join("db.sqlite"))
                    .unwrap_or_else(|_| panic!("the serve lock")),
            ));
            assert!(
                locked.check_maintenance_claim(stale).await.expect("check"),
                "the first claim's heartbeat is young"
            );
            let taken = locked
                .maintenance_claim("extenddb backup purge on host-a (pid 2)", stale)
                .await
                .expect("taken over under the serve lock");
            assert_ne!(taken.generation(), killed.generation());
            assert_eq!(killed.heartbeat().await.expect("beat"), Heartbeat::Lost);
            assert_eq!(taken.heartbeat().await.expect("beat"), Heartbeat::Confirmed);
            taken.release().await.expect("release");
            drop(locked);
            let _ = std::fs::remove_dir_all(&dir);
        }

        /// A zero window selects by status alone: under the serve lock every
        /// owner is dead, so a FAILED or CREATING row whose heartbeat is
        /// stamped ahead of the database's clock (a backward clock step) is
        /// listed as dead and removed, where the age comparison would read it
        /// as a live owner and `backup purge` would wait on it and refuse.
        /// Under a non-zero window the same rows read as live. The RUNNING
        /// restore listing follows the same rule, and the wait set's listing
        /// by status sees such a record too.
        #[tokio::test]
        async fn a_zero_window_selects_dead_owners_by_status_alone() {
            let engine = engine().await;
            let failed = row(ACCOUNT, "Music", "failed-ahead");
            let failed_claim = engine.claim_backup(&failed).await.expect("claim");
            let fields = StatusFields {
                failure_reason: Some("test".to_owned()),
                completed: true,
                ..StatusFields::default()
            };
            assert_eq!(
                failed_claim
                    .set_status(JobStatus::Creating, JobStatus::Failed, &fields)
                    .await
                    .unwrap(),
                WriteOutcome::Matched
            );
            let creating = row(ACCOUNT, "Music", "creating-ahead");
            let _creating_claim = engine.claim_backup(&creating).await.expect("claim");
            // Both heartbeats a day ahead of the clock.
            let ahead: i64 = sqlx::query(
                "UPDATE backup_index SET heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', \
                 'now', '+1 day') WHERE backup_id IN (?, ?)",
            )
            .bind(&failed.backup_id)
            .bind(&creating.backup_id)
            .execute(&engine.pool)
            .await
            .expect("stamp ahead")
            .rows_affected()
            .try_into()
            .unwrap();
            assert_eq!(ahead, 2);
            let listed = |status: BackupStatus, window: Duration| {
                let engine = engine.clone();
                async move {
                    let rows: Vec<BackupRow> = engine
                        .list_backup_rows_older_than(
                            status,
                            &store(),
                            StaleClock::Heartbeat,
                            window,
                        )
                        .try_collect()
                        .await
                        .expect("list");
                    rows.into_iter().map(|r| r.backup_name).collect::<Vec<_>>()
                }
            };
            let window = Duration::from_secs(300);
            assert!(
                listed(BackupStatus::Failed, window).await.is_empty()
                    && listed(BackupStatus::Creating, window).await.is_empty(),
                "under a window a heartbeat ahead of the clock reads as live"
            );
            assert_eq!(
                listed(BackupStatus::Failed, Duration::ZERO).await,
                ["failed-ahead"]
            );
            assert_eq!(
                listed(BackupStatus::Creating, Duration::ZERO).await,
                ["creating-ahead"]
            );
            assert!(
                !engine
                    .remove_dead_creating_backup_row(&creating.key(), window)
                    .await
                    .unwrap(),
                "kept under a window"
            );
            assert!(
                engine
                    .remove_dead_creating_backup_row(&creating.key(), Duration::ZERO)
                    .await
                    .unwrap(),
                "removed under the zero window whatever the heartbeat says"
            );
            assert!(
                engine
                    .read_backup_row(&arn_of(&creating))
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(failed_claim);
        }
    }

    mod legacy_migration {
        //! The legacy reader's half of `extenddb backup migrate-legacy`: the
        //! item stream, `list_all` and the replacement by an index row.

        use extenddb_core::backup_format::BackupArn;
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::{
            BackupRow, BackupStatus, LegacyBackupKey, Replaced, StoreIdentity, StoreKind,
            UNOWNED_GENERATION,
        };
        use extenddb_storage::backup_definition::{LegacyVectorState, source_table_from_legacy};
        use futures::StreamExt;

        use super::*;

        const REGION: &str = "us-east-1";
        const OTHER_ACCOUNT: &str = "111111111111";

        fn store() -> StoreIdentity {
            StoreIdentity {
                store_kind: StoreKind::Filesystem,
                store_root: "/var/lib/extenddb/backups".to_owned(),
                store_id: "store-1".to_owned(),
            }
        }

        /// A legacy backup named `bkp` of a new table `name` holding `items`
        /// 1 KB items and then `large` items of 3 MiB, so the stream crosses
        /// both the row and the byte bound of a batch.
        async fn legacy_backup(
            engine: &SqliteEngine,
            name: &str,
            items: i64,
            large: i64,
        ) -> String {
            let key_info = plain_table(engine, name).await;
            fill_table(engine, &key_info, items).await;
            let table = crate::data::data_table_name(&key_info.table_id);
            let payload = "y".repeat(3 * 1024 * 1024);
            for i in 0..large {
                let item = json!({"pk": {"S": format!("large{i}")}, "payload": {"S": payload}});
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO {table} (pk, item_data) VALUES (?, ?)"
                )))
                .bind(format!("large{i}"))
                .bind(item.to_string())
                .execute(&engine.pool)
                .await
                .expect("a large item");
            }
            engine
                .create(ACCOUNT, name, "bkp", JobPermit::detached())
                .await
                .expect("backup")
                .backup_arn
        }

        /// The stored items of `backup_arn`, in `id` order, parsed.
        async fn stored_items(engine: &SqliteEngine, backup_arn: &str) -> Vec<Item> {
            let rows: Vec<String> = sqlx::query_scalar(
                "SELECT item_data FROM backup_items WHERE backup_arn = ? ORDER BY id",
            )
            .bind(backup_arn)
            .fetch_all(&engine.pool)
            .await
            .expect("stored items");
            rows.iter()
                .map(|r| serde_json::from_str(r).expect("item"))
                .collect()
        }

        async fn counts(engine: &SqliteEngine, backup_arn: &str) -> (i64, i64, Option<String>) {
            let items: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM backup_items WHERE backup_arn = ?")
                    .bind(backup_arn)
                    .fetch_one(&engine.pool)
                    .await
                    .expect("items");
            let definitions: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM backup_definitions WHERE backup_arn = ?")
                    .bind(backup_arn)
                    .fetch_one(&engine.pool)
                    .await
                    .expect("definitions");
            let status: Option<String> =
                sqlx::query_scalar("SELECT backup_status FROM backups WHERE backup_arn = ?")
                    .bind(backup_arn)
                    .fetch_optional(&engine.pool)
                    .await
                    .expect("status");
            (items, definitions, status)
        }

        /// The index row of the store copy of `backup_arn`, built as the
        /// migration builds it.
        async fn migrated_row(engine: &SqliteEngine, backup_arn: &str) -> BackupRow {
            let source = engine
                .restore_source(ACCOUNT, backup_arn)
                .await
                .expect("source");
            let table =
                source_table_from_legacy(&source, LegacyVectorState::NoneRecorded, REGION, ACCOUNT)
                    .expect("source table");
            let arn = BackupArn::parse(backup_arn).expect("arn");
            BackupRow {
                backup_id: arn.backup_id().to_owned(),
                account_id: ACCOUNT.to_owned(),
                table_name: source.source_table_name.clone(),
                backup_arn: backup_arn.to_owned(),
                backup_name: "bkp".to_owned(),
                status: BackupStatus::Available,
                store: store(),
                size_bytes: 4321,
                item_count: source.item_count,
                created_at: source.backup_creation_date_time,
                completed_at: None,
                failure_reason: None,
                source_table_details_json: serde_json::to_value(&table).expect("json"),
                owner_generation: 77,
                heartbeat_at: 0.0,
            }
        }

        #[tokio::test]
        async fn items_stream_every_stored_item_in_id_order_across_batch_bounds() {
            let engine = engine().await;
            let arn = legacy_backup(&engine, "src", 1201, 3).await;
            let opened = engine.items(ACCOUNT, &arn).await.expect("items");
            assert_eq!(opened.backup_name, "bkp");
            assert_eq!(
                opened.source,
                engine.restore_source(ACCOUNT, &arn).await.expect("source")
            );
            assert_eq!(opened.vector_state, LegacyVectorState::NoneRecorded);
            let streamed: Vec<Item> = opened
                .items
                .map(|item| item.expect("an item"))
                .collect()
                .await;
            let stored = stored_items(&engine, &arn).await;
            assert_eq!(stored.len(), 1204, "the backup holds every item");
            assert_eq!(streamed.len(), 1204);
            assert_eq!(streamed, stored, "every item, once, in id order");

            // A backup taken before catalog 0.0.4 has no definition, and its
            // vector state is not known.
            sqlx::query("DELETE FROM backup_definitions WHERE backup_arn = ?")
                .bind(&arn)
                .execute(&engine.pool)
                .await
                .expect("drop the definition");
            let opened = engine.items(ACCOUNT, &arn).await.expect("items");
            assert!(opened.source.definition.is_none());
            assert_eq!(opened.vector_state, LegacyVectorState::Unknown);
        }

        /// Two DeleteBackups of one in-catalog backup that both read it
        /// AVAILABLE before either takes the write lock: the one that
        /// deletes it answers DELETED and the other `Backup not found`, as
        /// a DeleteBackup after the pair does (the status is read again
        /// under the lock).
        #[tokio::test]
        async fn the_later_of_two_concurrent_deletes_answers_not_found() {
            let engine = engine().await;
            let arn = legacy_backup(&engine, "src", 3, 0).await;
            let gate = engine.write_lock.lock().await;
            let (first, second, ()) = tokio::join!(
                engine.delete(ACCOUNT, &arn),
                engine.delete(ACCOUNT, &arn),
                async move {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    drop(gate);
                },
            );
            let answers = [first, second];
            let deleted = answers
                .iter()
                .filter(|a| matches!(a, Ok(d) if d.backup_details.backup_status == "DELETED"))
                .count();
            let not_found = answers
                .iter()
                .filter(|a| {
                    matches!(a, Err(StorageError::Validation(m)) if m.starts_with("Backup not found"))
                })
                .count();
            assert_eq!((deleted, not_found), (1, 1), "{answers:?}");
            assert_eq!(
                counts(&engine, &arn).await,
                (0, 0, Some("DELETED".to_owned()))
            );
            let after = engine.delete(ACCOUNT, &arn).await;
            assert!(
                matches!(&after, Err(StorageError::Validation(m)) if m.starts_with("Backup not found")),
                "{after:?}"
            );
        }

        #[tokio::test]
        async fn items_refuse_what_is_not_available_and_stop_at_a_delete() {
            let engine = engine().await;
            let arn = legacy_backup(&engine, "src", 1201, 0).await;
            for (account, backup_arn) in
                [(OTHER_ACCOUNT, arn.clone()), (ACCOUNT, flip_last_hex(&arn))]
            {
                let err = engine.items(account, &backup_arn).await.err();
                assert!(
                    matches!(&err, Some(StorageError::Validation(m)) if m.contains("Backup not found")),
                    "{err:?}"
                );
            }
            let mut items = engine.items(ACCOUNT, &arn).await.expect("items").items;
            assert!(items.next().await.expect("one").is_ok());
            engine.delete(ACCOUNT, &arn).await.expect("delete");
            let mut read = 1;
            let mut ended_with = None;
            while let Some(item) = items.next().await {
                match item {
                    Ok(_) => read += 1,
                    Err(e) => {
                        ended_with = Some(e);
                        break;
                    }
                }
            }
            assert!(
                matches!(&ended_with, Some(StorageError::Validation(m)) if m.contains("Backup not found")),
                "{ended_with:?}"
            );
            assert_eq!(read, 500, "the batch read before the delete, and no more");
            assert!(items.next().await.is_none(), "nothing follows the error");
            let err = engine.items(ACCOUNT, &arn).await.err();
            assert!(matches!(err, Some(StorageError::Validation(_))), "{err:?}");
        }

        #[tokio::test]
        async fn list_all_lists_every_account_and_leaves_deleted_backups_out() {
            let engine = engine().await;
            let mut arns = Vec::new();
            for name in ["a", "b", "c", "d"] {
                arns.push(legacy_backup(&engine, name, 2, 0).await);
            }
            // Another account's backup, a CREATING one and a deleted one.
            sqlx::query("UPDATE backups SET account_id = ? WHERE backup_arn = ?")
                .bind(OTHER_ACCOUNT)
                .bind(&arns[1])
                .execute(&engine.pool)
                .await
                .expect("move");
            sqlx::query("UPDATE backups SET backup_status = 'CREATING' WHERE backup_arn = ?")
                .bind(&arns[2])
                .execute(&engine.pool)
                .await
                .expect("creating");
            engine.delete(ACCOUNT, &arns[3]).await.expect("delete");
            assert_eq!(
                engine.list_all().await.expect("list"),
                vec![
                    LegacyBackupKey {
                        account_id: ACCOUNT.to_owned(),
                        backup_arn: arns[0].clone(),
                        status: BackupStatus::Available,
                    },
                    LegacyBackupKey {
                        account_id: OTHER_ACCOUNT.to_owned(),
                        backup_arn: arns[1].clone(),
                        status: BackupStatus::Available,
                    },
                    LegacyBackupKey {
                        account_id: ACCOUNT.to_owned(),
                        backup_arn: arns[2].clone(),
                        status: BackupStatus::Creating,
                    },
                ]
            );
        }

        #[tokio::test]
        async fn a_replacement_inserts_the_unowned_row_and_removes_the_backup_in_one_step() {
            let engine = engine().await;
            let arn = legacy_backup(&engine, "src", 7, 0).await;
            let row = migrated_row(&engine, &arn).await;
            assert_eq!(
                counts(&engine, &arn).await,
                (7, 1, Some("AVAILABLE".to_owned()))
            );
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::Replaced
            );
            let stored = engine
                .read_backup_row(&BackupArn::parse(&arn).unwrap())
                .await
                .expect("read")
                .expect("the index row");
            assert_eq!(stored.owner_generation, UNOWNED_GENERATION);
            assert!(stored.completed_at.is_some());
            // The source table is compared parsed: a float read back from the
            // catalog's JSON may differ from the one written in its last bit.
            let mut stored = stored;
            let read_table = stored.source_table().expect("source table");
            let row_table = row.source_table().expect("source table");
            assert!(
                (read_table.table_creation_date_time - row_table.table_creation_date_time).abs()
                    < 1e-3
            );
            assert_eq!(
                extenddb_core::backup_format::SourceTableSchema {
                    table_creation_date_time: row_table.table_creation_date_time,
                    ..read_table
                },
                row_table
            );
            stored.source_table_details_json = row.source_table_details_json.clone();
            assert_eq!(
                BackupRow {
                    owner_generation: row.owner_generation,
                    completed_at: None,
                    heartbeat_at: 0.0,
                    created_at: row.created_at,
                    ..stored
                },
                row
            );
            // No in-catalog backup is left: the `backups` row is gone with its
            // items and definition, so no DELETED row reads as a delete's.
            assert_eq!(counts(&engine, &arn).await, (0, 0, None));
            assert_eq!(
                engine.holder_status(ACCOUNT, &arn).await.expect("holder"),
                None
            );
            assert!(engine.list_deleted().await.expect("deleted").is_empty());
            assert!(engine.describe(ACCOUNT, &arn).await.is_err());
            assert!(engine.list(ACCOUNT, None).await.expect("list").is_empty());
            assert!(engine.list_all().await.expect("list").is_empty());
            // Again: the row is there, nothing is left to remove.
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::AlreadyReplaced
            );
        }

        /// `holder_status` answers for an in-catalog backup in any status,
        /// DELETED included, and for none the replacement replaced;
        /// `list_deleted` lists the backups a DeleteBackup left DELETED, of
        /// every account, and not a replaced one, which leaves no row.
        #[tokio::test]
        async fn holder_status_and_list_deleted_tell_a_delete_from_a_replacement() {
            let engine = engine().await;
            let deleted = legacy_backup(&engine, "gone", 2, 0).await;
            let replaced = legacy_backup(&engine, "moved", 2, 0).await;
            let kept = legacy_backup(&engine, "kept", 1, 0).await;
            assert_eq!(
                engine
                    .holder_status(ACCOUNT, &deleted)
                    .await
                    .expect("holder"),
                Some(BackupStatus::Available)
            );
            engine.delete(ACCOUNT, &deleted).await.expect("delete");
            let row = migrated_row(&engine, &replaced).await;
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::Replaced
            );
            assert_eq!(
                engine
                    .holder_status(ACCOUNT, &deleted)
                    .await
                    .expect("holder"),
                Some(BackupStatus::Deleted)
            );
            assert_eq!(
                engine
                    .holder_status(ACCOUNT, &replaced)
                    .await
                    .expect("holder"),
                None
            );
            assert_eq!(
                engine.holder_status(ACCOUNT, &kept).await.expect("holder"),
                Some(BackupStatus::Available)
            );
            assert_eq!(
                engine
                    .holder_status(OTHER_ACCOUNT, &deleted)
                    .await
                    .expect("holder"),
                None
            );
            assert_eq!(
                engine.list_deleted().await.expect("deleted"),
                vec![LegacyBackupKey {
                    account_id: ACCOUNT.to_owned(),
                    backup_arn: deleted.clone(),
                    status: BackupStatus::Deleted,
                }]
            );
            let listed: Vec<String> = engine
                .list_all()
                .await
                .expect("list")
                .into_iter()
                .map(|k| k.backup_arn)
                .collect();
            assert_eq!(listed, std::slice::from_ref(&kept));
            // The row the replacement wrote is found by its id alone,
            // whatever its ARN and its account: the id is unique in the
            // index (`idx_backup_index_backup_id`), so an insert of the id
            // under another account conflicts on it too (the insert's cell).
            let by_id = engine
                .row_holding_backup_id(&row.backup_id)
                .await
                .expect("by id");
            assert_eq!(by_id.map(|r| r.backup_arn), Some(replaced.clone()));
            assert_eq!(
                engine
                    .row_holding_backup_id("01791976430099-11110099")
                    .await
                    .expect("by id"),
                None
            );
            // The removal of a DeleteBackup's record: only a DELETED one of
            // the account, once.
            for (account, arn) in [
                (ACCOUNT, &kept),
                (OTHER_ACCOUNT, &deleted),
                (ACCOUNT, &replaced),
            ] {
                assert!(
                    !engine.remove_deleted(account, arn).await.expect("remove"),
                    "{account} {arn}"
                );
            }
            assert!(
                engine
                    .remove_deleted(ACCOUNT, &deleted)
                    .await
                    .expect("remove")
            );
            assert!(
                !engine
                    .remove_deleted(ACCOUNT, &deleted)
                    .await
                    .expect("remove")
            );
            assert!(engine.list_deleted().await.expect("deleted").is_empty());
            assert_eq!(
                engine
                    .holder_status(ACCOUNT, &deleted)
                    .await
                    .expect("holder"),
                None
            );
            assert_eq!(
                engine.holder_status(ACCOUNT, &kept).await.expect("holder"),
                Some(BackupStatus::Available)
            );
        }

        #[tokio::test]
        async fn a_replacement_over_an_adopted_copy_finishes_and_one_of_another_store_refuses() {
            let engine = engine().await;
            // `backup sync` adopted the copy before the replacement ran.
            let adopted = legacy_backup(&engine, "src", 3, 0).await;
            let row = migrated_row(&engine, &adopted).await;
            assert!(engine.insert_backup_row(&row).await.expect("insert"));
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::AlreadyReplaced
            );
            assert_eq!(counts(&engine, &adopted).await, (0, 0, None));

            // A row of the id in another store: refused, nothing removed.
            let other = legacy_backup(&engine, "other", 3, 0).await;
            let row = migrated_row(&engine, &other).await;
            let mut elsewhere = row.clone();
            elsewhere.store.store_root = "/srv/elsewhere".to_owned();
            assert!(engine.insert_backup_row(&elsewhere).await.expect("insert"));
            let err = engine.replace_with_index_row(&row).await.err();
            assert!(
                matches!(&err, Some(StorageError::AlreadyExists(m)) if m.contains("/srv/elsewhere")),
                "{err:?}"
            );
            assert_eq!(
                counts(&engine, &other).await,
                (3, 1, Some("AVAILABLE".to_owned()))
            );
            assert_eq!(
                engine
                    .read_backup_row(&BackupArn::parse(&other).unwrap())
                    .await
                    .expect("read")
                    .expect("row")
                    .store,
                elsewhere.store
            );
            // Deleted since: the other store's row is still answered as
            // such, not as a backup that is no longer AVAILABLE.
            engine.delete(ACCOUNT, &other).await.expect("delete");
            let err = engine.replace_with_index_row(&row).await.err();
            assert!(
                matches!(&err, Some(StorageError::AlreadyExists(m)) if m.contains("/srv/elsewhere")),
                "{err:?}"
            );
        }

        #[tokio::test]
        async fn a_replacement_refuses_an_in_use_or_unavailable_backup_and_writes_nothing() {
            let engine = engine().await;
            let arn = legacy_backup(&engine, "src", 4, 0).await;
            let row = migrated_row(&engine, &arn).await;
            // A restore target of the backup still CREATING.
            restore(&engine, "dst", &arn).await.expect("restore");
            sqlx::query("UPDATE tables SET table_status = 'CREATING' WHERE table_name = 'dst'")
                .execute(&engine.pool)
                .await
                .expect("creating");
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::InUse("dst".to_owned())
            );
            assert_eq!(
                counts(&engine, &arn).await,
                (4, 1, Some("AVAILABLE".to_owned()))
            );
            let key = BackupArn::parse(&arn).unwrap();
            assert!(engine.read_backup_row(&key).await.expect("read").is_none());
            sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_name = 'dst'")
                .execute(&engine.pool)
                .await
                .expect("active");

            // Not AVAILABLE: CREATING, then deleted, then missing.
            sqlx::query("UPDATE backups SET backup_status = 'CREATING' WHERE backup_arn = ?")
                .bind(&arn)
                .execute(&engine.pool)
                .await
                .expect("creating");
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::NotAvailable("the in-catalog backup is CREATING".to_owned())
            );
            sqlx::query("UPDATE backups SET backup_status = 'AVAILABLE' WHERE backup_arn = ?")
                .bind(&arn)
                .execute(&engine.pool)
                .await
                .expect("available");
            engine.delete(ACCOUNT, &arn).await.expect("delete");
            assert_eq!(
                engine.replace_with_index_row(&row).await.expect("replace"),
                Replaced::NotAvailable("the in-catalog backup is DELETED".to_owned())
            );
            let mut missing = row.clone();
            missing.backup_arn = flip_last_hex(&arn);
            missing.backup_id = BackupArn::parse(&missing.backup_arn)
                .unwrap()
                .backup_id()
                .to_owned();
            assert!(matches!(
                engine.replace_with_index_row(&missing).await.expect("replace"),
                Replaced::NotAvailable(m) if m.contains("Backup not found")
            ));
            assert!(engine.read_backup_row(&key).await.expect("read").is_none());
        }
    }

    /// The reconciler's fencing on SQLite (design 4(e)): the restore slot a
    /// running copy holds, the FAILED write conditioned on the listed claim,
    /// a copy stopping once its record is failed, and a record this build
    /// cannot read skipped by the listing.
    mod reconciler_fencing {
        use extenddb_storage::BackupCatalog;
        use extenddb_storage::backup_catalog::{JobStatus, RestoreKind, RestoreTargetKey};

        use super::*;
        use crate::backup_catalog::legacy_restore_slot_key;

        const STALE: Duration = Duration::from_secs(300);

        /// The claim a record carries: `(owner_generation, heartbeat_at)` as
        /// the listing reports them.
        async fn claim_of(engine: &SqliteEngine, table_id: &str) -> (u64, f64) {
            let (generation, heartbeat): (i64, String) = sqlx::query_as(
                "SELECT owner_generation, heartbeat_at FROM table_restores WHERE table_id = ?",
            )
            .bind(table_id)
            .fetch_one(&engine.pool)
            .await
            .expect("the record");
            (
                u64::try_from(generation).unwrap(),
                crate::sqlite_util::timestamp_epoch_seconds(&heartbeat),
            )
        }

        fn key_of(desc: &TableDescription) -> RestoreTargetKey {
            RestoreTargetKey {
                account_id: ACCOUNT.to_owned(),
                table_name: desc.table_name.clone(),
                table_id: desc.table_id.clone(),
            }
        }

        /// Poll until no task holds `slot`: `false` if one still does after 30 s.
        async fn slot_freed(engine: &SqliteEngine, slot: &str) -> bool {
            tokio::time::timeout(Duration::from_secs(30), async {
                while engine.job_slots.holds(slot) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_ok()
        }

        /// A running restore holds its in-process slot for the copy's life,
        /// and the dead listing skips a RUNNING record whose slot is held
        /// whatever its heartbeat says: the heartbeat queues behind every
        /// writer holding the write lock (here the test, as an UpdateTable
        /// adding a GSI would), so it is not the liveness rule of one
        /// process. Once the copy ends the slot is freed, and a record aged
        /// with no slot is listed.
        #[tokio::test]
        async fn a_running_restore_holds_its_slot_and_is_not_listed_dead_by_its_heartbeat() {
            let (engine, path) = file_engine().await;
            bulk_indexed_table(&engine, "src", BULK_ITEMS).await;
            let backup = engine
                .create(ACCOUNT, "src", "bkp", JobPermit::detached())
                .await
                .expect("backup");
            let desc = start_restore(&engine, "dst", &backup.backup_arn)
                .await
                .expect("registers");
            let slot = legacy_restore_slot_key(&desc.table_id);
            assert!(
                engine.job_slots.holds(&slot),
                "the restore holds its slot from registration"
            );

            // The copy waits for the write lock the test holds; its heartbeat
            // is aged past the window meanwhile.
            let gate = engine.write_lock.lock().await;
            sqlx::query(
                "UPDATE table_restores SET heartbeat_at = \
                 strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("age the heartbeat");
            assert_eq!(
                status_of(&engine, &desc.table_id).await.as_deref(),
                Some("CREATING")
            );
            assert!(
                engine
                    .list_dead_restore_jobs(STALE)
                    .await
                    .expect("list")
                    .is_empty(),
                "a RUNNING record whose slot a task holds is alive, however old its heartbeat"
            );
            drop(gate);
            assert!(
                wait_for_copy(&engine, &desc.table_id).await,
                "the copy finishes"
            );
            // The copy commits ACTIVE before its task drops the claim, so the
            // slot is freed a moment after wait_for_copy returns.
            assert!(
                slot_freed(&engine, &slot).await,
                "the slot is freed with the claim when the copy ends"
            );

            // The state a stopped process leaves: no slot, an aged RUNNING
            // record. Listed.
            sqlx::query(
                "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
                 WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("simulate a crash");
            sqlx::query(
                "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
                 heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') \
                 WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("age the record");
            let dead = engine.list_dead_restore_jobs(STALE).await.expect("list");
            assert_eq!(dead.len(), 1, "{dead:?}");
            assert_eq!(dead[0].target, key_of(&desc));
            close_file_engine(engine, &path).await;
        }

        /// `fail_restore_job` is conditioned on the `owner_generation` and
        /// `heartbeat_at` the listing read: a heartbeat that lands between
        /// the listing and the write (the owner is alive after all) makes the
        /// write match nothing, and so does a generation that is not the
        /// record's; the record stays RUNNING under its owner's generation.
        /// With the listed values current, the write lands and sets a fresh
        /// generation, fencing the dead owner's claim out.
        #[tokio::test]
        async fn the_failed_write_matches_only_the_listed_generation_and_heartbeat() {
            let engine = engine().await;
            indexed_table(&engine, "src").await;
            let backup = engine
                .create(ACCOUNT, "src", "bkp", JobPermit::detached())
                .await
                .expect("backup");
            let desc = restore(&engine, "dst", &backup.backup_arn)
                .await
                .expect("restore");
            let key = key_of(&desc);
            let age = |seconds: i64| {
                let pool = engine.pool.clone();
                let id = desc.table_id.clone();
                async move {
                    sqlx::query(
                        "UPDATE tables SET table_status = 'CREATING', \
                         status_transition_at = NULL WHERE table_id = ?",
                    )
                    .bind(&id)
                    .execute(&pool)
                    .await
                    .expect("crash");
                    sqlx::query(
                        "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, \
                         heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ? || ' seconds') \
                         WHERE table_id = ?",
                    )
                    .bind(-seconds)
                    .bind(&id)
                    .execute(&pool)
                    .await
                    .expect("age");
                }
            };
            age(600).await;
            let dead = engine.list_dead_restore_jobs(STALE).await.expect("list");
            assert_eq!(dead.len(), 1, "{dead:?}");
            let listed = &dead[0];
            let (generation, heartbeat) = claim_of(&engine, &desc.table_id).await;
            assert_eq!(
                (listed.owner_generation, listed.heartbeat_at),
                (generation, heartbeat)
            );

            // The owner's heartbeat lands after the listing.
            sqlx::query(
                "UPDATE table_restores SET heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now') \
                 WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("heartbeat");
            assert!(
                !engine
                    .fail_restore_job(
                        &key,
                        listed.owner_generation,
                        listed.heartbeat_at,
                        "owner dead"
                    )
                    .await
                    .expect("fail"),
                "a heartbeat after the listing keeps the record its owner's"
            );
            assert_eq!(
                job_status(&engine, &desc.table_id).await.as_deref(),
                Some("RUNNING")
            );
            assert_eq!(
                claim_of(&engine, &desc.table_id).await.0,
                generation,
                "the generation is untouched"
            );
            assert!(
                engine
                    .list_dead_restore_jobs(STALE)
                    .await
                    .expect("list")
                    .is_empty(),
                "a record with a fresh heartbeat is not dead"
            );

            // Another generation with the current heartbeat: no match either.
            let (_, current_heartbeat) = claim_of(&engine, &desc.table_id).await;
            assert!(
                !engine
                    .fail_restore_job(&key, generation + 1, current_heartbeat, "owner dead")
                    .await
                    .expect("fail")
            );
            assert_eq!(
                job_status(&engine, &desc.table_id).await.as_deref(),
                Some("RUNNING")
            );

            // Listed values that are still current: the write lands, under a
            // fresh generation.
            age(600).await;
            let dead = engine.list_dead_restore_jobs(STALE).await.expect("list");
            assert_eq!(dead.len(), 1);
            assert!(
                engine
                    .fail_restore_job(
                        &dead[0].target,
                        dead[0].owner_generation,
                        dead[0].heartbeat_at,
                        "owner dead"
                    )
                    .await
                    .expect("fail")
            );
            assert_eq!(
                job_status(&engine, &desc.table_id).await.as_deref(),
                Some("FAILED")
            );
            let (after, _) = claim_of(&engine, &desc.table_id).await;
            assert_ne!(
                after, dead[0].owner_generation,
                "the FAILED write carries a fresh generation"
            );
            assert_ne!(after, extenddb_storage::backup_catalog::UNOWNED_GENERATION);
            assert!(engine.remove_restore_target(&key).await.expect("remove"));
        }

        /// A copy whose record was written FAILED stops at its next batch: the
        /// per-batch check finds the record no longer RUNNING under the copy's
        /// generation, the copy's own FAILED write matches nothing, so it
        /// removes nothing and leaves the CREATING target with the FAILED
        /// record for the FAILED-target duty, which removes it once stale.
        /// Fewer items than the backup holds were copied. The FAILED is
        /// written under the record's own generation (the shape a job's own
        /// failure path writes; the reconciler's `fail_restore_job` also moves
        /// the generation, which the check catches on its own), so the status
        /// term of the per-batch check is what this test pins.
        #[tokio::test]
        async fn a_copy_whose_record_was_failed_stops_at_its_next_batch() {
            let (engine, path) = file_engine().await;
            bulk_indexed_table(&engine, "src", BULK_ITEMS).await;
            let backup = engine
                .create(ACCOUNT, "src", "bkp", JobPermit::detached())
                .await
                .expect("backup");
            let desc = start_restore(&engine, "dst", &backup.backup_arn)
                .await
                .expect("registers");
            let key = key_of(&desc);
            let slot = legacy_restore_slot_key(&desc.table_id);

            // Hold the copy between two batches and write the record FAILED
            // under its own generation (the write lock is the test's, as a
            // writer's would be).
            let gate = engine.write_lock.lock().await;
            let (base_at_gate, _) = target_counts(&engine, &desc.table_id).await;
            assert!(base_at_gate < BULK_ITEMS, "the copy is not done");
            assert_eq!(
                job_status(&engine, &desc.table_id).await.as_deref(),
                Some("RUNNING")
            );
            let (generation, _) = claim_of(&engine, &desc.table_id).await;
            let written = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE table_restores SET status = 'FAILED', failure_reason = 'owner dead', \
                 completed_at = {} WHERE table_id = ? AND status = 'RUNNING'",
                crate::backup_catalog::NOW
            )))
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("fail the record")
            .rows_affected();
            assert_eq!(written, 1);
            drop(gate);

            // The copy stops: its slot is freed with its claim.
            assert!(
                slot_freed(&engine, &slot).await,
                "the copy did not stop after its record was failed"
            );
            let (copied, _) = target_counts(&engine, &desc.table_id).await;
            assert!(
                copied < BULK_ITEMS,
                "the copy stopped short: {copied} of {BULK_ITEMS} items"
            );
            assert_eq!(
                status_of(&engine, &desc.table_id).await.as_deref(),
                Some("CREATING"),
                "the target is left to the reconciler, not removed by the copy"
            );
            let (status, reason): (String, Option<String>) = sqlx::query_as(
                "SELECT status, failure_reason FROM table_restores WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .fetch_one(&engine.pool)
            .await
            .expect("record");
            assert_eq!(status, "FAILED");
            assert_eq!(
                reason.as_deref(),
                Some("owner dead"),
                "the record is left as written"
            );
            assert_eq!(
                claim_of(&engine, &desc.table_id).await.0,
                generation,
                "the stopped copy writes nothing on its row"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                target_counts(&engine, &desc.table_id).await.0,
                copied,
                "the stopped copy writes nothing more"
            );

            // The FAILED-target duty: listed once the record is stale, removed.
            sqlx::query(
                "UPDATE table_restores SET completed_at = \
                 strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') WHERE table_id = ?",
            )
            .bind(&desc.table_id)
            .execute(&engine.pool)
            .await
            .expect("age");
            let dead = engine.list_dead_restore_jobs(STALE).await.expect("list");
            assert_eq!(dead.len(), 1, "{dead:?}");
            assert_eq!(dead[0].status, JobStatus::Failed);
            assert_eq!(dead[0].target, key);
            assert!(engine.remove_restore_target(&key).await.expect("remove"));
            assert_eq!(status_of(&engine, &desc.table_id).await, None);
            engine
                .delete(ACCOUNT, &backup.backup_arn)
                .await
                .expect("the backup is free");
            close_file_engine(engine, &path).await;
        }

        /// A record this build cannot read (a `kind` no release writes) is
        /// logged and skipped by the dead listing, as ListBackups skips a row
        /// it cannot read, so the cycle's other duties run: the readable dead
        /// record beside it is listed.
        #[tokio::test]
        async fn an_unreadable_record_is_skipped_by_the_dead_listing() {
            let engine = engine().await;
            indexed_table(&engine, "src").await;
            let backup = engine
                .create(ACCOUNT, "src", "bkp", JobPermit::detached())
                .await
                .expect("backup");
            let unreadable = restore(&engine, "unreadable", &backup.backup_arn)
                .await
                .expect("restore");
            let readable = restore(&engine, "readable", &backup.backup_arn)
                .await
                .expect("restore");
            for (desc, kind) in [(&unreadable, "manifest-v2"), (&readable, "legacy")] {
                sqlx::query(
                    "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
                     WHERE table_id = ?",
                )
                .bind(&desc.table_id)
                .execute(&engine.pool)
                .await
                .expect("crash");
                sqlx::query(
                    "UPDATE table_restores SET status = 'RUNNING', completed_at = NULL, kind = ?, \
                     heartbeat_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 minutes') \
                     WHERE table_id = ?",
                )
                .bind(kind)
                .bind(&desc.table_id)
                .execute(&engine.pool)
                .await
                .expect("age");
            }
            let dead = engine
                .list_dead_restore_jobs(STALE)
                .await
                .expect("one unreadable row does not fail the listing");
            assert_eq!(dead.len(), 1, "{dead:?}");
            assert_eq!(dead[0].target, key_of(&readable));
            assert_eq!(dead[0].kind, RestoreKind::Legacy);
        }

        /// The restore heartbeat applies only to a RUNNING record under the
        /// claim's generation: on a DONE or FAILED record it is Lost, so a
        /// copy still beating on a record someone moved stops at that beat.
        #[tokio::test]
        async fn the_restore_heartbeat_requires_a_running_record() {
            use extenddb_storage::backup_catalog::{Heartbeat, JobClaim};
            let engine = engine().await;
            indexed_table(&engine, "src").await;
            let backup = engine
                .create(ACCOUNT, "src", "bkp", JobPermit::detached())
                .await
                .expect("backup");
            let desc = restore(&engine, "dst", &backup.backup_arn)
                .await
                .expect("restore");
            let (generation, _) = claim_of(&engine, &desc.table_id).await;
            let claim = crate::backup_catalog::SqliteJobClaim::for_restore(
                &engine,
                &desc.table_id,
                generation,
                JobPermit::detached(),
            );
            assert_eq!(
                claim.heartbeat().await.expect("beat"),
                Heartbeat::Lost,
                "a DONE record is not RUNNING"
            );
            for status in ["RUNNING", "FAILED"] {
                sqlx::query("UPDATE table_restores SET status = ? WHERE table_id = ?")
                    .bind(status)
                    .bind(&desc.table_id)
                    .execute(&engine.pool)
                    .await
                    .expect("set");
                let expected = if status == "RUNNING" {
                    Heartbeat::Confirmed
                } else {
                    Heartbeat::Lost
                };
                assert_eq!(claim.heartbeat().await.expect("beat"), expected, "{status}");
            }
        }
    }
}
