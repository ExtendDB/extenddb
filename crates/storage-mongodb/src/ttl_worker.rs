// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! TTL cleanup background worker for `MongoDB`.

use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use extenddb_core::metrics::MetricsCollector;
use extenddb_core::types::{KeySchemaElement, Projection, ProjectionType, UserIdentity};
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    CancellationToken, DataEngine, MetadataEngine, StreamEngine, TableEngine, WorkerStore,
    sleep_or_shutdown,
};
use futures::TryStreamExt;

use crate::MongoEngine;
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

const SCAN_INTERVAL: Duration = Duration::from_secs(60);
const BATCH_SIZE: usize = 100;
const STREAM_RETENTION_HOURS: i64 = 24;
const STREAM_CLEANUP_INTERVAL: Duration = Duration::from_secs(3600);
const GSI_BACKFILL_INTERVAL: Duration = Duration::from_secs(5);
const GSI_BACKFILL_BATCH: i64 = 500;

#[path = "ttl_worker_restore_jobs.rs"]
mod restore_jobs;
/// How often to flip due `CREATING` tables to `ACTIVE`. Short enough that the
/// window closes promptly after `control_plane_delay_seconds` (default 0.25s)
/// without busy-spinning.
const CONTROL_PLANE_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Retry pending TTL indexes and delete expired items when the worker starts
/// and then every [`SCAN_INTERVAL`], until `shutdown` fires. A new worker that
/// the server starts after a lost registration sweeps at once (#2612).
pub(crate) async fn ttl_cleanup_worker(
    storage: Arc<MongoEngine>,
    metrics: Arc<MetricsCollector>,
    shutdown: CancellationToken,
) {
    let region_arc: Arc<str> = Arc::from(storage.region.as_str());

    loop {
        retry_pending_indexes(&storage).await;
        sweep_expired_items(&storage, &metrics, &region_arc).await;
        if !sleep_or_shutdown(&shutdown, SCAN_INTERVAL).await {
            return;
        }
    }
}

/// Defense-in-depth stream-record deletion. A MongoDB TTL index on
/// `stream_records.created_at` already deletes records ~1 minute after
/// created_at + 24h; this loop covers the case where that index is
/// missing (init predates the schema change) or lagging. Returns once
/// `shutdown` fires.
pub(crate) async fn stream_record_cleanup_worker(
    storage: Arc<MongoEngine>,
    shutdown: CancellationToken,
) {
    while sleep_or_shutdown(&shutdown, STREAM_CLEANUP_INTERVAL).await {
        match StreamEngine::cleanup_expired_stream_records(&*storage, STREAM_RETENTION_HOURS).await
        {
            Ok(0) => {}
            Ok(n) => tracing::info!("Stream cleanup worker: deleted {n} expired record(s)"),
            Err(e) => tracing::warn!("Stream cleanup worker: delete failed: {e}"),
        }
    }
}

/// Background worker that turns CREATING GSIs into ACTIVE ones.
///
/// UpdateTable's GSI-create path leaves the index in `index_status:
/// "CREATING"` after inserting the catalog document. This worker
/// discovers each such row, iterates the base collection with a
/// persistent cursor, upserts projected items into the index
/// collection, and — once the base is fully scanned — flips the
/// index to `ACTIVE`. Restart-safe: the cursor is persisted after
/// every batch so a mid-backfill crash resumes where it left off.
///
/// Restore jobs are held until the restore request has finished its `$out`
/// copy and marks the table `restore_backfill_pending`. Live writes during the
/// backfill window continue to route through
/// `sync_indexes` / `sync_indexes_in_session`, which write to
/// CREATING indexes too (indexes catalog membership, not status, is
/// what gates the write path). When index metadata is present, the base
/// write and its index update share one transaction, so a concurrent
/// mutation serializes with or aborts the backfill rather than being
/// overwritten by a stale upsert — RFC-0003 §2.4. Unconditional writes
/// use a sessionless fast path only when the generation-checked cache
/// says the table has no indexes; an invalidated in-flight observation
/// cannot publish that stale no-index result. Such a write checks the
/// catalog after it lands (`data_engine::index_recheck`), and an index that
/// UpdateTable added gets one reconcile pass once every instance's cached
/// "no indexes" for its table has expired (`data_engine::index_reconcile`).
///
/// A restore target whose load stopped before its hand-over is not this
/// worker's: its job record keeps a stale heartbeat, and the backup
/// reconciler acts on it, by its kind: a legacy (in-catalog) record is
/// failed and its target removed; a store-backed (`manifest`) record is
/// taken over and its load resumed, and the hand-over comes from the resume.
/// Returns once `shutdown` fires, at its next pause between cycles.
pub(crate) async fn gsi_backfill_worker(storage: Arc<MongoEngine>, shutdown: CancellationToken) {
    // When this worker first listed each index awaiting its reconcile pass
    // (`data_engine::index_reconcile`).
    let mut reconcile_first_seen = std::collections::HashMap::new();
    // The passes this worker started; dropped, and so aborted, when the
    // worker returns. An aborted pass's claim expires and another instance
    // runs it.
    let mut reconcile_tasks = tokio::task::JoinSet::new();
    while sleep_or_shutdown(&shutdown, GSI_BACKFILL_INTERVAL).await {
        while reconcile_tasks.try_join_next().is_some() {}
        let indexes_coll = storage.catalog_db.collection::<Document>("indexes");
        let cursor = match indexes_coll
            .find(doc! {
                "index_status": "CREATING",
                "index_type": { "$in": ["GSI", "LSI"] },
            })
            // A job is taken only once its row is majority committed, so
            // every write the primary applied before the row is in the
            // batch reads, which are `majority` too. A sessionless write
            // that found no index row after it landed relies on this (see
            // `data_engine::index_recheck`).
            .read_concern(mongodb::options::ReadConcern::majority())
            .await
        {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("GSI backfill worker: list failed: {e}");
                continue;
            }
        };
        let jobs: Vec<Document> = match cursor.try_collect().await {
            Ok(j) => j,
            Err(e) => {
                tracing::warn!("GSI backfill worker: collect failed: {e}");
                continue;
            }
        };

        let (restore_jobs, live_jobs): (Vec<Document>, Vec<Document>) = jobs
            .into_iter()
            .partition(|job| job.get_str("backfill_mode").is_ok_and(|m| m == "restore"));
        restore_jobs::run_restore_jobs(&storage, restore_jobs, &shutdown).await;
        for job in &live_jobs {
            if shutdown.is_cancelled() {
                return;
            }
            run_logged_gsi_backfill_job(&storage, job).await;
        }
        if shutdown.is_cancelled() {
            return;
        }

        finish_ready_restores(&storage).await;
        if shutdown.is_cancelled() {
            return;
        }

        crate::data_engine::index_reconcile::run_due_reconciles(
            &storage,
            &mut reconcile_first_seen,
            &mut reconcile_tasks,
        )
        .await;
    }
}

async fn run_logged_gsi_backfill_job(storage: &MongoEngine, job: &Document) {
    if let Err(e) = run_gsi_backfill_job(storage, job).await {
        tracing::warn!(
            "GSI backfill worker: job failed for index_id={}: {e}",
            job.get_str("index_id").unwrap_or("?"),
        );
    }
}

pub(crate) async fn run_gsi_backfill_job(
    storage: &MongoEngine,
    job: &Document,
) -> Result<(), StorageError> {
    let index_id = job
        .get_str("index_id")
        .map_err(|_| StorageError::Internal("missing index_id".to_owned()))?
        .to_owned();
    let id_doc = job
        .get_document("_id")
        .map_err(|_| StorageError::Internal("missing _id".to_owned()))?;
    let table_id = id_doc
        .get_str("table_id")
        .map_err(|_| StorageError::Internal("missing _id.table_id".to_owned()))?
        .to_owned();

    let key_info = storage.table_key_info_by_table_id_impl(&table_id).await?;

    let idx_key_schema_bson = job
        .get("key_schema")
        .ok_or_else(|| StorageError::Internal("missing key_schema".to_owned()))?;
    let idx_key_schema: Vec<KeySchemaElement> = bson::from_bson(idx_key_schema_bson.clone())
        .map_err(|e| StorageError::Internal(format!("key_schema parse: {e}")))?;

    let projection: Projection = job
        .get("projection")
        .and_then(|p| bson::from_bson(p.clone()).ok())
        .unwrap_or(Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        });

    let mode = match job.get_str("backfill_mode").unwrap_or("live") {
        "restore" => GsiBackfillMode::Restore,
        "live" => GsiBackfillMode::Live,
        other => {
            return Err(StorageError::Internal(format!(
                "unknown GSI backfill mode: {other}"
            )));
        }
    };

    // Restore creates its index catalog rows before copying the base data.
    // Until the copy has finished, a CREATING restore index must not be
    // treated as an ordinary backfill job: scanning the still-empty target
    // collection would report completion and permanently activate an empty
    // index. The restore request sets this flag only after `$out` succeeds.
    if mode == GsiBackfillMode::Restore && !table_is_creating(storage, &table_id, true).await? {
        return Ok(());
    }
    // A GSI that CreateTable created with its table is CREATING while the
    // table is, has no build, and becomes ACTIVE with the table in
    // `process_control_plane_transitions`. A backfill would report it ACTIVE
    // first. UpdateTable adds an index only to an ACTIVE table.
    if mode == GsiBackfillMode::Live && table_is_creating(storage, &table_id, false).await? {
        return Ok(());
    }

    let context = GsiBackfillContext {
        key_info: &key_info,
        index_id: &index_id,
        idx_key_schema: &idx_key_schema,
        projection: &projection,
        mode,
    };
    let mut cursor = job.get("backfill_cursor").cloned();
    let indexes_coll = storage.catalog_db.collection::<Document>("indexes");

    loop {
        let progress = storage
            .backfill_gsi_batch(&context, cursor.as_ref(), GSI_BACKFILL_BATCH)
            .await?;

        if progress.done {
            // Full-scan complete. Flip to ACTIVE and drop the cursor.
            let result = indexes_coll
                .update_one(
                    doc! { "index_id": &index_id, "index_status": "CREATING" },
                    doc! {
                        "$set": { "index_status": "ACTIVE" },
                        "$unset": { "backfill_cursor": "" },
                    },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            if result.matched_count == 0 {
                drop_index_collection_if_catalog_entry_missing(storage, &indexes_coll, &index_id)
                    .await?;
                return Ok(());
            }
            tracing::info!(
                "GSI backfill worker: index_id={index_id} ACTIVE (last batch scanned {} docs)",
                progress.scanned,
            );
            return Ok(());
        }

        if let Some(ref last_id) = progress.last_id {
            let result = indexes_coll
                .update_one(
                    doc! { "index_id": &index_id, "index_status": "CREATING" },
                    doc! { "$set": { "backfill_cursor": last_id.clone() } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            if result.matched_count == 0 {
                drop_index_collection_if_catalog_entry_missing(storage, &indexes_coll, &index_id)
                    .await?;
                return Ok(());
            }
            cursor = Some(last_id.clone());
        } else {
            // Empty batch but the scan did not report completion. This
            // shouldn't happen: backfill_gsi_batch reports `done` for an
            // empty read (fewer documents than the batch size, and a restore
            // byte cut needs at least one document), so surface it rather than
            // silently returning: the index stays CREATING and this worker
            // will re-pick it up on the next interval, so a persistent
            // occurrence means a GSI is stuck in CREATING.
            tracing::warn!(
                "GSI backfill worker: index_id={index_id} returned an empty, \
                 non-final batch; index remains CREATING and will be retried",
            );
            return Ok(());
        }
    }
}

async fn drop_index_collection_if_catalog_entry_missing(
    storage: &MongoEngine,
    indexes_coll: &mongodb::Collection<Document>,
    index_id: &str,
) -> Result<(), StorageError> {
    let catalog_entry = indexes_coll
        .find_one(doc! { "index_id": index_id })
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    if catalog_entry.is_none() {
        tracing::info!(
            "GSI backfill worker: index_id={index_id} was deleted during backfill; dropping orphan collection"
        );
        storage.drop_index_collection(index_id).await?;
    } else {
        tracing::info!(
            "GSI backfill worker: index_id={index_id} changed state during backfill; retaining collection"
        );
    }
    Ok(())
}

/// Whether the table of `table_id` is `CREATING` and, with `handed_over`, a
/// restore target that its restore handed to this worker
/// (`restore_backfill_pending`).
async fn table_is_creating(
    storage: &MongoEngine,
    table_id: &str,
    handed_over: bool,
) -> Result<bool, StorageError> {
    let mut filter = doc! { "table_id": table_id, "table_status": "CREATING" };
    if handed_over {
        filter.insert("restore_backfill_pending", true);
    }
    let tables_coll = storage.catalog_db.collection::<Document>("tables");
    let table = tables_coll
        .find_one(filter)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(table.is_some())
}

/// Complete restored tables after every restored GSI/LSI has been populated.
/// `restore_backfill_pending` is set only once every base document is in
/// place: by the legacy copy after its `$out` succeeds, and by a store-backed
/// restore's `finish_restore` after its count check (`hand_over_to_backfill`),
/// so this remains safe to retry after a process restart or a client
/// disconnect during index backfill.
async fn finish_ready_restores(storage: &MongoEngine) {
    let tables_coll = storage.catalog_db.collection::<Document>("tables");
    let mut cursor = match tables_coll
        .find(doc! {
            "table_status": "CREATING",
            "restore_backfill_pending": true,
        })
        .await
    {
        Ok(cursor) => cursor,
        Err(error) => {
            tracing::warn!("GSI backfill worker: restore scan failed: {error}");
            return;
        }
    };

    loop {
        let table = match cursor.try_next().await {
            Ok(Some(table)) => table,
            Ok(None) => break,
            Err(error) => {
                tracing::warn!("GSI backfill worker: restore scan failed: {error}");
                break;
            }
        };
        let Some(table_id) = table.get_str("table_id").ok() else {
            tracing::warn!("GSI backfill worker: restore table is missing table_id");
            continue;
        };

        let indexes_coll = storage.catalog_db.collection::<Document>("indexes");
        let pending = match indexes_coll
            .find_one(doc! {
                "_id.table_id": table_id,
                "index_status": "CREATING",
            })
            .await
        {
            Ok(pending) => pending,
            Err(error) => {
                tracing::warn!(
                    "GSI backfill worker: restore index scan failed for table_id={table_id}: {error}"
                );
                continue;
            }
        };
        if pending.is_some() {
            continue;
        }

        match tables_coll
            .update_one(
                doc! {
                    "table_id": table_id,
                    "table_status": "CREATING",
                    "restore_backfill_pending": true,
                },
                doc! {
                    "$set": { "table_status": "ACTIVE" },
                    "$unset": {
                        "status_transition_at": "",
                        "restore_backfill_pending": "",
                    },
                },
            )
            .await
        {
            Ok(result) if result.matched_count == 1 => {
                tracing::info!("GSI backfill worker: restored table_id={table_id} ACTIVE");
            }
            Ok(_) => {}
            Err(error) => tracing::warn!(
                "GSI backfill worker: restore activation failed for table_id={table_id}: {error}"
            ),
        }
    }
}

async fn retry_pending_indexes(storage: &MongoEngine) {
    let Ok(pending) = MetadataEngine::all_tables_with_ttl(storage).await else {
        return;
    };
    let Ok(ready) = MetadataEngine::all_tables_with_ttl_index_ready(storage).await else {
        return;
    };
    let ready_set: std::collections::HashSet<(&str, &str)> = ready
        .iter()
        .map(|(a, t, _)| (a.as_str(), t.as_str()))
        .collect();
    for (account_id, table_name, ttl_attr) in &pending {
        if !ready_set.contains(&(account_id.as_str(), table_name.as_str())) {
            if let Err(e) =
                MetadataEngine::create_ttl_index(storage, account_id, table_name, ttl_attr).await
            {
                tracing::debug!("TTL worker: index creation retry failed for {table_name}: {e}");
            } else {
                tracing::info!("TTL worker: index created for {table_name}");
            }
        }
    }
}

async fn sweep_expired_items(storage: &MongoEngine, metrics: &MetricsCollector, region: &Arc<str>) {
    let ttl_identity = UserIdentity {
        identity_type: "Service".to_owned(),
        principal_id: "dynamodb.amazonaws.com".to_owned(),
    };

    let tables = match MetadataEngine::all_tables_with_ttl_index_ready(storage).await {
        Ok(t) => t,
        Err(e) => {
            tracing::warn!("TTL worker: failed to list tables: {e}");
            return;
        }
    };

    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    for (account_id, table_name, ttl_attribute) in &tables {
        let items = match MetadataEngine::find_expired_items_indexed(
            storage,
            account_id,
            table_name,
            ttl_attribute,
            BATCH_SIZE,
        )
        .await
        {
            Ok(items) => items,
            Err(e) => {
                tracing::warn!("TTL worker: find expired failed for {table_name}: {e}");
                continue;
            }
        };

        if items.is_empty() {
            continue;
        }

        let key_info = match TableEngine::table_key_info(storage, account_id, table_name).await {
            Ok(ki) => ki,
            Err(e) => {
                tracing::warn!("TTL worker: key info failed for {table_name}: {e}");
                continue;
            }
        };

        let view_type = stream_view_type(&key_info);
        let (condition_expr, maps) = build_ttl_condition(ttl_attribute, now_epoch);

        let mut deleted = 0usize;
        for item in &items {
            let staleness = item
                .get(ttl_attribute.as_str())
                .and_then(|av| {
                    if let extenddb_core::types::AttributeValue::N(n) = av {
                        n.parse::<u64>().ok()
                    } else {
                        None
                    }
                })
                .map(|ttl_val| now_epoch.saturating_sub(ttl_val));

            let key: extenddb_core::types::Item = key_info
                .key_schema
                .iter()
                .filter_map(|ks| {
                    item.get(&ks.attribute_name)
                        .map(|v| (ks.attribute_name.clone(), v.clone()))
                })
                .collect();

            let return_old = view_type.is_some();
            let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
                view_type: vt,
                user_identity: Some(ttl_identity.clone()),
                region: region.clone(),
            });
            match DataEngine::delete_item(
                storage,
                &key_info,
                &key,
                return_old,
                Some(&condition_expr),
                &maps,
                stream.as_ref(),
            )
            .await
            {
                Err(StorageError::ConditionFailed(_)) => {}
                Err(e) => {
                    tracing::warn!("TTL worker: delete failed for {table_name}: {e}");
                }
                Ok(_old_item) => {
                    deleted += 1;
                    metrics.record_ttl_deletion(account_id, table_name);
                    if let Some(s) = staleness {
                        #[allow(clippy::cast_precision_loss)]
                        metrics.record_ttl_staleness(account_id, table_name, s as f64);
                    }
                }
            }
        }

        if deleted > 0 {
            tracing::info!("TTL worker: deleted {deleted} expired items from {table_name}");
        }
    }
}

fn stream_view_type(
    key_info: &extenddb_core::types::TableKeyInfo,
) -> Option<extenddb_core::types::StreamViewType> {
    key_info.stream_specification.as_ref().and_then(|spec| {
        if spec.stream_enabled {
            spec.stream_view_type
        } else {
            None
        }
    })
}

fn build_ttl_condition(
    ttl_attribute: &str,
    now_epoch: u64,
) -> (
    extenddb_core::expression::Expr,
    extenddb_core::expression::ExpressionMaps,
) {
    use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement};
    use std::collections::HashMap;

    let ttl_path = vec![PathElement::Attribute("#ttl".to_owned())];
    let condition_expr = Expr::And(
        Box::new(Expr::Function {
            name: "attribute_exists".to_owned(),
            args: vec![Expr::Path(ttl_path.clone())],
        }),
        Box::new(Expr::Compare {
            left: Box::new(Expr::Path(ttl_path)),
            op: CompareOp::Le,
            right: Box::new(Expr::Placeholder("now".to_owned())),
        }),
    );

    let mut names = HashMap::new();
    names.insert("ttl".to_owned(), ttl_attribute.to_owned());
    let mut values = HashMap::new();
    values.insert(
        "now".to_owned(),
        extenddb_core::types::AttributeValue::N(now_epoch.to_string()),
    );

    (condition_expr, ExpressionMaps::new(names, values))
}

/// Background poller that flips tables out of the transient `CREATING` state
/// once their scheduled `status_transition_at` has passed, and finishes the
/// deletes a `DeleteTable` left `DELETING`. See [`crate::worker_store`] for how
/// rows enter either state. Returns once `shutdown` fires.
pub(crate) async fn control_plane_worker(storage: Arc<MongoEngine>, shutdown: CancellationToken) {
    while sleep_or_shutdown(&shutdown, CONTROL_PLANE_POLL_INTERVAL).await {
        match WorkerStore::process_control_plane_transitions(&*storage).await {
            Ok(t) if t.is_empty() => {}
            Ok(transitions) => {
                for (name, transition) in &transitions {
                    tracing::info!("Table '{name}': {transition}");
                }
            }
            Err(e) => tracing::warn!("Control-plane transition poll failed: {e}"),
        }
    }
}
