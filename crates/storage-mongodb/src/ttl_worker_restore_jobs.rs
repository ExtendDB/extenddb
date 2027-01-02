// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The restore jobs of one backfill worker cycle, run side by side.
//!
//! A restore target's indexes (`backfill_mode: "restore"`) are filled from
//! the loaded base collection after the load, and the table stays CREATING
//! until the last one is ACTIVE. Each job is a task of its own, so the jobs'
//! item conversion (the largest part of a batch once its rows are written in
//! bulk) runs on separate runtime threads, and a restore's indexes take about
//! the time of its largest one rather than the sum. Live jobs stay one at a
//! time in the worker's own loop.

use std::sync::Arc;

use bson::Document;
use extenddb_storage::CancellationToken;

use crate::MongoEngine;

/// Restore jobs that run at once: the bound on the base batches (each up to
/// `GSI_BACKFILL_BATCH` documents) held at once.
const RESTORE_BACKFILL_CONCURRENCY: usize = 2;

/// Run `jobs`, at most [`RESTORE_BACKFILL_CONCURRENCY`] at once, and return
/// when every started job has ended. No job starts once `shutdown` fires.
pub(super) async fn run_restore_jobs(
    storage: &Arc<MongoEngine>,
    jobs: Vec<Document>,
    shutdown: &CancellationToken,
) {
    let mut running = tokio::task::JoinSet::new();
    for job in jobs {
        if shutdown.is_cancelled() {
            break;
        }
        if running.len() >= RESTORE_BACKFILL_CONCURRENCY {
            log_join(running.join_next().await);
        }
        let storage = storage.clone();
        running.spawn(async move { super::run_logged_gsi_backfill_job(&storage, &job).await });
    }
    while let Some(joined) = running.join_next().await {
        log_join(Some(joined));
    }
}

fn log_join(joined: Option<Result<(), tokio::task::JoinError>>) {
    if let Some(Err(e)) = joined {
        tracing::warn!("GSI backfill worker: restore backfill task failed: {e}");
    }
}
