// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The table size worker for `MongoDB`: it rewrites the `ItemCount` and
//! `TableSizeBytes` of every `ACTIVE` table every [`SIZE_REFRESH_INTERVAL`].

use std::sync::Arc;
use std::time::Duration;

use bson::{Bson, Document};
use extenddb_storage::{CancellationToken, MetadataEngine, sleep_or_shutdown};

use crate::MongoEngine;

/// How often the worker refreshes each table, the interval of the PostgreSQL
/// and SQLite workers.
const SIZE_REFRESH_INTERVAL: Duration = Duration::from_secs(300);

/// A shorter interval for the crate's tests of the spawned worker, in
/// milliseconds; 0 keeps [`SIZE_REFRESH_INTERVAL`].
#[cfg(test)]
static TEST_INTERVAL_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Rewrites the `ItemCount` and `TableSizeBytes` of every `ACTIVE` table every
/// [`SIZE_REFRESH_INTERVAL`], until `shutdown` fires.
pub(crate) async fn table_size_refresh_worker(
    storage: Arc<MongoEngine>,
    shutdown: CancellationToken,
) {
    #[cfg(test)]
    let interval = match TEST_INTERVAL_MS.load(std::sync::atomic::Ordering::SeqCst) {
        0 => SIZE_REFRESH_INTERVAL,
        ms => Duration::from_millis(ms),
    };
    #[cfg(not(test))]
    let interval = SIZE_REFRESH_INTERVAL;
    refresh_table_sizes_every(&storage, &shutdown, interval).await;
}

async fn refresh_table_sizes_every(
    storage: &MongoEngine,
    shutdown: &CancellationToken,
    interval: Duration,
) {
    while sleep_or_shutdown(shutdown, interval).await {
        let tables = match MetadataEngine::all_active_tables(storage).await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!("Size refresh worker: failed to list tables: {e}");
                continue;
            }
        };
        for (account_id, table_name) in &tables {
            if let Err(e) =
                MetadataEngine::refresh_table_size(storage, account_id, table_name).await
            {
                tracing::warn!("Size refresh worker: failed for {table_name}: {e}");
            }
        }
    }
}

/// The `size` of a `collStats` reply: an Int32 while the collection is small,
/// an Int64 or a Double once it grows, and 0 when the field is missing.
pub(crate) fn collstats_size(stats: &Document) -> i64 {
    match stats.get("size") {
        Some(Bson::Int32(n)) => i64::from(*n),
        Some(Bson::Int64(n)) => *n,
        #[allow(clippy::cast_possible_truncation)]
        Some(Bson::Double(n)) => *n as i64,
        _ => 0,
    }
}

/// Data collections whose next `collStats` call the crate's tests fail.
#[cfg(test)]
static FAIL_COLLSTATS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// The `collStats` result the refresh reads: a command error in place of the
/// server's reply when a test listed the collection in [`FAIL_COLLSTATS`].
#[cfg(test)]
pub(crate) fn collstats_result_for_tests(
    coll_name: &str,
    result: mongodb::error::Result<Document>,
) -> mongodb::error::Result<Document> {
    let mut failing = FAIL_COLLSTATS.lock().expect("FAIL_COLLSTATS");
    let Some(at) = failing.iter().position(|c| c == coll_name) else {
        return result;
    };
    failing.remove(at);
    let error: mongodb::error::CommandError = bson::from_document(bson::doc! {
        "code": 50,
        "codeName": "MaxTimeMSExpired",
        "errmsg": "operation exceeded time limit",
    })
    .expect("a CommandError document");
    Err(mongodb::error::ErrorKind::Command(error).into())
}

#[cfg(test)]
#[path = "size_worker_tests.rs"]
mod tests;
