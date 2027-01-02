// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Background workers spawned by `extenddb serve`.
//!
//! Each function runs as a `tokio::spawn`-ed task for the lifetime of the
//! server process. Workers handle log-level polling, control-plane transitions,
//! TTL cleanup, table size refresh, stream record expiry, idempotency token
//! cleanup, capacity warning, and metrics pruning.
//!
//! Every worker takes a [`CancellationToken`] and stops at its next tick after
//! the token is cancelled, so `serve` can drain them on shutdown instead of
//! relying on the runtime dropping mid-flight tasks. `metrics_flush_worker`
//! performs a final full flush on cancellation so the last partial bucket is
//! persisted rather than discarded.
//!
//! Workers are generic over storage traits so they are decoupled from the
//! concrete `PostgresEngine` / `PostgresCatalogStore` types.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::throttle::ThrottleManager;
use extenddb_storage::management_store::{MetricsStore, RateLimitStore, SettingsStore};
use extenddb_storage::{CancellationToken, sleep_or_shutdown as tick};
use tracing_subscriber::{EnvFilter, reload};

/// Poll the `log_level` and `sqlx_log_level` settings from the database
/// and reload the tracing filter when either changes (D-22, D-3).
/// The combined filter is `{log_level},sqlx={sqlx_log_level}`.
/// Falls back to `config_level` when `log_level` is absent from the DB.
/// Runs until `token` is cancelled.
pub(crate) async fn poll_log_level(
    store: Arc<dyn SettingsStore>,
    handle: reload::Handle<EnvFilter, tracing_subscriber::Registry>,
    config_level: String,
    token: CancellationToken,
) {
    const POLL_INTERVAL: Duration = Duration::from_secs(30);
    let mut current_level = config_level;
    let mut current_sqlx_level = String::from("warn");

    while tick(&token, POLL_INTERVAL).await {
        let (log_result, sqlx_result) = tokio::join!(
            store.get_setting("log_level"),
            store.get_setting("sqlx_log_level"),
        );

        let new_level = match log_result {
            Ok(Some(v)) => v,
            Ok(None) => current_level.clone(),
            Err(_) => {
                tracing::debug!("Failed to query log_level setting");
                continue;
            }
        };

        let new_sqlx_level = match sqlx_result {
            Ok(Some(v)) => v,
            Ok(None) => current_sqlx_level.clone(),
            Err(_) => {
                tracing::debug!("Failed to query sqlx_log_level setting");
                continue;
            }
        };

        if new_level == current_level && new_sqlx_level == current_sqlx_level {
            continue;
        }

        // D-3: Combined filter encodes both levels.
        let filter_str = format!("{new_level},sqlx={new_sqlx_level}");

        match EnvFilter::try_new(&filter_str) {
            Ok(new_filter) => {
                // H-4: Log at warn so the message is visible even when
                // switching to a more restrictive level (e.g. debug → error).
                if new_level != current_level {
                    tracing::warn!("Log level changing to '{new_level}' (from settings table)");
                }
                if new_sqlx_level != current_sqlx_level {
                    tracing::warn!(
                        "sqlx log level changing to '{new_sqlx_level}' (from settings table)"
                    );
                }
                if let Err(e) = handle.reload(new_filter) {
                    tracing::warn!("Failed to reload log filter: {e}");
                } else {
                    current_level = new_level;
                    current_sqlx_level = new_sqlx_level;
                }
            }
            Err(e) => {
                tracing::warn!("Invalid log filter '{filter_str}': {e}");
            }
        }
    }
}

/// Poll the `throttling_enabled` runtime setting and update the
/// `ThrottleManager` when it changes. This allows enabling/disabling
/// throttling at runtime via `extenddb settings set throttling_enabled true`.
pub(crate) async fn poll_throttling_enabled(
    store: Arc<dyn SettingsStore>,
    throttle: Arc<ThrottleManager>,
    config_enabled: bool,
    token: CancellationToken,
) {
    const POLL_INTERVAL: Duration = Duration::from_secs(30);
    let mut current = config_enabled;

    while tick(&token, POLL_INTERVAL).await {
        let new_enabled = match store.get_setting("throttling_enabled").await {
            Ok(Some(v)) => v == "true",
            Ok(None) => config_enabled,
            Err(_) => {
                tracing::debug!("Failed to query throttling_enabled setting");
                continue;
            }
        };

        if new_enabled != current {
            tracing::warn!(
                "Throttling {} (from settings table)",
                if new_enabled { "enabled" } else { "disabled" }
            );
            throttle.set_enabled(new_enabled);
            current = new_enabled;
        }
    }
}

/// Background worker that periodically logs a warning when requests use
/// approximate consumed capacity information.
///
/// Phase 11a: `ConsumedCapacity` returns plausible stubs, not real values.
/// This worker reads and resets the counter on a fixed interval and emits
/// a single log line summarizing usage since the last tick.
pub(crate) async fn capacity_warning_worker(token: CancellationToken) {
    use extenddb_engine::capacity_helpers::CAPACITY_REQUEST_COUNT;

    const WARNING_INTERVAL: Duration = Duration::from_secs(3600);

    while tick(&token, WARNING_INTERVAL).await {
        let count = CAPACITY_REQUEST_COUNT.swap(0, std::sync::atomic::Ordering::Relaxed);
        if count > 0 {
            tracing::warn!(
                "{count} request(s) used approximate consumed capacity information in the last {} seconds",
                WARNING_INTERVAL.as_secs(),
            );
        }
    }
}

/// Periodically prune metrics data points older than 1 day.
pub(crate) async fn metrics_prune_worker(
    metrics: Arc<extenddb_core::metrics::MetricsCollector>,
    token: CancellationToken,
) {
    use extenddb_core::metrics::QuerySource;

    const PRUNE_INTERVAL: Duration = Duration::from_secs(300);
    while tick(&token, PRUNE_INTERVAL).await {
        let cycle_start = std::time::Instant::now();
        metrics.prune();
        #[allow(clippy::cast_precision_loss)]
        let cycle_us = cycle_start.elapsed().as_micros() as f64;
        metrics.record_worker_success(QuerySource::MetricsPrune, cycle_us);
    }
}

/// Periodically flush in-memory metrics to the database.
///
/// Drains data points older than 60 seconds, aggregates them into 1-minute
/// buckets, and upserts via the `MetricsStore` trait. Also prunes DB rows
/// older than 24 hours.
///
/// On cancellation the worker performs one final flush that drains *all*
/// buffered points (not just those older than one interval) so shutdown does
/// not discard the in-flight bucket.
pub(crate) async fn metrics_flush_worker(
    metrics: Arc<extenddb_core::metrics::MetricsCollector>,
    store: Arc<dyn MetricsStore>,
    token: CancellationToken,
) {
    use extenddb_core::metrics::QuerySource;
    use extenddb_storage::management_store::MetricsRow;

    const FLUSH_INTERVAL: Duration = Duration::from_secs(60);
    const RETENTION: Duration = Duration::from_secs(86400);
    loop {
        let running = tick(&token, FLUSH_INTERVAL).await;
        // Final flush drains everything; steady-state flushes leave points
        // younger than one interval to accumulate into a complete bucket.
        let drain_age = if running {
            FLUSH_INTERVAL
        } else {
            Duration::ZERO
        };
        let cycle_start = std::time::Instant::now();
        // The drain aggregates every point it takes: keep it off the runtime
        // workers so they keep polling sockets while it runs.
        let drain_metrics = Arc::clone(&metrics);
        let mut errored = false;
        let buckets =
            match tokio::task::spawn_blocking(move || drain_metrics.drain(drain_age)).await {
                Ok(buckets) => buckets,
                Err(e) => {
                    tracing::warn!("Metrics drain task failed: {e}");
                    errored = true;
                    Vec::new()
                }
            };
        if !buckets.is_empty() {
            let rows: Vec<MetricsRow> = buckets
                .iter()
                .map(|b| {
                    let secs = b
                        .bucket
                        .duration_since(std::time::SystemTime::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs();
                    #[allow(clippy::cast_possible_wrap)]
                    let bucket_ts = time::OffsetDateTime::from_unix_timestamp(secs as i64)
                        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
                    MetricsRow {
                        bucket: bucket_ts,
                        account_id: if b.account_id.is_empty() {
                            None
                        } else {
                            Some(b.account_id.clone())
                        },
                        metric: b.metric.to_string(),
                        table_name: if b.table_name.is_empty() {
                            None
                        } else {
                            Some(b.table_name.clone())
                        },
                        index_name: if b.index_name.is_empty() {
                            None
                        } else {
                            Some(b.index_name.clone())
                        },
                        operation: if b.operation.is_empty() {
                            None
                        } else {
                            Some(b.operation.clone())
                        },
                        sum: b.sum,
                        count: i64::try_from(b.count).unwrap_or(i64::MAX),
                        min: b.min,
                        max: b.max,
                    }
                })
                .collect();
            // insert_metrics logs per-row failures internally and always returns Ok.
            let _ = store.insert_metrics(&rows).await;
        }
        // Prune old DB rows.
        if let Err(e) = store.prune_metrics(RETENTION).await {
            tracing::warn!("Failed to prune old metrics from DB: {e:?}");
            errored = true;
        }
        if errored {
            metrics.record_worker_error(QuerySource::MetricsFlush);
        } else {
            #[allow(clippy::cast_precision_loss)]
            let cycle_us = cycle_start.elapsed().as_micros() as f64;
            metrics.record_worker_success(QuerySource::MetricsFlush, cycle_us);
        }
        if !running {
            break;
        }
    }
}

/// How often the login attempt cleanup worker sweeps.
const LOGIN_ATTEMPT_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);

/// Age in seconds past which a login attempt record is deleted: the rate
/// limiter's window, plus a minute for clock differences between servers that
/// share a catalog (the MongoDB and Cassandra stores stamp a record with the
/// server's clock). The limiter reads no record older than its window.
const LOGIN_ATTEMPT_MAX_AGE_SECONDS: i64 = crate::rate_limit::WINDOW_SECONDS + 60;

/// Background worker that deletes login attempt records once the rate limiter
/// no longer reads them.
///
/// It sweeps when it starts, so records an earlier release kept for 24 hours
/// are deleted when the server starts, and then once a minute.
pub(crate) async fn login_attempt_cleanup_worker(
    store: Arc<dyn RateLimitStore>,
    token: CancellationToken,
) {
    loop {
        store
            .cleanup_old_attempts(LOGIN_ATTEMPT_MAX_AGE_SECONDS)
            .await;
        if !tick(&token, LOGIN_ATTEMPT_CLEANUP_INTERVAL).await {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{login_attempt_cleanup_worker, metrics_flush_worker};
    use extenddb_core::metrics::MetricsCollector;
    use extenddb_storage::CancellationToken;
    use extenddb_storage::management_store::{
        MetricsFilter, MetricsRow, MetricsStore, OpResult, RateLimitStore,
    };
    use futures::future::BoxFuture;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    /// Records every row handed to `insert_metrics` so a test can assert what
    /// the flush worker persisted.
    #[derive(Default)]
    struct RecordingMetricsStore {
        inserted: Mutex<Vec<MetricsRow>>,
    }

    impl RecordingMetricsStore {
        fn inserted_count(&self) -> usize {
            self.inserted.lock().expect("lock poisoned").len()
        }
    }

    impl MetricsStore for RecordingMetricsStore {
        fn insert_metrics(&self, rows: &[MetricsRow]) -> BoxFuture<'_, OpResult<()>> {
            self.inserted
                .lock()
                .expect("lock poisoned")
                .extend_from_slice(rows);
            Box::pin(async { Ok(()) })
        }

        fn query_metrics(
            &self,
            _start: time::OffsetDateTime,
            _end: time::OffsetDateTime,
            _filter: &MetricsFilter,
        ) -> BoxFuture<'_, OpResult<Vec<MetricsRow>>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn prune_metrics(&self, _retention: Duration) -> BoxFuture<'_, OpResult<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// Records the age each cleanup sweep was asked for, so a test can assert
    /// how often the worker swept and what it deleted.
    #[derive(Default)]
    struct CountingRateLimitStore {
        sweeps: Mutex<Vec<i64>>,
    }

    impl CountingRateLimitStore {
        fn sweeps(&self) -> Vec<i64> {
            self.sweeps.lock().expect("lock poisoned").clone()
        }
    }

    impl RateLimitStore for CountingRateLimitStore {
        fn count_principal_failures(
            &self,
            _principal: &str,
            _source_ip: &str,
            _window_seconds: i64,
        ) -> BoxFuture<'_, OpResult<i64>> {
            Box::pin(async { Ok(0) })
        }

        fn count_ip_failures(
            &self,
            _source_ip: &str,
            _window_seconds: i64,
        ) -> BoxFuture<'_, OpResult<i64>> {
            Box::pin(async { Ok(0) })
        }

        fn record_failed_login(
            &self,
            _principal: &str,
            _source_ip: Option<&str>,
        ) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }

        fn cleanup_old_attempts(&self, max_age_seconds: i64) -> BoxFuture<'_, ()> {
            self.sweeps
                .lock()
                .expect("lock poisoned")
                .push(max_age_seconds);
            Box::pin(async {})
        }
    }

    /// A worker must keep running while the token is live. Without this the
    /// cancellation test below would also pass for a worker that returns
    /// immediately and never does any work at all.
    #[tokio::test]
    async fn worker_keeps_running_until_cancelled() {
        let store = Arc::new(CountingRateLimitStore::default());
        let token = CancellationToken::new();
        let handle = tokio::spawn(login_attempt_cleanup_worker(store.clone(), token.clone()));

        // The cleanup interval is a minute, so after its first sweep the
        // worker must still be sleeping.
        let outcome = tokio::time::timeout(Duration::from_millis(200), handle).await;
        assert!(
            outcome.is_err(),
            "worker returned before it was cancelled — its loop is not waiting on the interval"
        );
        assert_eq!(
            store.sweeps().len(),
            1,
            "worker did not sweep once at start and then wait for its interval"
        );
        token.cancel();
    }

    /// A login attempt record holds the name the caller sent, which can be a
    /// password. The worker deletes records once the limiter's window has
    /// passed: it sweeps when it starts (records an earlier release kept for
    /// 24 hours go at once) and every minute, for records older than the
    /// window plus a minute.
    #[tokio::test(start_paused = true)]
    async fn the_worker_deletes_records_past_the_window_at_start_and_every_minute() {
        let store = Arc::new(CountingRateLimitStore::default());
        let token = CancellationToken::new();
        let handle = tokio::spawn(login_attempt_cleanup_worker(store.clone(), token.clone()));

        tokio::time::sleep(Duration::from_millis(1)).await;
        let window = crate::rate_limit::WINDOW_SECONDS;
        assert_eq!(
            store.sweeps(),
            vec![window + 60],
            "the worker did not sweep at start for records past the window"
        );

        tokio::time::sleep(Duration::from_secs(59)).await;
        assert_eq!(
            store.sweeps(),
            vec![window + 60],
            "the worker swept again before a minute had passed"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            store.sweeps(),
            vec![window + 60, window + 60],
            "the worker did not sweep again one minute later"
        );

        token.cancel();
        handle.await.expect("worker panicked");
    }

    /// Cancelling the token must stop the worker at its next tick rather than
    /// leaving it to be dropped when the runtime shuts down.
    #[tokio::test]
    async fn cancellation_stops_a_sleeping_worker() {
        let store = Arc::new(CountingRateLimitStore::default());
        let token = CancellationToken::new();
        let handle = tokio::spawn(login_attempt_cleanup_worker(store, token.clone()));

        token.cancel();

        // The worker is mid-`sleep` on a minute-long interval; it may only return
        // promptly because it also selects on the token.
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("worker did not return within 2s of cancellation")
            .expect("worker panicked");
    }

    /// On shutdown the flush worker must persist the partial bucket it is
    /// holding. The flush interval is 60s, so a row appearing at all proves it
    /// came from the cancellation path and not from a periodic tick.
    #[tokio::test]
    async fn cancellation_flushes_the_final_partial_bucket() {
        let metrics = Arc::new(MetricsCollector::new());
        let store = Arc::new(RecordingMetricsStore::default());
        let token = CancellationToken::new();

        // Buffer a data point younger than one flush interval — a steady-state
        // flush would deliberately leave this to accumulate.
        metrics.record_latency("111111111111", Some("test-table"), "PutItem", 1_234.0);

        let handle = tokio::spawn(metrics_flush_worker(metrics, store.clone(), token.clone()));

        // Nothing may be written before shutdown begins.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            store.inserted_count(),
            0,
            "worker flushed before its first interval elapsed"
        );

        token.cancel();
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("flush worker did not return within 2s of cancellation")
            .expect("flush worker panicked");

        assert!(
            store.inserted_count() > 0,
            "final flush lost the in-flight bucket: nothing was persisted on shutdown"
        );
        // The row keeps the account it was recorded for.
        let inserted = store.inserted.lock().expect("lock poisoned");
        assert!(
            inserted
                .iter()
                .any(|r| r.account_id.as_deref() == Some("111111111111")
                    && r.table_name.as_deref() == Some("test-table")),
            "the flushed row lost its account"
        );
    }
}
