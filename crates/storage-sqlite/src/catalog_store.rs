// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `SqliteCatalogStore`: the catalog/management store backing the management
//! API and authorization. Implements `SettingsStore`, `MetricsStore`,
//! `RateLimitStore`, `DiagnosticsStore`, `AdminStore` (in `admin_store`),
//! `AuthorizationStore` (in `authorization_store`), `ManagementStore` (in the
//! `management_store` module), and the `CatalogStore` supertrait.

use std::sync::Arc;

use extenddb_storage::CatalogStore;
use extenddb_storage::diagnostics::{DiagError, DiagResult, DiagnosticsStore};
use extenddb_storage::management_store::{
    MetricsFilter, MetricsRow, MetricsStore, OpError, OpResult, RateLimitStore, SettingsStore,
};
use extenddb_storage::secret_keys::SecretKeys;
use futures::future::BoxFuture;
use sqlx::SqlitePool;
use time::OffsetDateTime;

use crate::sqlite_util::{format_timestamp, parse_timestamp};

/// Catalog store over the shared SQLite pool.
///
/// The key holder is the one the server's factory loaded, shared with the
/// credential store, so access-key creation and import encrypt without an
/// extra query.
pub struct SqliteCatalogStore {
    pool: SqlitePool,
    keys: Option<Arc<SecretKeys>>,
    /// Serializes this store's writers with the engine's (design decision D1,
    /// see `store.rs`). For a file-backed database the catalog pool opens the
    /// same file as the engine pool, so an uncoordinated catalog write can
    /// hold the SQLite file write lock past a locked writer's `busy_timeout`
    /// (and vice versa), failing an unrelated request with `database is
    /// locked`. The server wiring in `server_backend.rs` shares the engine's
    /// lock here so both sets of writers queue on one lock.
    write_lock: Arc<tokio::sync::Mutex<()>>,
}

impl SqliteCatalogStore {
    /// Construct without a key holder (settings/diagnostics-only use). The
    /// store refuses to create or import an access key.
    ///
    /// Used by the out-of-process factories (the `settings`/`doctor` CLI
    /// paths), where no engine exists in the process; the fresh lock still
    /// serializes this store's own writers with each other.
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
            keys: None,
            write_lock: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Construct with the key holder the factory loaded (`None` for a caller
    /// that passed `KeySource::None`) and the engine's write lock, so catalog
    /// writers queue with engine writers (design decision D1).
    pub fn with_secret_keys(
        pool: SqlitePool,
        keys: Option<Arc<SecretKeys>>,
        write_lock: Arc<tokio::sync::Mutex<()>>,
    ) -> Self {
        Self {
            pool,
            keys,
            write_lock,
        }
    }

    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Acquire the write lock (design decision D1: every writer holds it for
    /// the duration of its statement or transaction, so no two writers ever
    /// contend at the SQLite level). Reads never take it. Callers must acquire
    /// it before opening a transaction or running a write statement, never
    /// while already holding a pool connection another lock holder might wait
    /// on.
    pub(crate) async fn lock_writes(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.write_lock.lock().await
    }
}

// ── SettingsStore ──────────────────────────────────────────────────────

impl SettingsStore for SqliteCatalogStore {
    fn get_setting(&self, key: &str) -> BoxFuture<'_, OpResult<Option<String>>> {
        let key = key.to_owned();
        Box::pin(async move {
            let row: Option<(String,)> = sqlx::query_as("SELECT value FROM settings WHERE key = ?")
                .bind(&key)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| OpError::Internal(format!("get_setting: {e}")))?;
            Ok(row.map(|(v,)| v))
        })
    }

    fn set_setting(&self, key: &str, value: &str) -> BoxFuture<'_, OpResult<()>> {
        let key = key.to_owned();
        let value = value.to_owned();
        Box::pin(async move {
            // D1: every writer holds the write lock.
            let _writer = self.lock_writes().await;
            sqlx::query(
                "INSERT INTO settings (key, value) VALUES (?, ?) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            )
            .bind(&key)
            .bind(&value)
            .execute(&self.pool)
            .await
            .map_err(|e| OpError::Internal(format!("set_setting: {e}")))?;
            Ok(())
        })
    }

    fn replace_setting(
        &self,
        key: &str,
        expected: &str,
        value: &str,
    ) -> BoxFuture<'_, OpResult<bool>> {
        let (key, expected, value) = (key.to_owned(), expected.to_owned(), value.to_owned());
        Box::pin(async move {
            // D1: every writer holds the write lock.
            let _writer = self.lock_writes().await;
            let done = sqlx::query("UPDATE settings SET value = ? WHERE key = ? AND value = ?")
                .bind(&value)
                .bind(&key)
                .bind(&expected)
                .execute(&self.pool)
                .await
                .map_err(|e| OpError::Internal(format!("replace_setting: {e}")))?;
            Ok(done.rows_affected() == 1)
        })
    }

    fn list_settings(&self) -> BoxFuture<'_, OpResult<Vec<(String, String)>>> {
        Box::pin(async move {
            sqlx::query_as("SELECT key, value FROM settings ORDER BY key")
                .fetch_all(&self.pool)
                .await
                .map_err(|e| OpError::Internal(format!("list_settings: {e}")))
        })
    }
}

// ── MetricsStore ───────────────────────────────────────────────────────

sqlite_row_struct! {
struct DbMetricsRow {
    bucket: String,
    account_id: String,
    metric: String,
    table_name: String,
    index_name: String,
    operation: String,
    sum: f64,
    count: i64,
    min: f64,
    max: f64,
}
}

/// `account_metrics`: migration 10 replaced `metrics` with it.
impl MetricsStore for SqliteCatalogStore {
    fn insert_metrics(&self, rows: &[MetricsRow]) -> BoxFuture<'_, OpResult<()>> {
        let rows = rows.to_vec();
        Box::pin(async move {
            // D1: every writer holds the write lock. One acquisition for the
            // whole batch; each row is its own autocommit statement.
            let _writer = self.lock_writes().await;
            for row in &rows {
                let bucket = format_timestamp(row.bucket);
                let result = sqlx::query(
                    "INSERT INTO account_metrics \
                     (bucket, account_id, metric, table_name, index_name, operation, \
                      sum, count, min, max) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                     ON CONFLICT(bucket, account_id, metric, table_name, index_name, operation) \
                     DO UPDATE SET \
                       sum = account_metrics.sum + excluded.sum, \
                       count = account_metrics.count + excluded.count, \
                       min = MIN(account_metrics.min, excluded.min), \
                       max = MAX(account_metrics.max, excluded.max)",
                )
                .bind(&bucket)
                .bind(row.account_id.as_deref().unwrap_or(""))
                .bind(&row.metric)
                .bind(row.table_name.as_deref().unwrap_or(""))
                .bind(row.index_name.as_deref().unwrap_or(""))
                .bind(row.operation.as_deref().unwrap_or(""))
                .bind(row.sum)
                .bind(row.count)
                .bind(row.min)
                .bind(row.max)
                .execute(&self.pool)
                .await;
                if let Err(e) = result {
                    tracing::warn!("insert_metrics row failed: {e}");
                }
            }
            Ok(())
        })
    }

    fn query_metrics(
        &self,
        start: OffsetDateTime,
        end: OffsetDateTime,
        filter: &MetricsFilter,
    ) -> BoxFuture<'_, OpResult<Vec<MetricsRow>>> {
        let account_id = filter.account_id().map(str::to_owned);
        let table_name = filter.table_name().map(str::to_owned);
        let metric = filter.metric().map(str::to_owned);
        let start_str = format_timestamp(start);
        let end_str = format_timestamp(end);
        Box::pin(async move {
            let mut sql = String::from(
                "SELECT bucket, account_id, metric, table_name, index_name, operation, \
                 sum, count, min, max \
                 FROM account_metrics WHERE bucket >= ? AND bucket <= ?",
            );
            if account_id.is_some() {
                sql.push_str(" AND account_id = ?");
            }
            if table_name.is_some() {
                sql.push_str(" AND table_name = ?");
            }
            if metric.is_some() {
                sql.push_str(" AND metric = ?");
            }
            sql.push_str(" ORDER BY bucket");

            let mut q = sqlx::query_as::<_, DbMetricsRow>(sqlx::AssertSqlSafe(sql))
                .bind(&start_str)
                .bind(&end_str);
            for value in [&account_id, &table_name, &metric].into_iter().flatten() {
                q = q.bind(value.clone());
            }

            let rows = q
                .fetch_all(&self.pool)
                .await
                .map_err(|e| OpError::Internal(format!("query_metrics: {e}")))?;

            Ok(rows
                .into_iter()
                .filter_map(|r| {
                    Some(MetricsRow {
                        bucket: parse_timestamp(&r.bucket).ok()?,
                        account_id: (!r.account_id.is_empty()).then_some(r.account_id),
                        metric: r.metric,
                        table_name: (!r.table_name.is_empty()).then_some(r.table_name),
                        index_name: (!r.index_name.is_empty()).then_some(r.index_name),
                        operation: (!r.operation.is_empty()).then_some(r.operation),
                        sum: r.sum,
                        count: r.count,
                        min: r.min,
                        max: r.max,
                    })
                })
                .collect())
        })
    }

    fn prune_metrics(&self, retention: std::time::Duration) -> BoxFuture<'_, OpResult<()>> {
        Box::pin(async move {
            let cutoff = OffsetDateTime::now_utc()
                - time::Duration::seconds(i64::try_from(retention.as_secs()).unwrap_or(i64::MAX));
            let cutoff_str = format_timestamp(cutoff);
            // D1: every writer holds the write lock.
            let _writer = self.lock_writes().await;
            sqlx::query("DELETE FROM account_metrics WHERE bucket < ?")
                .bind(&cutoff_str)
                .execute(&self.pool)
                .await
                .map_err(|e| OpError::Internal(format!("prune_metrics: {e}")))?;
            Ok(())
        })
    }
}

// ── RateLimitStore ─────────────────────────────────────────────────────

impl RateLimitStore for SqliteCatalogStore {
    fn count_principal_failures(
        &self,
        principal: &str,
        source_ip: &str,
        window_seconds: i64,
    ) -> BoxFuture<'_, OpResult<i64>> {
        let principal =
            extenddb_storage::login_principal::stored_principal(self.keys.as_deref(), principal);
        let source_ip = source_ip.to_owned();
        Box::pin(async move {
            let cutoff = format_timestamp(
                OffsetDateTime::now_utc() - time::Duration::seconds(window_seconds),
            );
            let row: (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM login_attempts \
                 WHERE principal = ? AND source_ip = ? AND success = 0 AND attempted_at > ?",
            )
            .bind(&principal)
            .bind(&source_ip)
            .bind(&cutoff)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| OpError::Internal(format!("count_principal_failures: {e}")))?;
            Ok(row.0)
        })
    }

    fn count_ip_failures(
        &self,
        source_ip: &str,
        window_seconds: i64,
    ) -> BoxFuture<'_, OpResult<i64>> {
        let source_ip = source_ip.to_owned();
        Box::pin(async move {
            let cutoff = format_timestamp(
                OffsetDateTime::now_utc() - time::Duration::seconds(window_seconds),
            );
            let row: (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM login_attempts \
                 WHERE source_ip = ? AND success = 0 AND attempted_at > ?",
            )
            .bind(&source_ip)
            .bind(&cutoff)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| OpError::Internal(format!("count_ip_failures: {e}")))?;
            Ok(row.0)
        })
    }

    fn record_failed_login(&self, principal: &str, source_ip: Option<&str>) -> BoxFuture<'_, ()> {
        let principal =
            extenddb_storage::login_principal::stored_principal(self.keys.as_deref(), principal);
        let source_ip = source_ip.map(str::to_owned);
        Box::pin(async move {
            let now = format_timestamp(OffsetDateTime::now_utc());
            // D1: every writer holds the write lock.
            let _writer = self.lock_writes().await;
            let result = sqlx::query(
                "INSERT INTO login_attempts (principal, attempted_at, success, source_ip) \
                 VALUES (?, ?, 0, ?)",
            )
            .bind(&principal)
            .bind(&now)
            .bind(source_ip.as_deref())
            .execute(&self.pool)
            .await;
            if let Err(e) = result {
                tracing::error!("record_failed_login: {e}");
            }
        })
    }

    fn cleanup_old_attempts(&self, max_age_seconds: i64) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let cutoff = format_timestamp(
                OffsetDateTime::now_utc() - time::Duration::seconds(max_age_seconds),
            );
            // D1: every writer holds the write lock.
            let _writer = self.lock_writes().await;
            if let Err(e) = sqlx::query("DELETE FROM login_attempts WHERE attempted_at < ?")
                .bind(&cutoff)
                .execute(&self.pool)
                .await
            {
                tracing::error!("cleanup_old_attempts: {e}");
            }
        })
    }
}

// ── DiagnosticsStore ───────────────────────────────────────────────────

impl DiagnosticsStore for SqliteCatalogStore {
    fn count_tables(&self) -> BoxFuture<'_, DiagResult<i64>> {
        Box::pin(async move {
            let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM tables")
                .fetch_one(&self.pool)
                .await
                .map_err(|e| DiagError::QueryFailed(e.to_string()))?;
            Ok(count)
        })
    }

    fn count_indexes(&self) -> BoxFuture<'_, DiagResult<i64>> {
        Box::pin(async move {
            let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM indexes")
                .fetch_one(&self.pool)
                .await
                .map_err(|e| DiagError::QueryFailed(e.to_string()))?;
            Ok(count)
        })
    }

    fn test_data_database_connection(
        &self,
        _key: &extenddb_storage::server_components::KeySource,
    ) -> BoxFuture<'_, DiagResult<String>> {
        Box::pin(async move {
            // Catalog and data share one SQLite file; report its recorded name.
            let row: Option<(String,)> =
                sqlx::query_as("SELECT value FROM settings WHERE key = 'data_database_name'")
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(|e| DiagError::QueryFailed(e.to_string()))?;
            Ok(row.map_or_else(|| "sqlite (embedded)".to_owned(), |(n,)| n))
        })
    }
}

// ── CatalogStore supertrait ────────────────────────────────────────────

impl CatalogStore for SqliteCatalogStore {
    fn secret_keys(&self) -> Option<&SecretKeys> {
        self.keys.as_deref()
    }
}
