// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Cassandra implementations of `SettingsStore`, `MetricsStore`, and
//! `RateLimitStore`.
//!
//! `CassandraCatalogStore` wraps a Cassandra session connected to the catalog
//! keyspace and implements the operational traits defined in `extenddb_storage`.

use crate::cassandra_util::CassandraSession;
use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use std::sync::Arc;

use cdrs_tokio::query_values;
use cdrs_tokio::types::IntoRustByName;
use extenddb_storage::management_store::{OpError, OpResult};
use extenddb_storage::secret_keys::SecretKeys;
use futures::future::BoxFuture;

use crate::management_store::secrets::{key_row_at_all, key_row_at_all_failed};

/// The replication map of a keyspace with `NetworkTopologyStrategy` and
/// `replication_factor` replicas in `datacenter`.
pub(crate) fn network_topology(datacenter: &str, replication_factor: u32) -> String {
    format!("{{'class': 'NetworkTopologyStrategy', '{datacenter}': {replication_factor}}}")
}

/// Cassandra-backed catalog store for settings, metrics, and rate limiting.
///
/// Holds a session to the catalog keyspace. Created once at startup
/// and shared (via `Arc`) across management API handlers and background workers.
pub struct CassandraCatalogStore {
    session: Arc<CassandraSession>,
    keyspace_prefix: String,
    /// The replication CreateAccount gives a new account keyspace, as a CQL
    /// map literal; `None` for a store opened from a connection string,
    /// which knows no replication and refuses to create a keyspace.
    replication: Option<String>,
    /// The release recorded in the ledger rows of a new account keyspace.
    release: String,
    /// The key holder that encrypts the stored secrets, shared with the
    /// credential store; `None` for a store opened without a key, which
    /// writes no credential.
    keys: Option<Arc<SecretKeys>>,
    /// TTL in seconds applied to every metrics row on insert.
    /// Cassandra expires rows natively; `prune_metrics` is a no-op.
    metrics_ttl_seconds: i32,
    /// Read the key rows at `ALL`, as a store opened for the encryption-key
    /// commands does ([`Self::reading_key_rows_at_all`]).
    key_rows_at_all: bool,
    /// The crash-and-rerun tests' request budget, shared with the migration
    /// backend, which fails a policy write once it is spent.
    #[cfg(any(test, feature = "test-util"))]
    stop_after: Option<Arc<std::sync::atomic::AtomicUsize>>,
}

impl CassandraCatalogStore {
    /// Create a new catalog store wrapping the given session.
    #[must_use]
    pub fn new(
        session: Arc<CassandraSession>,
        keyspace_prefix: String,
        datacenter: String,
        replication_factor: u32,
    ) -> Self {
        Self {
            session,
            keyspace_prefix,
            replication: Some(network_topology(&datacenter, replication_factor)),
            release: env!("CARGO_PKG_VERSION").to_owned(),
            keys: None,
            metrics_ttl_seconds: 86400,
            key_rows_at_all: false,
            #[cfg(any(test, feature = "test-util"))]
            stop_after: None,
        }
    }

    /// A store for the catalog's rows alone, opened from a connection string
    /// (`settings`, `verify`, the diagnostics, a migration's code body). It
    /// knows no replication, so CreateAccount on it fails instead of
    /// creating a keyspace with a guessed one.
    #[must_use]
    pub fn catalog_only(session: Arc<CassandraSession>, keyspace_prefix: String) -> Self {
        Self {
            session,
            keyspace_prefix,
            replication: None,
            release: env!("CARGO_PKG_VERSION").to_owned(),
            keys: None,
            metrics_ttl_seconds: 86400,
            key_rows_at_all: false,
            #[cfg(any(test, feature = "test-util"))]
            stop_after: None,
        }
    }

    /// Read the key rows (the key ring, the catalog key and `catalog_id`)
    /// at `ALL`, as the encryption-key commands do: the stores of the
    /// migration lock and the stores opened from a connection string.
    /// The server's store reads them at `LOCAL_QUORUM` at startup.
    #[must_use]
    pub(crate) fn reading_key_rows_at_all(mut self) -> Self {
        self.key_rows_at_all = true;
        self
    }

    /// Share the crash-and-rerun tests' request budget: each policy write
    /// takes one request, and fails once the budget is spent.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn stop_after(&mut self, left: Arc<std::sync::atomic::AtomicUsize>) {
        self.stop_after = Some(left);
    }

    /// Stop this store before its write after the first `writes` the test
    /// hook counts, as a server killed at that point stops: each policy
    /// write counts, and so does CreateAccount's `accounts` row, which is
    /// written after the account's keyspace. For the tests of a
    /// CreateAccount stopped between its keyspace and its row.
    #[cfg(any(test, feature = "test-util"))]
    #[must_use]
    pub fn stopping_after(mut self, writes: usize) -> Self {
        self.stop_after = Some(Arc::new(std::sync::atomic::AtomicUsize::new(writes)));
        self
    }

    /// Fail a policy write or CreateAccount's `accounts` row once the
    /// crash-and-rerun tests' budget is spent, as a process killed before
    /// the write stops.
    pub(crate) fn test_stop(&self) -> OpResult<()> {
        #[cfg(any(test, feature = "test-util"))]
        if crate::migrations::stopped(self.stop_after.as_deref()) {
            return Err(OpError::Internal(
                "stopped by the test hook before a write".to_owned(),
            ));
        }
        Ok(())
    }

    /// Record `release` in the ledger rows of the account keyspaces this
    /// store creates: the server's own release.
    #[must_use]
    pub fn recording_release(mut self, release: &str) -> Self {
        release.clone_into(&mut self.release);
        self
    }

    /// Hold the key holder the factory loaded, shared with the credential
    /// store. Without one the store writes no credential.
    #[must_use]
    pub fn with_secret_keys(mut self, keys: Option<Arc<SecretKeys>>) -> Self {
        self.keys = keys;
        self
    }

    /// Borrow the underlying session (escape hatch for callers not yet migrated).
    #[must_use]
    pub fn session(&self) -> &Arc<CassandraSession> {
        &self.session
    }

    /// Get the catalog keyspace name.
    pub(crate) fn catalog_keyspace(&self) -> String {
        format!("{}_catalog", self.keyspace_prefix)
    }

    /// Get the account keyspace name.
    pub(crate) fn account_keyspace(&self, account_id: &str) -> String {
        format!("{}_account_{}", self.keyspace_prefix, account_id)
    }

    /// Ensure an account keyspace exists with every account migration
    /// (idempotent): create it when missing, then run the account
    /// migrations on it through the migration runner, which waits for
    /// schema agreement after each statement and records each one in the
    /// keyspace's ledger. CreateAccount calls it before it writes the
    /// `accounts` row, so a retried CreateAccount whose earlier call stopped
    /// before the row completes the keyspace the same way.
    pub(crate) async fn ensure_account_keyspace(&self, account_id: &str) -> OpResult<()> {
        let keyspace_name = self.account_keyspace(account_id);
        let failed = |e: &dyn std::fmt::Display| {
            tracing::error!("Failed to initialize account keyspace {keyspace_name}: {e}");
            OpError::Internal("Failed to initialize account storage".to_owned())
        };
        let Some(replication) = &self.replication else {
            return Err(failed(
                &"this store was opened without the deployment's replication",
            ));
        };
        let cql = format!(
            "CREATE KEYSPACE IF NOT EXISTS {keyspace_name} WITH replication = {replication}"
        );
        self.session
            .run(
                Stmt::Ddl,
                cql,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            )
            .await
            .map_err(|e| failed(&e))?;
        crate::migrations::migrate_account(
            self.session.clone(),
            &self.keyspace_prefix,
            &keyspace_name,
            &self.release,
        )
        .await
        .map_err(|e| failed(&e))?;
        Ok(())
    }

    /// Drop an account keyspace (idempotent).
    pub(crate) async fn drop_account_keyspace(&self, account_id: &str) -> OpResult<()> {
        let keyspace_name = self.account_keyspace(account_id);
        let cql = format!("DROP KEYSPACE IF EXISTS {keyspace_name}");

        self.session
            .run(
                Stmt::Ddl,
                cql,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            )
            .await
            .map_err(|e| {
                tracing::error!("Failed to drop account keyspace {}: {}", keyspace_name, e);
                OpError::Internal("Failed to drop account storage".to_owned())
            })?;

        Ok(())
    }

    /// Check if an account exists. Used to emulate foreign key checks.
    pub(crate) async fn account_exists(&self, account_id: &str) -> Result<bool, OpError> {
        let catalog_keyspace = self.catalog_keyspace();
        let query =
            format!("SELECT account_id FROM {catalog_keyspace}.accounts WHERE account_id = ?");

        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id),
            "account_exists",
        )
        .await?;

        Ok(!rows.is_empty())
    }

    /// [`Self::account_exists`] read at `LOCAL_QUORUM`, for the console's
    /// quorum reads: an account delete, committed at quorum, is seen.
    ///
    /// Before account deletes removed them, a deleted account's users stayed
    /// in the catalog; the console treats a user whose account is gone as
    /// absent.
    pub(crate) async fn account_exists_quorum(&self, account_id: &str) -> Result<bool, OpError> {
        let query = format!(
            "SELECT account_id FROM {}.accounts WHERE account_id = ?",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id),
            "account_exists_quorum",
        )
        .await?;
        Ok(!rows.is_empty())
    }

    /// Check if a user exists. Used to emulate foreign key checks.
    pub(crate) async fn user_exists(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Result<bool, OpError> {
        let catalog_keyspace = self.catalog_keyspace();
        let query = format!(
            "SELECT user_name FROM {catalog_keyspace}.iam_users WHERE account_id = ? AND user_name = ?"
        );

        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, user_name),
            "user_exists",
        )
        .await?;

        Ok(!rows.is_empty())
    }
}

// ── SettingsStore ──────────────────────────────────────────────────────

impl extenddb_storage::management_store::SettingsStore for CassandraCatalogStore {
    fn get_setting(&self, key: &str) -> BoxFuture<'_, OpResult<Option<String>>> {
        let key = key.to_string();
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        let at_all = key_row_at_all(&key, false, self.key_rows_at_all);
        Box::pin(async move {
            let query = format!("SELECT value FROM {catalog_keyspace}.settings WHERE key = ?");
            let values = query_values!(key.as_str());

            let row = if at_all {
                let rows: Vec<cdrs_tokio::types::rows::Row> =
                    crate::cassandra_util::rows_at::<OpError>(
                        &session,
                        &query,
                        Stmt::ReadAll,
                        values,
                        "get_setting",
                    )
                    .await
                    .map_err(|e| key_row_at_all_failed("get_setting", &key, e.message()))?;
                rows.into_iter().next()
            } else {
                crate::cassandra_util::query_optional(&session, &query, values, "get_setting")
                    .await?
            };

            if let Some(row) = row {
                let value: String =
                    crate::cassandra_util::get_column(&row, "value", "get_setting")?;
                Ok(Some(value))
            } else {
                Ok(None)
            }
        })
    }

    fn set_setting(&self, key: &str, value: &str) -> BoxFuture<'_, OpResult<()>> {
        let key = key.to_string();
        let value = value.to_string();
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        let at_all = key_row_at_all(&key, true, self.key_rows_at_all);
        Box::pin(async move {
            let query =
                format!("INSERT INTO {catalog_keyspace}.settings (key, value) VALUES (?, ?)");
            let values = query_values!(key.as_str(), value.as_str());

            if at_all {
                crate::cassandra_util::execute_at::<OpError>(
                    &session,
                    &query,
                    values,
                    Stmt::WriteAll,
                    "set_setting",
                )
                .await
                .map_err(|e| key_row_at_all_failed("set_setting", &key, e.message()))
            } else {
                crate::cassandra_util::execute(&session, &query, values, "set_setting").await
            }
        })
    }

    fn replace_setting(
        &self,
        key: &str,
        expected: &str,
        value: &str,
    ) -> BoxFuture<'_, OpResult<bool>> {
        let (key, expected, value) = (key.to_owned(), expected.to_owned(), value.to_owned());
        Box::pin(async move { self.replace_setting_impl(&key, &expected, &value).await })
    }

    fn list_settings(&self) -> BoxFuture<'_, OpResult<Vec<(String, String)>>> {
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            let query = format!("SELECT key, value FROM {catalog_keyspace}.settings");

            let rows = crate::cassandra_util::query_rows(
                &session,
                &query,
                query_values!(),
                "list_settings",
            )
            .await?;

            let mut settings = crate::cassandra_util::map_rows(
                rows,
                |row| {
                    use crate::cassandra_util::get_column;
                    Ok::<_, extenddb_storage::management_store::OpError>((
                        get_column::<String, _>(row, "key", "list_settings")?,
                        get_column::<String, _>(row, "value", "list_settings")?,
                    ))
                },
                "list_settings",
            )?;

            // Sort by key for consistency with PostgreSQL
            settings.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(settings)
        })
    }
}

// ── DiagnosticsStore ───────────────────────────────────────────────────

impl extenddb_storage::diagnostics::DiagnosticsStore for CassandraCatalogStore {
    fn count_tables(&self) -> BoxFuture<'_, extenddb_storage::diagnostics::DiagResult<i64>> {
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            let query = format!("SELECT COUNT(*) FROM {catalog_keyspace}.tables");
            let result = session
                .run(
                    Stmt::Read,
                    &query,
                    cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
                )
                .await
                .map_err(|e| {
                    extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
                })?;

            let body = result.response_body().map_err(|e| {
                extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
            })?;

            if let Some(rows) = body.into_rows()
                && let Some(row) = rows.first()
            {
                let count: i64 = row.get_r_by_name("count").map_err(|e| {
                    extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
                })?;
                return Ok(count);
            }

            Ok(0)
        })
    }

    fn count_indexes(&self) -> BoxFuture<'_, extenddb_storage::diagnostics::DiagResult<i64>> {
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            let query = format!("SELECT COUNT(*) FROM {catalog_keyspace}.indexes");
            let result = session
                .run(
                    Stmt::Read,
                    &query,
                    cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
                )
                .await
                .map_err(|e| {
                    extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
                })?;

            let body = result.response_body().map_err(|e| {
                extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
            })?;

            if let Some(rows) = body.into_rows()
                && let Some(row) = rows.first()
            {
                let count: i64 = row.get_r_by_name("count").map_err(|e| {
                    extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
                })?;
                return Ok(count);
            }

            Ok(0)
        })
    }

    fn test_data_database_connection(
        &self,
        _key: &extenddb_storage::server_components::KeySource,
    ) -> BoxFuture<'_, extenddb_storage::diagnostics::DiagResult<String>> {
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        let keyspace_prefix = self.keyspace_prefix.clone();
        Box::pin(async move {
            // For Cassandra, we test connection to account keyspaces
            // Get a sample account keyspace name from accounts table
            let query = format!("SELECT account_id FROM {catalog_keyspace}.accounts LIMIT 1");
            let result = session
                .run(
                    Stmt::Read,
                    &query,
                    cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
                )
                .await
                .map_err(|e| {
                    extenddb_storage::diagnostics::DiagError::QueryFailed(format!(
                        "Failed to query accounts: {e}"
                    ))
                })?;

            let body = result.response_body().map_err(|e| {
                extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
            })?;

            if let Some(rows) = body.into_rows()
                && let Some(row) = rows.first()
            {
                let account_id: String = row.get_r_by_name("account_id").map_err(|e| {
                    extenddb_storage::diagnostics::DiagError::QueryFailed(e.to_string())
                })?;

                // Test connection to account keyspace by querying schema_history
                let account_keyspace = format!("{keyspace_prefix}_account_{account_id}");
                let test_query = format!("SELECT COUNT(*) FROM {account_keyspace}.schema_history");

                session
                    .run(
                        Stmt::Read,
                        &test_query,
                        cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
                    )
                    .await
                    .map_err(|e| {
                        extenddb_storage::diagnostics::DiagError::ConnectionFailed(format!(
                            "Failed to query account keyspace {account_keyspace}: {e}"
                        ))
                    })?;

                return Ok(account_keyspace);
            }

            // No accounts exist yet - that's okay, just return a message
            Ok("No account keyspaces exist yet".to_string())
        })
    }
}

// ── Stub implementations for remaining catalog traits ──────────────────

use extenddb_storage::management_store::{MetricsStore, RateLimitStore};

impl RateLimitStore for CassandraCatalogStore {
    fn count_principal_failures(
        &self,
        principal: &str,
        source_ip: &str,
        window_seconds: i64,
    ) -> BoxFuture<'_, OpResult<i64>> {
        let principal =
            extenddb_storage::login_principal::stored_principal(self.keys.as_deref(), principal);
        let source_ip = source_ip.to_owned();
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            let cutoff = chrono::Utc::now() - chrono::Duration::seconds(window_seconds);
            let cutoff_ms = cutoff.timestamp_millis();
            // One partition, filtered by the source.
            let query = format!(
                "SELECT COUNT(*) FROM {catalog_keyspace}.login_attempts_by_principal \
                 WHERE principal = ? AND attempted_at > ? AND source_ip = ? ALLOW FILTERING"
            );
            let result = session
                .run(
                    Stmt::Read,
                    &query,
                    cdrs_tokio::query_values!(principal.as_str(), cutoff_ms, source_ip.as_str()),
                )
                .await
                .map_err(|e| {
                    tracing::error!("count_principal_failures: {e}");
                    OpError::Internal("Database error".to_owned())
                })?;
            let count: i64 = result
                .response_body()
                .map_err(|e| OpError::Internal(e.to_string()))?
                .into_rows()
                .and_then(|mut rows| rows.pop())
                .and_then(|row| row.get_r_by_name("count").ok())
                .unwrap_or(0);
            Ok(count)
        })
    }

    fn count_ip_failures(
        &self,
        source_ip: &str,
        window_seconds: i64,
    ) -> BoxFuture<'_, OpResult<i64>> {
        let source_ip = source_ip.to_owned();
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            let cutoff = chrono::Utc::now() - chrono::Duration::seconds(window_seconds);
            let cutoff_ms = cutoff.timestamp_millis();
            // One partition. A read of the whole table, as the count of
            // login_attempts was, runs under the node's range read timeout
            // and timed out on a loaded node (#696).
            let query = format!(
                "SELECT COUNT(*) FROM {catalog_keyspace}.login_attempts_by_source \
                 WHERE source_ip = ? AND attempted_at > ?"
            );
            let result = session
                .run(
                    Stmt::Read,
                    &query,
                    cdrs_tokio::query_values!(source_ip.as_str(), cutoff_ms),
                )
                .await
                .map_err(|e| {
                    tracing::error!("count_ip_failures: {e}");
                    OpError::Internal("Database error".to_owned())
                })?;
            let count: i64 = result
                .response_body()
                .map_err(|e| OpError::Internal(e.to_string()))?
                .into_rows()
                .and_then(|mut rows| rows.pop())
                .and_then(|row| row.get_r_by_name("count").ok())
                .unwrap_or(0);
            Ok(count)
        })
    }

    fn record_failed_login(&self, principal: &str, source_ip: Option<&str>) -> BoxFuture<'_, ()> {
        let principal =
            extenddb_storage::login_principal::stored_principal(self.keys.as_deref(), principal);
        let source_ip = source_ip.map(str::to_owned);
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            // The two rows of a failure share their key: its millisecond and
            // a random id, so failures in one millisecond stay apart (#2089),
            // and the delete of a principal finds its rows of the source table.
            let now_ms = chrono::Utc::now().timestamp_millis();
            let attempt_id = uuid::Uuid::new_v4();
            let id = || cdrs_tokio::types::value::Bytes::new(attempt_id.as_bytes().to_vec());
            let mut batch = crate::cassandra_util::batch().add_query(
                format!(
                    "INSERT INTO {catalog_keyspace}.login_attempts_by_principal \
                     (principal, attempted_at, attempt_id, source_ip) VALUES (?, ?, ?, ?)"
                ),
                cdrs_tokio::query_values!(principal.as_str(), now_ms, id(), source_ip.as_deref()),
            );
            if let Some(source) = source_ip.as_deref() {
                batch = batch.add_query(
                    format!(
                        "INSERT INTO {catalog_keyspace}.login_attempts_by_source \
                         (source_ip, attempted_at, attempt_id, principal) VALUES (?, ?, ?, ?)"
                    ),
                    cdrs_tokio::query_values!(source, now_ms, id(), principal.as_str()),
                );
            }
            let recorded = match batch.build() {
                Ok(batch) => session.run_batch(batch).await.map(drop),
                Err(e) => Err(e),
            };
            if let Err(e) = recorded {
                tracing::error!("record_failed_login: {e}");
            }
        })
    }

    fn cleanup_old_attempts(&self, max_age_seconds: i64) -> BoxFuture<'_, ()> {
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            let cutoff = chrono::Utc::now() - chrono::Duration::seconds(max_age_seconds);
            let cutoff_ms = cutoff.timestamp_millis();
            // Cassandra deletes a range of rows within one partition only, so
            // the partition keys of each table are read first.
            for (table, key) in [
                ("login_attempts_by_principal", "principal"),
                ("login_attempts_by_source", "source_ip"),
            ] {
                let context = format!("cleanup_old_attempts {table}");
                let Ok(rows) = crate::cassandra_util::query_rows::<OpError>(
                    &session,
                    &format!("SELECT DISTINCT {key} FROM {catalog_keyspace}.{table}"),
                    cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
                    &context,
                )
                .await
                else {
                    continue;
                };
                let delete = format!(
                    "DELETE FROM {catalog_keyspace}.{table} WHERE {key} = ? AND attempted_at < ?"
                );
                for row in rows {
                    let Ok(partition): Result<String, _> = row.get_r_by_name(key) else {
                        continue;
                    };
                    // execute logs the error without the partition key.
                    let _ = crate::cassandra_util::execute::<OpError>(
                        &session,
                        &delete,
                        cdrs_tokio::query_values!(partition.as_str(), cutoff_ms),
                        &context,
                    )
                    .await;
                }
            }
        })
    }
}

use extenddb_storage::management_store::MetricsRow;

/// `account_metrics`: migration 10 replaced `metrics` with it.
impl MetricsStore for CassandraCatalogStore {
    fn insert_metrics(&self, rows: &[MetricsRow]) -> BoxFuture<'_, OpResult<()>> {
        let rows = rows.to_vec();
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        let ttl = self.metrics_ttl_seconds;
        Box::pin(async move {
            let query = format!(
                "INSERT INTO {catalog_keyspace}.account_metrics \
                 (bucket, account_id, metric, table_name, index_name, operation, \
                  sum, count, min, max) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL {ttl}"
            );
            for row in &rows {
                #[allow(clippy::cast_possible_truncation)]
                let bucket_ms = (row.bucket.unix_timestamp_nanos() / 1_000_000) as i64;
                if let Err(e) = session
                    .run(
                        Stmt::Write,
                        &query,
                        cdrs_tokio::query_values!(
                            bucket_ms,
                            row.account_id.as_deref().unwrap_or(""),
                            row.metric.as_str(),
                            row.table_name.as_deref().unwrap_or(""),
                            row.index_name.as_deref().unwrap_or(""),
                            row.operation.as_deref().unwrap_or(""),
                            row.sum,
                            row.count,
                            row.min,
                            row.max
                        ),
                    )
                    .await
                {
                    tracing::warn!("Failed to insert metrics row: {e}");
                }
            }
            Ok(())
        })
    }

    fn query_metrics(
        &self,
        start: time::OffsetDateTime,
        end: time::OffsetDateTime,
        filter: &extenddb_storage::management_store::MetricsFilter,
    ) -> BoxFuture<'_, OpResult<Vec<MetricsRow>>> {
        let account_id = filter.account_id().map(str::to_owned);
        let table_name = filter.table_name().map(str::to_owned);
        let metric = filter.metric().map(str::to_owned);
        let session = self.session.clone();
        let catalog_keyspace = self.catalog_keyspace();
        Box::pin(async move {
            #[allow(clippy::cast_possible_truncation)]
            let start_ms = (start.unix_timestamp_nanos() / 1_000_000) as i64;
            #[allow(clippy::cast_possible_truncation)]
            let end_ms = (end.unix_timestamp_nanos() / 1_000_000) as i64;

            // bucket is part of the composite partition key so a range scan
            // requires ALLOW FILTERING; the time window keeps the result bounded.
            let query = format!(
                "SELECT bucket, account_id, metric, table_name, index_name, operation, \
                 sum, count, min, max \
                 FROM {catalog_keyspace}.account_metrics \
                 WHERE bucket >= ? AND bucket <= ? ALLOW FILTERING"
            );
            let result = session
                .run(
                    Stmt::Read,
                    &query,
                    cdrs_tokio::query_values!(start_ms, end_ms),
                )
                .await
                .map_err(|e| {
                    tracing::warn!("query_metrics: {e}");
                    OpError::Internal("Database error".to_owned())
                })?;

            let rows = result
                .response_body()
                .map_err(|e| OpError::Internal(e.to_string()))?
                .into_rows()
                .unwrap_or_default();

            let present = |s: String| (!s.is_empty()).then_some(s);
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                use crate::cassandra_util::get_column;
                let bucket_ms: i64 = get_column(&row, "bucket", "query_metrics")?;
                let bucket = time::OffsetDateTime::from_unix_timestamp(bucket_ms / 1000)
                    .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
                let account: String = get_column(&row, "account_id", "query_metrics")?;
                let metric_val: String = get_column(&row, "metric", "query_metrics")?;
                let tn: String = get_column(&row, "table_name", "query_metrics")?;
                let idx: String = get_column(&row, "index_name", "query_metrics")?;
                let op: String = get_column(&row, "operation", "query_metrics")?;

                if account_id.as_deref().is_some_and(|f| f != account) {
                    continue;
                }
                if table_name.as_deref().is_some_and(|f| f != tn) {
                    continue;
                }
                if metric.as_deref().is_some_and(|f| f != metric_val) {
                    continue;
                }

                out.push(MetricsRow {
                    bucket,
                    account_id: present(account),
                    metric: metric_val,
                    table_name: present(tn),
                    index_name: present(idx),
                    operation: present(op),
                    sum: get_column(&row, "sum", "query_metrics")?,
                    count: get_column(&row, "count", "query_metrics")?,
                    min: get_column(&row, "min", "query_metrics")?,
                    max: get_column(&row, "max", "query_metrics")?,
                });
            }
            out.sort_by_key(|r| r.bucket);
            Ok(out)
        })
    }

    /// No-op: Cassandra native TTL (set on insert) handles metrics expiry.
    fn prune_metrics(&self, _retention: std::time::Duration) -> BoxFuture<'_, OpResult<()>> {
        Box::pin(async move { Ok(()) })
    }
}

impl extenddb_storage::CatalogStore for CassandraCatalogStore {
    fn secret_keys(&self) -> Option<&SecretKeys> {
        self.keys.as_deref()
    }
}
