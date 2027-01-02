// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PostgreSQL` storage backend for extenddb.
//!
//! Implements the `TableEngine` and `DataEngine` traits from `extenddb-storage`
//! using `PostgreSQL` via `sqlx`. All SQL uses parameterized queries exclusively
//! — no dynamic SQL, except for per-DynamoDB-table DDL where table names are
//! validated at the engine layer.

mod admin_store;
mod authorization_store;
mod backup_catalog;
mod backup_engine;
mod bootstrapper;
mod catalog_json;
mod catalog_store;
pub mod config;
mod connect_options;
#[cfg(test)]
mod connect_options_sites_tests;
mod create_table;
mod credential_store;
mod data;
mod delete_table;
pub(crate) mod gsi_queue;
mod management_store;
mod metadata_engine;
pub mod migrations;
mod operations;
mod password_hash_store;
mod pg_util;
mod redact;
mod restore_engine;
#[cfg(test)]
#[path = "../../config/src/sample_toml_support.rs"]
mod sample_toml_support;
#[cfg(test)]
mod sample_toml_tests;
mod snapshot_engine;
#[doc(hidden)]
pub use snapshot_engine::{
    MIN_NEXT_PAGE_ROWS, MIN_PAGE_ROWS, SNAPSHOT_SLOT_BOUND, map_fetch_error, page_sql_for,
};
mod stream_at_timestamp;
mod stream_engine;
mod stream_lifecycle;
#[doc(hidden)]
pub mod stream_records_sql;
mod table_engine;
mod table_helpers;
mod ttl_worker;
mod unread_parameters;
mod update_table;
mod vector;
mod vector_search;
mod vector_search_band;
mod vector_search_scan;
mod warm_throughput;
mod worker_store;
mod workers;

#[doc(hidden)]
pub use backup_catalog::{
    REWRITE_ATTEMPTS, REWRITE_BATCH, REWRITE_LOCK_TIMEOUT, REWRITE_STATEMENT_TIMEOUT,
};
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use backup_engine::claim_session_settings;
/// Pause the legacy reader's item stream after its AVAILABLE re-check.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use backup_engine::legacy_items_pause;
#[doc(hidden)]
pub use backup_engine::{CLAIM_KEEPALIVES, RESTORE_LOCK_SEED};
pub use bootstrapper::PostgresBootstrapper;
pub use catalog_store::PostgresCatalogStore;
pub use config::PostgresStorageConfig;
pub use config::parse_connection_string;
pub use credential_store::DbCredentialStore;
/// Hold a `catalog-check` comparison between its first catalog read and its
/// second listing of the data relations.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use data::catalog_check::test_pause::{
    CatalogCheckPause, CatalogCheckPoint, arm_catalog_check_pause,
};
/// GSI builds one engine runs at once, so a test can start one more than that.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use data::gsi_build::GSI_BUILD_SLOTS;
/// Hold a table's GSI builds at their entry or after a number of backfill pages,
/// so a test can act while a build is under way.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use data::gsi_build::hold_gsi_backfill_for_tests;
/// Finish GSI builds left `CREATING`, once. The server runs it from a background
/// worker; exported for its test.
pub use data::gsi_build::reconcile_creating_gsis;
/// Make writes pause at a chosen point, so a test can produce a write that missed
/// a GSI created in between. Hidden because no deployment path calls it.
#[doc(hidden)]
pub use data::gsi_build::{PauseWrites, pause_writes_for_tests};
/// Apply one queued vector row from its own context.
///
/// Reachable so an integration test can drive the classification the propagation
/// worker performs, and hidden because starting or running a deployment never calls
/// it, unlike the two recovery entry points above.
#[doc(hidden)]
pub use data::vector_index::apply_claimed_vector_row;
/// Try to take ownership of one vector index's build.
///
/// Reachable so an integration test can assert that ownership is held in a session
/// of its own and given back when the owner is dropped, which is only observable
/// from a second session. Hidden for the same reason as the row applier: no
/// deployment path calls it.
#[doc(hidden)]
pub use data::vector_index::build_ownership;
/// Flip one vector index to ACTIVE the way a finished build does. Reachable so a
/// test can drive completion against a catalog row that is already gone, and
/// hidden for the same reason as the two entry points above.
#[doc(hidden)]
pub use data::vector_index::mark_vector_index_active;
/// Rebuild vector index builds whose heartbeat has gone stale. The runtime half of
/// the same repair, exported for the same reason and for its test.
pub use data::vector_index::rebuild_stuck_vector_indexes;
/// Rebuild vector indexes a crash left mid-build. A startup step, exported because
/// it is part of bringing a deployment up rather than an internal detail.
pub use data::vector_index::reconcile_incomplete_vector_indexes;
/// The relation names a table's storage uses, for tests that pin what a drop
/// removes; the crate owns the format (`data/mod.rs`).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use data::{data_table_name, index_table_name, vector_table_name};
/// Hold a `DeleteTable` between its in-use probe and its drops, or (separate
/// data database) between its catalog commit and its data commit, or after
/// its data commit; and shorten the bound on the drop retried after a failed
/// data commit.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use delete_table::test_pause::{
    DataDropRetryBound, DeleteTablePause, DeleteTablePoint, arm_delete_table_pause,
    arm_delete_table_pause_at, shorten_data_drop_retry_bound_for_tests,
};
/// Every migration, as `extenddb migrate --yes` applies them, for the test
/// harnesses in `tests/` so they do not carry their own copy of the lists.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use migrations::apply_all_migrations;
/// Pause `sweep_restore_progress` between its two reads, so a test can
/// commit a registration and a progress row in between.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use restore_engine::sweep_pause;

/// The `PostgreSQL` storage backend.
///
/// A thin `main` installs it before dispatching any subcommand:
///
/// ```ignore
/// extenddb_storage::set_backend(extenddb_storage_postgres::backend())?;
/// ```
pub fn backend() -> extenddb_storage::Backend {
    extenddb_storage::Backend {
        name: "postgres",
        bootstrapper: |config_path, cli_args| {
            Box::pin(async move {
                let store = PostgresBootstrapper::from_config(&config_path, &cli_args).await?;
                Ok(Box::new(store) as Box<dyn extenddb_storage::bootstrapper::Bootstrapper>)
            })
        },
        operations: &operations::PostgresOperationsEngine,
        storage_config: |table| {
            let config: PostgresStorageConfig =
                extenddb_storage::config::parse_table(table, "postgres")?;
            // Every command loads its configuration here; the driver's own
            // warning about these parameters is not logged (it prints values).
            unread_parameters::warn_once(&config.connection_string, unread_parameters::CONFIGURED);
            Ok(Box::new(config) as Box<dyn extenddb_storage::config::StorageConfig>)
        },
        settings_store: |connection_string| {
            let connection_string = connection_string.to_string();
            Box::pin(async move {
                use extenddb_storage::settings_store::SettingsStoreError;
                let options = connect_options::parse(&connection_string).map_err(|e| {
                    SettingsStoreError::ConnectionFailed(connect_options::not_a_url(e))
                })?;
                let pool = pool_options()
                    .connect_with(options)
                    .await
                    .map_err(|e| SettingsStoreError::ConnectionFailed(e.to_string()))?;
                Ok(Box::new(PostgresCatalogStore::new(pool))
                    as Box<
                        dyn extenddb_storage::management_store::SettingsStore,
                    >)
            })
        },
        management_store: |connection_string| {
            let connection_string = connection_string.to_string();
            Box::pin(async move {
                use extenddb_storage::management_store_factory::ManagementStoreError;
                let options = connect_options::parse(&connection_string).map_err(|e| {
                    ManagementStoreError::ConnectionFailed(connect_options::not_a_url(e))
                })?;
                let pool = pool_options()
                    .connect_with(options)
                    .await
                    .map_err(|e| ManagementStoreError::ConnectionFailed(e.to_string()))?;
                Ok(Box::new(PostgresCatalogStore::new(pool))
                    as Box<
                        dyn extenddb_storage::management_store::ManagementStore,
                    >)
            })
        },
        diagnostics_store: |connection_string| {
            let connection_string = connection_string.to_string();
            Box::pin(async move {
                use extenddb_storage::diagnostics_store::DiagnosticsStoreError;
                // Statement logging is off, as on the store's data pool, so a
                // catalog read that waits on a lock does not print a
                // slow-statement line in the middle of the command's report.
                let options = connect_options::parse(&connection_string).map_err(|e| {
                    DiagnosticsStoreError::ConnectionFailed(connect_options::not_a_url(e))
                })?;
                let options = sqlx::ConnectOptions::disable_statement_logging(options);
                let pool = sqlx::PgPool::connect_with(options)
                    .await
                    .map_err(|e| DiagnosticsStoreError::ConnectionFailed(e.to_string()))?;
                Ok(Box::new(PostgresCatalogStore::new(pool))
                    as Box<dyn extenddb_storage::diagnostics::DiagnosticsStore>)
            })
        },
        server_components: server_components_factory,
        catalog_migrations: &migrations::PostgresCatalogMigrations,
    }
}

use std::sync::Arc;

use extenddb_storage::error::StorageError;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

/// Options for a pool of this backend: each connection runs
/// [`pin_read_committed`] before the pool hands it out.
pub(crate) fn pool_options() -> PgPoolOptions {
    PgPoolOptions::new().after_connect(|conn, _meta| Box::pin(pin_read_committed(conn)))
}

/// Set the session's `default_transaction_isolation` to `read committed`,
/// over the level the server, the database, the role or the connection
/// string sets.
///
/// The backend's statements are written for READ COMMITTED, where each
/// statement reads the rows committed before it starts: a put that lost a
/// create race reads the winner's row, and a statement that waited for a row
/// lock goes on with the row its holder committed. Under REPEATABLE READ or
/// SERIALIZABLE a transaction reads the snapshot of its first statement, and
/// those statements fail with a serialization error (SQLSTATE 40001). A
/// transaction that needs one snapshot names its level in `BEGIN`, which
/// overrides this default.
///
/// Behind a pooler in transaction mode, see "Transaction isolation" in
/// `docs/manuals/11-deployment-guide.md`.
pub(crate) async fn pin_read_committed(conn: &mut sqlx::PgConnection) -> Result<(), sqlx::Error> {
    sqlx::Executor::execute(conn, "SET default_transaction_isolation = 'read committed'")
        .await
        .map(drop)
}

/// Minimum number of connections allowed per pool.
///
/// Each `DynamoDB` request triggers an auth/authz query fanout against the
/// catalog pool. Pools smaller than this floor starve under concurrent load.
/// Configured values below the floor are clamped at startup with a warning.
const MIN_POOL_SIZE: u32 = 10;

/// `PostgreSQL` storage backend configuration.
pub struct PostgresConfig {
    pub connection_string: String,
    pub pool_size: u32,
    /// Maximum item size in bytes for post-update validation.
    pub max_item_size_bytes: usize,
}

/// `PostgreSQL` storage backend.
///
/// The engine no longer stores a single `account_id`. Instead, `account_id`
/// is passed per-request through the storage trait methods, enabling
/// multi-account isolation (Phase 12f).
///
/// Uses two connection pools: `pool` for catalog metadata (tables, indexes,
/// settings, accounts, IAM) and `data_pool` for per-DynamoDB-table data
/// (`_ddb_*` tables, GSI tables). This separation allows the catalog and
/// data to live in different `PostgreSQL` databases (Bug 1, P54).
/// Default GSI propagation delay (milliseconds) when the
/// `index_propagation_delay_ms` setting is absent, as it is on a catalog the
/// migrations created (releases before 0.1.15 seeded 10). The single definition
/// used by both the live read on the write path and the background refresh
/// worker.
///
/// 0 applies index rows in the write. The service shows a new item in an index
/// read sent right after the write for most writes, and no positive delay comes
/// close: the queue worker's wake alone takes longer than a client's next call.
pub(crate) const DEFAULT_INDEX_PROPAGATION_DELAY_MS: u64 = 0;

/// Control-plane delay (seconds) when the `control_plane_delay_seconds`
/// setting is absent: how long CreateTable and DeleteTable keep a table
/// CREATING or DELETING. CreateTable, DeleteTable, the control-plane worker
/// and the console's default all read it.
pub const DEFAULT_CONTROL_PLANE_DELAY_SECONDS: f64 = 0.25;

/// Read the propagation-delay setting, preferring the canonical key and falling back
/// to the pre-rename one.
///
/// A catalog created before the rename holds the operator's value under the old name,
/// and no catalog migration rewrites that row yet, though one could. Reading past it
/// would silently reset a
/// configured delay to the default; since 0 means synchronous, the silent change would
/// be from strict to eventually consistent. `ORDER BY ... DESC` makes the preference
/// deterministic when both rows exist.
pub(crate) const INDEX_PROPAGATION_DELAY_QUERY: &str = "SELECT value FROM settings \
     WHERE key IN ('index_propagation_delay_ms', 'gsi_propagation_delay_ms') \
     ORDER BY key = 'index_propagation_delay_ms' DESC LIMIT 1";

/// Cloning is cheap and shares the pools and caches: a clone is another
/// handle on the same engine. RestoreTableFromBackup hands one to the detached
/// task that copies the backup's items, so the copy does not borrow from the
/// request.
#[derive(Clone)]
pub struct PostgresEngine {
    pub(crate) pool: PgPool,
    /// Connection pool for the data database where `_ddb_*` tables live.
    pub(crate) data_pool: PgPool,
    pub(crate) region: String,
    pub(crate) max_item_size_bytes: usize,
    /// F-3: Wakes the control plane poller when a table enters CREATING or
    /// DELETING state, so transitions are processed without polling delay.
    pub(crate) control_plane_notify: Arc<tokio::sync::Notify>,
    /// D-4: Async GSI update queue. `None` until `start_gsi_workers()` is called.
    pub(crate) gsi_queue: Option<Arc<gsi_queue::GsiQueue>>,
    /// P119: Cached GSI default propagation delay (milliseconds). Refreshed by
    /// the background poller every 30s and re-warmed by `index_propagation_delay`.
    /// This is only a fallback for when the live read fails; the write path
    /// reads the setting live so a runtime change applies to the next write.
    pub index_propagation_delay_cache: Arc<std::sync::atomic::AtomicU64>,
    /// Whether the data database has the pgvector extension, probed once at
    /// construction.
    ///
    /// Vector indexes live in `vector(N)` columns, a type pgvector defines, so
    /// the capability is a property of the server rather than of this build.
    /// Cached rather than probed per request: a control-plane feature does not
    /// justify a round trip on every call, and the cost of caching is that
    /// installing pgvector on a live server needs an ExtendDB restart to be
    /// noticed. `DataEngine::as_vector_search` stays at its `None` default until
    /// the search path exists, so this backend still refuses vector operations
    /// over the wire; the flag is what that decision will read.
    pub(crate) vector_capable: bool,
    /// The serving registration a server holds for its life, so `migrate
    /// --yes` refuses while it serves, and takes again after the database
    /// ended its session. `None` outside a server.
    pub(crate) serving: Option<Arc<migrations::ServerRegistration>>,
    /// Bounds how many table snapshots may be open at once (one permit from
    /// the open until the stream's transaction ends): half the pool
    /// ([`snapshot_slot_count`]) on either layout.
    ///
    /// On one shared database an open and its stream use one connection and
    /// one transaction for catalog and data, so the permits cap snapshots at
    /// half the pool's connections and no open ever waits for a second
    /// connection while holding one. With a separate data database an open
    /// holds a catalog connection (the barrier) while it takes a data
    /// connection, and the stream keeps the data connection; the permits cap
    /// barriers at half the catalog pool and streams at half the data pool,
    /// and the catalog-then-data order every path follows cannot form a
    /// cycle.
    ///
    /// What the permits do not prevent: request load alone exhausting a pool
    /// (an open then waits for its connection up to the acquire timeout like
    /// any request), and restores, which hold no snapshot slot (their bound
    /// is the engine's `max_concurrent_jobs`, which the pool is raised to
    /// twice plus ten), so snapshots and restores together can hold the
    /// whole pool. On the separate layout requests that block on
    /// the `tables` row an open holds `FOR SHARE` (`UpdateTable`,
    /// `DeleteTable` of that table) hold catalog connections while they
    /// wait; the open needs only a data connection by then, so they delay it
    /// no further.
    pub(crate) snapshot_open_slots: Arc<tokio::sync::Semaphore>,
    /// The permits `snapshot_open_slots` was built with, for the refusal
    /// that names the bound.
    pub(crate) snapshot_slot_limit: usize,
    /// One permit per GSI build that may run at once (`GSI_BUILD_SLOTS` in
    /// `data::gsi_build`), taken by `UpdateTable`'s build task and by the
    /// recovery sweep. Shared by clones.
    pub(crate) gsi_build_slots: Arc<tokio::sync::Semaphore>,
    /// Whether `data_pool` is the catalog pool (no separate data database).
    /// The snapshot open uses one transaction on that layout, and
    /// `DeleteTable` runs its in-use probe and its synchronous drop on the
    /// connection it holds rather than taking a second from the same pool.
    pub(crate) shared_data_pool: bool,
    /// Drop attempts the control plane has made (`control_plane_pass`), a
    /// `DELETING` table its probe found held and skipped counted as one, for
    /// tests that count them. Shared by clones.
    #[cfg(feature = "test-hooks")]
    pub(crate) drop_attempts: Arc<std::sync::atomic::AtomicU64>,
}

/// Table snapshots one engine may hold open at once: half the pool (at least
/// five, since the pool is at least `MIN_POOL_SIZE`). Each open snapshot
/// holds one connection of the pool its items come from (on one shared
/// database, the one pool), so open snapshots leave at least half of it to
/// requests; see `PostgresEngine::snapshot_open_slots` for what that does and
/// does not prevent on each layout.
fn snapshot_slot_count(pool_size: u32) -> usize {
    usize::try_from((pool_size / 2).max(1)).unwrap_or(usize::MAX)
}

/// Stops the poller started by
/// [`PostgresEngine::spawn_control_plane_poller_for_tests`] when dropped.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub struct ControlPlanePollerGuard {
    token: extenddb_storage::CancellationToken,
    handle: tokio::task::JoinHandle<()>,
}

#[cfg(feature = "test-hooks")]
impl Drop for ControlPlanePollerGuard {
    fn drop(&mut self) {
        self.token.cancel();
        self.handle.abort();
    }
}

/// Where [`PostgresEngine::open`] finds the data database's connection
/// string.
pub(crate) enum DataConnection<'a> {
    /// The catalog's `data_database_connection_string` row, as stored: a
    /// catalog without a key ring keeps it in plaintext.
    Row,
    /// The string the server's registration opened, or `None` when the
    /// catalog has no such row.
    Opened(Option<&'a str>),
}

impl PostgresEngine {
    pub async fn new(config: &PostgresConfig, region: &str) -> Result<Self, StorageError> {
        Self::open(config, region, DataConnection::Row).await
    }

    /// [`PostgresEngine::new`] with the data database's connection string
    /// taken from `data_connection`. Without a string the catalog pool
    /// serves the data too.
    pub(crate) async fn open(
        config: &PostgresConfig,
        region: &str,
        data_connection: DataConnection<'_>,
    ) -> Result<Self, StorageError> {
        // Enforce a minimum of 10 connections per pool. Smaller values starve
        // the auth/authz query fanout under concurrent load. If the configured
        // value is below the floor, log a warning and clamp.
        let pool_size = if config.pool_size < MIN_POOL_SIZE {
            tracing::warn!(
                "storage.postgres.pool_size = {} is below the minimum of {}; clamping to {}",
                config.pool_size,
                MIN_POOL_SIZE,
                MIN_POOL_SIZE
            );
            MIN_POOL_SIZE
        } else {
            config.pool_size
        };

        // P79/P6: Set min_connections to avoid cold-start latency on first requests.
        let min_conns = pool_size.min(2);
        let options = connect_options::parse(&config.connection_string)
            .map_err(|e| StorageError::Connection(connect_options::not_a_url(e)))?;
        let pool = pool_options()
            .max_connections(pool_size)
            .min_connections(min_conns)
            .test_before_acquire(false)
            .max_lifetime(std::time::Duration::from_secs(1800))
            .connect_with(options)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        // P54 Bug 1: Read data database connection string from catalog settings.
        // Falls back to the catalog pool if no separate data database is configured.
        let row = match data_connection {
            DataConnection::Row => sqlx::query_as::<_, (String,)>(
                "SELECT value FROM settings WHERE key = 'data_database_connection_string'",
            )
            .fetch_optional(&pool)
            .await
            .ok()
            .flatten()
            .map(|(value,)| zeroize::Zeroizing::new(value)),
            DataConnection::Opened(value) => value.map(|v| zeroize::Zeroizing::new(v.to_owned())),
        };
        let mut shared_data_pool = false;
        if let Some(data_conn) = row.as_deref() {
            unread_parameters::warn_once(data_conn, unread_parameters::STORED_DATA);
        }
        let data_pool = match row.as_deref() {
            Some(data_conn) if !data_conn.is_empty() => {
                let failed = |e: &dyn std::fmt::Display| {
                    StorageError::Connection(format!("data database connection failed: {e}"))
                };
                let options = connect_options::parse(data_conn)
                    .map_err(|e| failed(&connect_options::not_a_url(e)))?;
                pool_options()
                    .max_connections(pool_size)
                    .min_connections(min_conns)
                    .test_before_acquire(false)
                    .max_lifetime(std::time::Duration::from_secs(1800))
                    .connect_with(options)
                    .await
                    .map_err(|e| failed(&e))?
            }
            _ => {
                shared_data_pool = true;
                pool.clone()
            }
        };

        // P119: Read initial GSI propagation delay from settings table.
        let initial_gsi_delay: u64 = sqlx::query_as::<_, (String,)>(INDEX_PROPAGATION_DELAY_QUERY)
            .fetch_optional(&pool)
            .await
            .ok()
            .flatten()
            .and_then(|(v,)| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_INDEX_PROPAGATION_DELAY_MS);

        // Probe the pgvector extension once, on the data database, where vector
        // data tables live. Logged at startup either way so an operator can see
        // which answer this process is serving without reading the catalog.
        let vector_version = vector::probe_vector_extension(&data_pool).await;
        let vector_capable = vector_version.is_some();
        match &vector_version {
            Some(version) => tracing::info!(
                "pgvector {version} detected on the data database; vector index storage available"
            ),
            None => tracing::info!(
                "pgvector not installed on the data database; vector indexes are not supported"
            ),
        }

        Ok(Self {
            pool,
            data_pool,
            region: region.to_owned(),
            max_item_size_bytes: config.max_item_size_bytes,
            control_plane_notify: Arc::new(tokio::sync::Notify::new()),
            gsi_queue: None,
            index_propagation_delay_cache: Arc::new(std::sync::atomic::AtomicU64::new(
                initial_gsi_delay,
            )),
            vector_capable,
            serving: None,
            snapshot_open_slots: Arc::new(tokio::sync::Semaphore::new(snapshot_slot_count(
                pool_size,
            ))),
            snapshot_slot_limit: snapshot_slot_count(pool_size),
            gsi_build_slots: Arc::new(tokio::sync::Semaphore::new(
                data::gsi_build::GSI_BUILD_SLOTS,
            )),
            shared_data_pool,
            #[cfg(feature = "test-hooks")]
            drop_attempts: Arc::default(),
        })
    }

    /// Start the async GSI worker tasks (D-4).
    ///
    /// Must be called after construction, before serving requests.
    /// Returns `&Self` for chaining.
    #[must_use]
    /// Current GSI propagation delay (ms); `0` means synchronous.
    ///
    /// Reads the `index_propagation_delay_ms` setting live from the catalog so an
    /// out-of-process change (`extenddb settings set`) applies to the next write
    /// rather than up to 30 s later when the poll worker refreshes the cache.
    /// Callers skip this entirely for tables with no secondary indexes, so a
    /// table that cannot propagate pays nothing.
    ///
    /// On a read error the cached value is used and the error is logged, so a
    /// degraded catalog serves a stale delay loudly rather than silently. On
    /// success the cache is re-warmed, keeping the fallback fresh.
    pub(crate) async fn index_propagation_delay(&self) -> u64 {
        use std::sync::atomic::Ordering;
        let live = sqlx::query_as::<_, (String,)>(INDEX_PROPAGATION_DELAY_QUERY)
            .fetch_optional(&self.pool)
            .await;
        match live {
            Ok(row) => {
                let ms = row
                    .and_then(|(v,)| v.parse::<u64>().ok())
                    .unwrap_or(DEFAULT_INDEX_PROPAGATION_DELAY_MS);
                self.index_propagation_delay_cache
                    .store(ms, Ordering::Relaxed);
                ms
            }
            Err(e) => {
                tracing::debug!("index_propagation_delay: live read failed, using cache: {e:?}");
                self.index_propagation_delay_cache.load(Ordering::Relaxed)
            }
        }
    }

    pub fn start_gsi_workers(mut self) -> Self {
        self.gsi_queue = Some(gsi_queue::GsiQueue::spawn(self.data_pool.clone()));
        self
    }

    /// Give this engine `slots` GSI build slots instead of `GSI_BUILD_SLOTS`, so
    /// a test can make builds wait for one. Call it before any build starts.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    #[must_use]
    pub fn with_gsi_build_slots_for_tests(mut self, slots: usize) -> Self {
        self.gsi_build_slots = Arc::new(tokio::sync::Semaphore::new(slots));
        self
    }

    /// Returns a handle to the control plane notify, for use by the
    /// background poller task (F-3).
    #[must_use]
    pub fn control_plane_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.control_plane_notify)
    }

    /// Run the control-plane poller `serve` runs (`spawn_workers`), on a
    /// clone of this engine with a settings store on its catalog pool, until
    /// the returned guard is dropped. For tests that need the production
    /// wake-up path rather than calling `process_control_plane_transitions`
    /// themselves.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    #[must_use]
    pub fn spawn_control_plane_poller_for_tests(&self) -> ControlPlanePollerGuard {
        self.spawn_control_plane_poller_with_active_poll_for_tests(workers::ACTIVE_POLL)
    }

    /// [`Self::spawn_control_plane_poller_for_tests`] with the active loop's
    /// retry interval set to `active_poll` instead of one second, so a test
    /// can tell a pass run by a wake from one run by the timer.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    #[must_use]
    pub fn spawn_control_plane_poller_with_active_poll_for_tests(
        &self,
        active_poll: std::time::Duration,
    ) -> ControlPlanePollerGuard {
        let token = extenddb_storage::CancellationToken::new();
        let handle = tokio::spawn(workers::poll_control_plane_transitions(
            Arc::new(self.clone()),
            self.control_plane_notify(),
            Arc::new(PostgresCatalogStore::new(self.pool.clone())),
            token.clone(),
            active_poll,
        ));
        ControlPlanePollerGuard { token, handle }
    }

    /// Run the startup recovery `serve` runs before it starts the poller
    /// (`server_components_factory`), on this engine.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn recover_control_plane_at_startup_for_tests(&self) {
        workers::recover_control_plane_at_startup(self).await;
    }

    /// Drop attempts this engine's control plane has made so far, a table
    /// its probe found held and skipped counted as one.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    #[must_use]
    pub fn control_plane_drop_attempts_for_tests(&self) -> u64 {
        self.drop_attempts
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Defense-in-depth: validate `account_id` before use in SQL identifiers.
    ///
    /// `account_id` is interpolated into SQL identifiers via `data_table_name()`.
    /// Called by all methods that use `data_table_name()` or `format!`-based DDL.
    /// Reject values that could break quoted identifiers.
    /// See `docs/adr/sql-injection-defense.md`.
    pub(crate) fn validate_account_id(account_id: &str) -> Result<(), StorageError> {
        if account_id.contains('"') || account_id.contains('\0') || !account_id.is_ascii() {
            return Err(StorageError::Internal(
                "account_id contains invalid characters for use in SQL identifiers".to_owned(),
            ));
        }
        Ok(())
    }

    /// Query the data database name from the catalog for the startup banner (REQ-LOG-001).
    ///
    /// Returns `"(not configured)"` if no data database has been registered.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Connection` if the query fails.
    pub async fn get_data_database_info(&self) -> Result<String, StorageError> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT value FROM settings WHERE key = 'data_database_name'")
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| StorageError::Connection(e.to_string()))?;

        Ok(row.map_or_else(|| "(not configured)".to_owned(), |(name,)| name))
    }

    /// Returns a reference to the data pool for use by background workers
    /// that operate on `_ddb_*` tables (e.g., TTL cleanup, table size refresh).
    #[must_use]
    pub fn data_pool(&self) -> &PgPool {
        &self.data_pool
    }

    /// Milliseconds to pause between vector backfill batches.
    ///
    /// Read live for the same reason the propagation delay is: a test sets it with
    /// `settings set` and needs it to apply to the next backfill rather than up to
    /// 30 s later. Zero when unset or unparseable, which is the production value,
    /// so a malformed setting cannot slow a real backfill down.
    pub(crate) async fn vector_backfill_batch_delay(&self) -> u64 {
        let live: Result<Option<(String,)>, _> =
            sqlx::query_as("SELECT value FROM settings WHERE key = $1")
                .bind(extenddb_core::settings_keys::VECTOR_BACKFILL_BATCH_DELAY_MS)
                .fetch_optional(&self.pool)
                .await;
        match live {
            Ok(row) => row.and_then(|(v,)| v.parse::<u64>().ok()).unwrap_or(0),
            Err(e) => {
                tracing::debug!("vector_backfill_batch_delay: live read failed, using 0: {e:?}");
                0
            }
        }
    }

    /// Minimum milliseconds an UpdateTable-created vector index stays `CREATING`
    /// before its `ACTIVE` flip. See
    /// [`extenddb_core::settings_keys::VECTOR_INDEX_MIN_CREATING_MS`] for why the
    /// hold exists; the SQLite backend applies the same floor. Defaults to 1000
    /// when unset or unparseable; zero disables it.
    pub(crate) async fn vector_index_min_creating_ms(&self) -> u64 {
        const DEFAULT_MS: u64 = 1_000;
        let live: Result<Option<(String,)>, _> =
            sqlx::query_as("SELECT value FROM settings WHERE key = $1")
                .bind(extenddb_core::settings_keys::VECTOR_INDEX_MIN_CREATING_MS)
                .fetch_optional(&self.pool)
                .await;
        match live {
            Ok(row) => row
                .and_then(|(v,)| v.parse::<u64>().ok())
                .unwrap_or(DEFAULT_MS),
            Err(e) => {
                tracing::debug!(
                    "vector_index_min_creating_ms: live read failed, using {DEFAULT_MS}: {e:?}"
                );
                DEFAULT_MS
            }
        }
    }

    /// How long a new vector index stays in the resource-allocation phase:
    /// `control_plane_delay_seconds`, or the `vector_allocation_phase_delay_ms`
    /// test lever when that is longer.
    ///
    /// Both are read live, for the same reason the batch delay is. Held inside
    /// the detached build task rather than in the request path, because the
    /// phase is only observable to a client after `UpdateTable` has returned.
    pub(crate) async fn vector_allocation_phase_delay(&self) -> std::time::Duration {
        let lever: Option<(String,)> = sqlx::query_as("SELECT value FROM settings WHERE key = $1")
            .bind(extenddb_core::settings_keys::VECTOR_ALLOCATION_PHASE_DELAY_MS)
            .fetch_optional(&self.pool)
            .await
            .unwrap_or_else(|e| {
                tracing::debug!("vector_allocation_phase_delay: live read failed, using 0: {e:?}");
                None
            });
        let control_plane = match self.pool.acquire().await {
            Ok(mut conn) => Self::control_plane_delay_secs(&mut conn).await.ok(),
            Err(_) => None,
        }
        .unwrap_or(DEFAULT_CONTROL_PLANE_DELAY_SECONDS);
        extenddb_storage::vector_lifecycle::allocation_phase(
            lever.as_ref().map(|(v,)| v.as_str()),
            control_plane,
        )
    }

    /// Whether the data database has pgvector, as probed at construction.
    ///
    /// Public so that a deployment check, and the tests that pin the
    /// fail-closed behaviour, can read the same answer the engine acts on.
    #[must_use]
    pub fn vector_capable(&self) -> bool {
        self.vector_capable
    }
}

// ============================================================================
// ServerComponents Factory Registration
// ============================================================================

use extenddb_auth::CredentialStore;
use extenddb_storage::hooks::{ServerRuntimeHooks, ServingRegistrar, WorkerContext};
use extenddb_storage::server_components::{BackendError, ServerComponents};

/// Backend-specific runtime hooks for `PostgreSQL`.
struct PostgresRuntimeHooks {
    engine: Arc<PostgresEngine>,
    control_plane_notify: Arc<tokio::sync::Notify>,
    index_propagation_delay_cache: Arc<std::sync::atomic::AtomicU64>,
    data_db_name: String,
}

#[async_trait::async_trait]
impl ServerRuntimeHooks for PostgresRuntimeHooks {
    async fn spawn_workers(&self, ctx: &WorkerContext) -> Vec<tokio::task::JoinHandle<()>> {
        // Backend-specific workers that need PostgreSQL internals. Each takes
        // the shutdown token and returns at its next tick after cancellation;
        // the handles are returned so `serve` can drain them.

        // 1. Control plane transitions poller
        let storage_for_poller = self.engine.clone();
        let cp_notify = self.control_plane_notify.clone();
        let catalog_store = ctx.catalog_store.clone();
        let token = ctx.shutdown.clone();
        let control_plane = tokio::spawn(async move {
            workers::poll_control_plane_transitions(
                storage_for_poller,
                cp_notify,
                catalog_store,
                token,
                workers::ACTIVE_POLL,
            )
            .await;
        });

        // 2. Table size refresh worker
        let storage_for_size = self.engine.clone();
        let token = ctx.shutdown.clone();
        let table_size = tokio::spawn(async move {
            workers::table_size_refresh_worker(storage_for_size, token).await
        });

        // 3. Stream record cleanup worker
        let storage_for_stream = self.engine.clone();
        let metrics = ctx.metrics.clone();
        let token = ctx.shutdown.clone();
        let stream_cleanup = tokio::spawn(async move {
            workers::stream_record_cleanup_worker(storage_for_stream, metrics, token).await;
        });

        // 3b. Stream record numbering worker
        let storage_for_numbering = self.engine.clone();
        let token = ctx.shutdown.clone();
        let stream_numbering = tokio::spawn(async move {
            workers::stream_record_numbering_worker(storage_for_numbering, token).await;
        });

        // 4. Idempotency token cleanup worker
        let storage_for_token = self.engine.clone();
        let metrics = ctx.metrics.clone();
        let token = ctx.shutdown.clone();
        let idempotency_cleanup = tokio::spawn(async move {
            workers::idempotency_token_cleanup_worker(storage_for_token, metrics, token).await;
        });

        // 5. TTL cleanup worker
        let storage_for_ttl = self.engine.clone();
        let metrics = ctx.metrics.clone();
        let token = ctx.shutdown.clone();
        let ttl = tokio::spawn(async move {
            ttl_worker::ttl_cleanup_worker(storage_for_ttl, metrics, token).await;
        });

        // 6. Stuck vector build sweep
        let storage_for_builds = self.engine.clone();
        let token = ctx.shutdown.clone();
        let vector_builds = tokio::spawn(async move {
            workers::vector_stuck_build_worker(storage_for_builds, token).await;
        });

        // 6b. GSI builds a crash left CREATING. Not a startup step: a rebuild
        // scans the table, and writes keep a CREATING index current meanwhile.
        let storage_for_gsi_builds = self.engine.clone();
        let token = ctx.shutdown.clone();
        let gsi_builds = tokio::spawn(async move {
            crate::data::gsi_build::recovery_worker(storage_for_gsi_builds, token).await;
        });

        // 7. Pool metrics worker - needs both catalog and data pools
        let catalog_pool = self.engine.pool.clone();
        let data_pool = self.engine.data_pool().clone();
        let metrics = ctx.metrics.clone();
        let token = ctx.shutdown.clone();
        let pool_metrics = tokio::spawn(async move {
            workers::pool_metrics_worker(catalog_pool, data_pool, metrics, token).await;
        });

        // 8. GSI delay poller
        let catalog_store_for_gsi = ctx.catalog_store.clone();
        let gsi_delay = self.index_propagation_delay_cache.clone();
        let token = ctx.shutdown.clone();
        let gsi_poller = tokio::spawn(async move {
            workers::poll_gsi_delay(catalog_store_for_gsi, gsi_delay, token).await;
        });

        vec![
            control_plane,
            table_size,
            stream_cleanup,
            stream_numbering,
            idempotency_cleanup,
            ttl,
            vector_builds,
            gsi_builds,
            pool_metrics,
            gsi_poller,
        ]
    }

    fn backend_info(&self) -> Option<String> {
        Some(format!("data_db={}", self.data_db_name))
    }

    /// The database can end the registration's session (a restart, a
    /// failover, `pg_terminate_backend`, a pooler that drops it), which
    /// frees the serving key; the server then registers again or stops.
    fn serving_registrar(&self) -> Option<Arc<dyn ServingRegistrar>> {
        self.engine
            .serving
            .clone()
            .map(|registration| registration as Arc<dyn ServingRegistrar>)
    }
}

/// A pool size raised to what `max_concurrent_jobs` jobs need, when it is
/// smaller (`pool_size_for_jobs`: twice the jobs plus ten, so a snapshot
/// bound of half the pool admits every job the permit allows; the job's
/// claim connection is outside the pool). A raise is logged at warn,
/// naming both numbers, as the clamp to [`MIN_POOL_SIZE`] is; a size at or
/// above the floor is returned as configured, and the minimum clamp still
/// applies to it.
fn raise_pool_size_for_jobs(key: &str, configured: u32, floor: u32, jobs: usize) -> u32 {
    if configured >= floor || floor <= MIN_POOL_SIZE {
        return configured;
    }
    tracing::warn!(
        "{key} = {configured} is below the {floor} connections backup.max_concurrent_jobs = \
         {jobs} needs (2 * max_concurrent_jobs + 10); raising it to {floor}"
    );
    floor
}

/// Build server components for the Postgres backend (registered in [`register`]).
fn server_components_factory(
    config: &(dyn extenddb_storage::config::StorageConfig + 'static),
    region: &str,
    // PostgreSQL bootstrap needs operator input (databases, roles, admin
    // credentials), so `bootstrap_if_uninitialized` is not honored here:
    // an uninitialized catalog fails with the explicit-`init` guidance.
    options: extenddb_storage::server_components::ServerComponentsOptions,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<ServerComponents, BackendError>> + Send>,
> {
    let connection_string = config.connection_config().to_string();
    // Both pools admit the jobs the instance may run at once (the rule is
    // `pool_size_for_jobs`'s).
    let job_floor =
        extenddb_storage::backup_catalog::pool_size_for_jobs(options.max_concurrent_jobs);
    let max_connections = raise_pool_size_for_jobs(
        "storage.postgres.pool_size",
        config.max_connections(),
        job_floor,
        options.max_concurrent_jobs,
    );
    let max_catalog_connections = raise_pool_size_for_jobs(
        "storage.postgres.catalog_pool_size",
        config.max_catalog_connections(),
        job_floor,
        options.max_concurrent_jobs,
    );
    let region = region.to_string();
    let mut options = options;
    let key_source = std::mem::take(&mut options.key_source);
    Box::pin(async move {
        // Every caller registers, a command too: a migration must not run
        // under one. A command's session carries its own name. The key
        // loads inside the registration, before the catalog status is read
        // (RFC-0000 sections 7 and 12).
        let registration = migrations::ServerRegistration::register_keyed(
            &connection_string,
            options.command.unwrap_or(migrations::SERVE_APPLICATION),
            key_source,
        )
        .await?;
        let keys = registration.secret_keys();
        // In a catalog with a key ring the row is encrypted, and the one key
        // holder the registration loaded opens it.
        let data_connection = registration
            .data_connection_string()
            .await
            .map_err(BackendError::Catalog)?;

        // Build PostgresConfig from extracted values
        let pg_config = PostgresConfig {
            connection_string: connection_string.clone(),
            pool_size: max_connections,
            max_item_size_bytes: options.max_item_size_bytes,
        };

        // Create PostgresEngine
        let mut engine = PostgresEngine::open(
            &pg_config,
            &region,
            DataConnection::Opened(data_connection.as_deref().map(String::as_str)),
        )
        .await
        .map_err(|e| BackendError::ConnectionFailed {
            backend: "postgres".to_string(),
            details: e.to_string(),
        })?;
        drop(data_connection);
        engine.serving = Some(Arc::new(registration));

        // The startup recovery is a server's; a command reading beside one,
        // or one that writes beside the live servers (`backup purge`,
        // `options.startup_recovery` off), leaves it to the server.
        let recover = !options.beside_server && options.startup_recovery;
        if recover {
            // Rebuild any vector index a crash left CREATING, before serving:
            // an index in that state is not searchable, and nothing else will
            // repair it.
            match crate::data::vector_index::reconcile_incomplete_vector_indexes(&engine).await {
                Ok(n) if n > 0 => {
                    tracing::info!("Reconciled {n} incomplete vector index(es) at startup");
                }
                Ok(_) => {}
                Err(e) => tracing::error!("Failed to reconcile incomplete vector indexes: {e}"),
            }

            // Recover control plane transitions (errors are logged, not fatal).
            // A drop deferred by a session still holding the table wakes the
            // poller, which `spawn_workers` starts later.
            workers::recover_control_plane_at_startup(&engine).await;
        }

        // Start GSI workers: a server's. A command (`backup list`, the
        // purge's dry run, `purge --confirm`) leaves the queue to the
        // server that owns the catalog, so the command applies no pending
        // index write and exits with none half-applied.
        let engine = if recover {
            engine.start_gsi_workers()
        } else {
            engine
        };

        // Get data database name for logging (before wrapping in Arc)
        let data_db_name = engine
            .get_data_database_info()
            .await
            .unwrap_or_else(|_| "(query failed)".to_owned());

        // Get references to fields we need before wrapping
        let control_plane_notify = engine.control_plane_notify.clone();
        let index_propagation_delay_cache = engine.index_propagation_delay_cache.clone();

        // Wrap engine in Arc
        let engine = Arc::new(engine);

        // Create catalog store. Honors storage.postgres.catalog_pool_size,
        // defaulting to pool_size when unset. Clamped to the same minimum
        // as the engine pool.
        let catalog_pool_size = if max_catalog_connections < MIN_POOL_SIZE {
            tracing::warn!(
                "storage.postgres.catalog_pool_size = {} is below the minimum of {}; clamping to {}",
                max_catalog_connections,
                MIN_POOL_SIZE,
                MIN_POOL_SIZE
            );
            MIN_POOL_SIZE
        } else {
            max_catalog_connections
        };
        let failed = |e: &dyn std::fmt::Display| BackendError::ConnectionFailed {
            backend: "postgres".to_string(),
            details: format!("Failed to create catalog pool: {e}"),
        };
        let options = connect_options::parse(&connection_string)
            .map_err(|e| failed(&connect_options::not_a_url(e)))?;
        let catalog_pool = pool_options()
            .max_connections(catalog_pool_size)
            .min_connections(catalog_pool_size.min(2))
            .test_before_acquire(false)
            .max_lifetime(std::time::Duration::from_secs(1800))
            .connect_with(options)
            .await
            .map_err(|e| failed(&e))?;

        let catalog_store = Arc::new(PostgresCatalogStore::with_secret_keys(
            catalog_pool.clone(),
            keys.clone(),
        )) as Arc<dyn extenddb_storage::CatalogStore>;

        // The credential store shares the catalog store's key holder.
        let cred_store: Arc<dyn CredentialStore> =
            Arc::new(DbCredentialStore::new(catalog_pool.clone(), keys));

        // Create runtime hooks
        let runtime_hooks = Box::new(PostgresRuntimeHooks {
            engine: engine.clone(),
            control_plane_notify,
            index_propagation_delay_cache,
            data_db_name,
        });

        Ok(ServerComponents {
            engine,
            catalog_store,
            credential_store: cred_store,
            runtime_hooks: Some(runtime_hooks),
        })
    })
}

#[cfg(test)]
mod pool_size_tests {
    use super::{MIN_POOL_SIZE, raise_pool_size_for_jobs};
    use extenddb_storage::backup_catalog::pool_size_for_jobs;

    #[test]
    fn a_pool_under_the_job_floor_is_raised_and_one_at_it_is_kept() {
        let floor = pool_size_for_jobs(4);
        assert_eq!(floor, 18);
        assert_eq!(raise_pool_size_for_jobs("pool_size", 12, floor, 4), 18);
        assert_eq!(raise_pool_size_for_jobs("pool_size", 18, floor, 4), 18);
        assert_eq!(raise_pool_size_for_jobs("pool_size", 20, floor, 4), 20);
        // No jobs asked for: the floor is the minimum, which the minimum
        // clamp applies on its own.
        assert_eq!(
            raise_pool_size_for_jobs("pool_size", 5, pool_size_for_jobs(0), 0),
            5
        );
        assert!(pool_size_for_jobs(0) <= MIN_POOL_SIZE);
    }
}
