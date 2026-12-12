// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Central SQLite storage engine: connection pool, write serialization, and
//! construction.
//!
//! # Concurrency model (design decision D1)
//!
//! WAL mode allows many concurrent readers alongside a single writer. SQLite
//! offers no `SERIALIZABLE` isolation knob, so to make condition-check-then-
//! write atomic and free of write-skew the engine serializes all writers
//! through `write_lock` and opens every write transaction with `BEGIN
//! IMMEDIATE` via `pool.begin_with("BEGIN IMMEDIATE")`, so the condition read
//! and its write hold SQLite's reserved write lock up front. This is
//! multi-pool-safe: the catalog/credential store opens a second pool over the
//! same file, and `BEGIN IMMEDIATE` + `busy_timeout` prevent
//! `SQLITE_BUSY_SNAPSHOT` (a deferred read-then-write whose snapshot is
//! invalidated by another pool committing) rather than surfacing it as a 500.
//! Reads run concurrently from the pool against WAL snapshots and take no lock.
//!
//! "All writers" includes the control-plane paths (CreateTable's DDL, TTL
//! metadata, tagging) and the periodic maintenance workers (table-size
//! refresh, TTL index creation, stream-record and idempotency-token cleanup),
//! not just the item write paths. A writer outside the lock contends at the
//! SQLite level instead, and when its commit is slow (a large `CREATE INDEX`,
//! a stalled fsync on a loaded CI host) a concurrent locked writer exhausts
//! `busy_timeout` and fails an unrelated request with `database is locked`,
//! which the engine maps to a 500. Measured 2026-08-27: an uncoordinated
//! writer holding the file lock fails a plain `PutItem` with exactly the
//! `InternalServerError` seen in the `run-integration-sqlite` CI flake.
//!
//! The management stores (users, access keys, policies, groups, roles,
//! accounts, admin, settings, metrics) write through the separate catalog
//! pool in `server_backend.rs`, which for a file-backed database opens the
//! same file; the server wiring there shares this same lock instance into
//! `SqliteCatalogStore`, so those writers queue with the engine's. The
//! credential store only reads. The one deliberate exclusion from the lock,
//! so the invariant stays auditable, is init-time bootstrap (in this file and
//! in `bootstrapper.rs`), which runs before the server serves traffic.

use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::SettingsStore as _;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use tokio::sync::Mutex;

use crate::INDEX_PROPAGATION_DELAY_QUERY;
use crate::sqlite_util::sqlite_url;

/// Rows the driver's worker buffers ahead of the reading task (see
/// `SqliteEngine::new_for_server`). The rows ahead of the reader are one
/// more than this: the channel holds this many and the worker, blocked on
/// its `send`, holds the next row it has already stepped and copied.
const ROW_BUFFER_ROWS: usize = 4;

/// The SQLite storage engine. Implements `StorageEngine` (all data/metadata/
/// stream/worker/backup traits) over a single SQLite database.
#[derive(Clone)]
pub struct SqliteEngine {
    pub(crate) pool: SqlitePool,
    pub(crate) region: String,
    pub(crate) max_item_size_bytes: usize,
    /// Whether this engine owns a single-connection in-memory database.
    /// Backup strategy depends on this property, not on user pool sizing.
    pub(crate) in_memory: bool,
    /// Wakes the control-plane poller when a table enters CREATING / DELETING.
    pub(crate) control_plane_notify: Arc<tokio::sync::Notify>,
    /// Cached default GSI propagation delay (ms); refreshed by a worker and
    /// read on the write path to decide sync-vs-async index maintenance.
    pub(crate) index_propagation_delay_cache: Arc<AtomicU64>,
    /// Wakes the GSI propagation worker when a write enqueues into `gsi_pending`.
    pub(crate) gsi_notify: Arc<tokio::sync::Notify>,
    /// Serializes all writers (design decision D1). Held for the duration of
    /// every write transaction so condition checks and writes are atomic and
    /// `SQLITE_BUSY` cannot arise from competing writers.
    pub(crate) write_lock: Arc<Mutex<()>>,
    /// Index ids whose asynchronous backfill task is currently alive in THIS
    /// process. What tells a stuck `CREATING` index apart from one still
    /// building: a catalog row can say `CREATING` forever, but only a live task
    /// appears here, and the entry is removed by a drop guard so a panicking
    /// task deregisters too. The GSI worker recovers any `CREATING` index with
    /// no entry, because nothing else ever will until a restart, and until then
    /// the per-table queue hold blocks every write's index maintenance.
    pub(crate) vector_builds_running: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    /// GSI builds whose backfill has started, which is what DescribeTable
    /// reports as `Backfilling` and what decides a Query or Scan refusal for a
    /// `CREATING` GSI; see `extenddb_storage::gsi_backfill`.
    pub(crate) gsi_backfills: extenddb_storage::gsi_backfill::GsiBackfills,
    /// The `extenddb serve` lock on the database file, held for as long as any
    /// clone of the engine lives. `None` outside `serve` and for in-memory
    /// databases.
    pub(crate) serve_lock: Option<Arc<crate::serve_lock::ServeLock>>,
    /// Backups this process may run at once, and the semaphore that enforces
    /// it; see [`crate::backup::backup_server_slot_count`].
    pub(crate) backup_server_slot_count: usize,
    pub(crate) backup_server_slots: Arc<tokio::sync::Semaphore>,
    /// The in-process claims of the backup and restore jobs this process
    /// runs; see [`crate::backup_catalog::JobSlots`].
    pub(crate) job_slots: Arc<crate::backup_catalog::JobSlots>,
}

/// The connection options of every pool connection. The driver runs each
/// statement on a worker thread that buffers rows ahead of the task reading
/// them (sqlx's `row_buffer_size`, 50 by default) over a bounded channel;
/// the worker steps and copies the next row before its `send` blocks, so
/// the rows ahead of the reader are the buffer plus one. A table snapshot
/// reads rows of up to the 32 MiB line cap and stops a page at the byte
/// budget, so a 50-row buffer is up to 1.6 GB the page never asked for;
/// [`ROW_BUFFER_ROWS`] bounds the run-ahead at five rows (160 MiB at the
/// line cap), which costs ordinary queries a channel hand-off every four
/// rows. The test at the end of this module counts the rows stepped ahead.
pub(crate) fn connect_options(url: &str) -> Result<SqliteConnectOptions, StorageError> {
    Ok(SqliteConnectOptions::from_str(url)
        .map_err(|e| StorageError::Connection(e.to_string()))?
        .row_buffer_size(ROW_BUFFER_ROWS))
}

impl SqliteEngine {
    /// Open (creating if necessary) the SQLite database and build the engine.
    ///
    /// `path_or_url` accepts a filesystem path, `:memory:`, or a `sqlite:` URL.
    /// The pool is sized for no backup jobs; a server opens the engine with
    /// [`Self::new_for_server`].
    pub async fn new(
        path_or_url: &str,
        pool_size: u32,
        region: &str,
        max_item_size_bytes: usize,
    ) -> Result<Self, StorageError> {
        Self::new_for_server(path_or_url, pool_size, 0, region, max_item_size_bytes).await
    }

    /// [`Self::new`] for a server that runs up to `max_concurrent_jobs`
    /// backup and restore jobs at once: a file-backed pool is raised, with a
    /// warning naming both numbers, until its server slots admit every job
    /// the engine's permit admits (`backup::pool_size_for_jobs`; the rule is
    /// stated on `SqliteConfig::pool_size`), so no job the permit admitted
    /// is refused by the slot. The in-memory pool has one connection by
    /// nature and is not raised.
    pub async fn new_for_server(
        path_or_url: &str,
        pool_size: u32,
        max_concurrent_jobs: usize,
        region: &str,
        max_item_size_bytes: usize,
    ) -> Result<Self, StorageError> {
        let url = sqlite_url(path_or_url);
        // Use the same parsed-location classifier as the serve lock. String
        // containment misclassifies file names such as `mode=memory.db`.
        let in_memory = crate::serve_lock::database_file(path_or_url)
            .map_err(StorageError::Connection)?
            .is_none();
        let for_jobs = if in_memory {
            pool_size
        } else {
            crate::backup::pool_size_for_jobs(pool_size, max_concurrent_jobs)
        };
        if for_jobs != pool_size {
            tracing::warn!(
                "{}",
                crate::backup::pool_raise_message(pool_size, for_jobs, max_concurrent_jobs)
            );
        }
        let pool_size = for_jobs;
        // An in-memory database lives only inside its own connection: a second
        // connection opens a *separate* empty database. So for an in-memory
        // location we pin the pool to a single connection that is never
        // recycled. File-backed backups hold a WAL reader while committing
        // bounded backup-item batches, so they require a second connection
        // even when `pool_size = 1` was configured.
        let max_connections = if in_memory { 1 } else { pool_size.max(2) };
        if !in_memory && max_connections != pool_size {
            tracing::info!(
                "SQLite pool_size {pool_size} raised to {max_connections} for a file-backed \
                 database: a backup or a table snapshot holds one reader connection for its \
                 whole duration while writes go through another. Set pool_size >= 3 so a \
                 running backup or snapshot does not contend with ordinary requests for \
                 connections"
            );
        }
        let mut opts = SqlitePoolOptions::new()
            .max_connections(max_connections)
            .min_connections(1);
        if in_memory {
            opts = opts.idle_timeout(None).max_lifetime(None);
        }
        let connect = connect_options(&url)?;
        let pool = opts
            .after_connect(|conn, _| {
                Box::pin(async move {
                    crate::sqlite_util::set_connection_pragmas(conn, true).await?;
                    crate::sqlite_util::register_scan_segment(conn).await
                })
            })
            .connect_with(connect)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        // The database file stores the AES encryption key alongside the data it
        // protects (encrypted access-key secrets, password hashes). Restrict the
        // file and its WAL/SHM sidecars to owner read/write so other local users
        // or processes cannot read it and decrypt secrets. In-memory databases
        // have no file to protect.
        #[cfg(unix)]
        if !in_memory {
            use std::os::unix::fs::PermissionsExt;
            for suffix in ["", "-wal", "-shm"] {
                let f = format!("{path_or_url}{suffix}");
                if std::path::Path::new(&f).exists() {
                    let _ = std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o600));
                }
            }
        }

        let initial_index_delay: u64 =
            sqlx::query_as::<_, (String,)>(INDEX_PROPAGATION_DELAY_QUERY)
                .fetch_optional(&pool)
                .await
                .ok()
                .flatten()
                .and_then(|(v,)| v.parse::<u64>().ok())
                .unwrap_or(10);

        let backup_server_slot_count = crate::backup::backup_server_slot_count(max_connections);
        Ok(Self {
            pool,
            region: region.to_owned(),
            max_item_size_bytes,
            in_memory,
            control_plane_notify: Arc::new(tokio::sync::Notify::new()),
            index_propagation_delay_cache: Arc::new(AtomicU64::new(initial_index_delay)),
            gsi_notify: Arc::new(tokio::sync::Notify::new()),
            write_lock: Arc::new(Mutex::new(())),
            vector_builds_running: Arc::new(
                std::sync::Mutex::new(std::collections::HashSet::new()),
            ),
            gsi_backfills: extenddb_storage::gsi_backfill::GsiBackfills::default(),
            serve_lock: None,
            backup_server_slot_count,
            backup_server_slots: Arc::new(tokio::sync::Semaphore::new(backup_server_slot_count)),
            job_slots: Arc::default(),
        })
    }

    /// Handle to the control-plane notifier, for the background poller.
    // Read by the control-plane worker, which the browser build does not run.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn control_plane_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.control_plane_notify)
    }

    /// Insert the account `account_id` under the name `default`, unless it
    /// exists. The server's bootstrap ([`Self::bootstrap_dev_rows`]) and the
    /// embedded in-memory engine ([`Self::new_in_memory`]) both register their
    /// account through this one statement.
    async fn insert_default_account(&self, account_id: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT OR IGNORE INTO accounts (account_id, account_name) VALUES (?, 'default')",
        )
        .bind(account_id)
        .execute(&self.pool)
        .await
        .map(drop)
    }

    /// Write the rows a server needs that `init` writes on a production
    /// deployment (encryption key, default account, admin user) on the
    /// engine's own connection, each only when absent. Used for an in-memory
    /// database, whose state does not survive the `init` process, and by dev
    /// builds, which need no `init`. The catalog schema is already in place:
    /// the server's factory runs the migrations first.
    ///
    /// Returns `Some(password)` when a new admin user was created with a
    /// generated password (so the caller can surface it once), or `None` when
    /// the admin already existed or the password came from the environment.
    // Called only by the server's startup (`server_backend.rs`).
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn bootstrap_dev_rows(
        &self,
        admin_user: Option<std::ffi::OsString>,
        admin_password: Option<std::ffi::OsString>,
    ) -> Result<Option<String>, crate::server_backend::DevBootstrapError> {
        use crate::server_backend::DevBootstrapError;
        use extenddb_storage::bootstrapper::helpers;

        let internal = |e: String| StorageError::Internal(e);

        // Encryption key: only into a catalog that has neither a catalog key
        // nor a key ring. A switched catalog has the ring and no catalog
        // key, and a catalog key written into it at each start would stop
        // the next start.
        let key_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM settings \
             WHERE key IN ('encryption_key', 'encryption_key_ring'))",
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|e| internal(format!("check encryption key: {e}")))?;
        if !key_exists {
            let key = helpers::generate_encryption_key().map_err(internal)?;
            sqlx::query("INSERT OR IGNORE INTO settings (key, value) VALUES ('encryption_key', ?)")
                .bind(&key)
                .execute(&self.pool)
                .await
                .map_err(|e| internal(format!("store encryption key: {e}")))?;
        }

        // Default account + canonical marker. Record the default account id in
        // settings (idempotent, backfill-safe) so callers resolve it explicitly
        // rather than inferring it from account-list ordering.
        let account_id: String =
            match sqlx::query_scalar("SELECT account_id FROM accounts ORDER BY account_id LIMIT 1")
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| internal(format!("check accounts: {e}")))?
            {
                Some(id) => id,
                None => {
                    let id = helpers::generate_account_id();
                    self.insert_default_account(&id)
                        .await
                        .map_err(|e| internal(format!("create default account: {e}")))?;
                    id
                }
            };
        sqlx::query("INSERT OR IGNORE INTO settings (key, value) VALUES ('default_account_id', ?)")
            .bind(&account_id)
            .execute(&self.pool)
            .await
            .map_err(|e| internal(format!("record default account id: {e}")))?;

        // Admin user. An admin that exists is left as it is, whatever the
        // two variables hold, so a start against a database that already has
        // its admin does not read them more strictly than it ever did. A value
        // that is not UTF-8 names no admin here, as before.
        let username = admin_user
            .as_deref()
            .and_then(std::ffi::OsStr::to_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("admin")
            .to_owned();
        let admin_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_users WHERE admin_name = ?)")
                .bind(&username)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| internal(format!("check admin user: {e}")))?;
        if admin_exists {
            return Ok(None);
        }
        // The admin is written from here on: the variables must pass the
        // management API's checks. A refusal keeps the rows written above
        // (the encryption key, the default account and `default_account_id`)
        // and writes no admin. The next start with valid variables writes it.
        let (admin_user, admin_password) =
            extenddb_storage::admin_credentials::from_env(admin_user, admin_password)
                .map_err(DevBootstrapError::Refused)?;
        let username = admin_user.unwrap_or_else(|| "admin".to_owned());
        let (password, from_env) = match admin_password {
            Some(p) => (p, true),
            None => (helpers::generate_random_password(), false),
        };
        let password_hash = helpers::hash_password_async(password.clone())
            .await
            .map_err(|e| internal(format!("hash admin password: {e:?}")))?;
        sqlx::query("INSERT INTO admin_users (admin_name, password_hash) VALUES (?, ?)")
            .bind(&username)
            .bind(&password_hash)
            .execute(&self.pool)
            .await
            .map_err(|e| internal(format!("create admin user: {e}")))?;

        Ok(if from_env { None } else { Some(password) })
    }

    /// Current secondary-index propagation delay (ms); `0` means synchronous.
    ///
    /// Reads the `index_propagation_delay_ms` setting live from the catalog so
    /// out-of-process changes (`extenddb settings set`) take effect on the
    /// next write, not up to 30 s later when the poll worker refreshes the
    /// cache. `SQLite` is a local file, so this is an indexed point lookup with
    /// negligible cost next to the write it precedes. On a read error the
    /// cached value (still refreshed by the poll worker) is the fallback; on
    /// success the cache is re-warmed so fallback reads stay fresh.
    pub(crate) async fn index_propagation_delay(&self) -> u64 {
        use std::sync::atomic::Ordering;
        let live: Result<Option<(String,)>, _> = sqlx::query_as(INDEX_PROPAGATION_DELAY_QUERY)
            .fetch_optional(&self.pool)
            .await;
        match live {
            Ok(row) => {
                // Missing row means the default, matching poll_gsi_delay.
                let ms = row
                    .and_then(|(v,)| v.parse::<u64>().ok())
                    .unwrap_or(crate::DEFAULT_INDEX_PROPAGATION_DELAY_MS);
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

    /// Milliseconds to pause between batches of a vector index backfill.
    ///
    /// Read live for the same reason the propagation delay is: a test sets it with
    /// `settings set` and needs it to apply to the next backfill, not up to 30 s
    /// later. Zero when unset or unparseable, which is the production value, so a
    /// malformed setting cannot slow a real backfill down.
    pub(crate) async fn vector_backfill_batch_delay(&self) -> u64 {
        let live: Result<Option<(String,)>, _> =
            sqlx::query_as("SELECT value FROM settings WHERE key = ?")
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
    /// hold exists. Defaults to 1000 when unset or unparseable; zero disables it.
    pub(crate) async fn vector_index_min_creating_ms(&self) -> u64 {
        const DEFAULT_MS: u64 = 1_000;
        let live: Result<Option<(String,)>, _> =
            sqlx::query_as("SELECT value FROM settings WHERE key = ?")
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

    /// Milliseconds to hold a new vector index in the resource-allocation phase.
    ///
    /// A test lever, zero in production, read live for the same reason the batch
    /// delay is. Held inside the detached build task rather than in the request
    /// path, because the phase is only observable to a client after `UpdateTable`
    /// has returned.
    pub(crate) async fn vector_allocation_phase_delay(&self) -> u64 {
        let live: Result<Option<(String,)>, _> =
            sqlx::query_as("SELECT value FROM settings WHERE key = ?")
                .bind(extenddb_core::settings_keys::VECTOR_ALLOCATION_PHASE_DELAY_MS)
                .fetch_optional(&self.pool)
                .await;
        match live {
            Ok(row) => row.and_then(|(v,)| v.parse::<u64>().ok()).unwrap_or(0),
            Err(e) => {
                tracing::debug!("vector_allocation_phase_delay: live read failed, using 0: {e:?}");
                0
            }
        }
    }

    /// The `gsi_creating_phase_delay_ms` test hold for one table; zero when unset.
    pub(crate) async fn gsi_creating_phase_delay(&self, table_name: &str) -> std::time::Duration {
        let live: Result<Option<(String,)>, _> =
            sqlx::query_as("SELECT value FROM settings WHERE key = ?")
                .bind(extenddb_core::settings_keys::gsi_creating_phase_delay_key(
                    table_name,
                ))
                .fetch_optional(&self.pool)
                .await;
        let value = live.unwrap_or_else(|e| {
            tracing::debug!("gsi_creating_phase_delay: live read failed, using 0: {e:?}");
            None
        });
        extenddb_storage::gsi_backfill::phase_delay(value.as_ref().map(|(v,)| v.as_str()))
    }

    /// Handle to the GSI propagation notifier, woken after an enqueue.
    pub(crate) fn gsi_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.gsi_notify)
    }

    /// Defense-in-depth: reject `account_id` values unsafe for interpolation
    /// into quoted SQL identifiers (`_ddb_*` data-table names embed `table_id`,
    /// but `account_id` flows through the catalog and must stay clean).
    /// See `docs/adr/0002-sql-injection-defense.md` in the extenddb repo.
    pub(crate) fn validate_account_id(account_id: &str) -> Result<(), StorageError> {
        if account_id.contains('"') || account_id.contains('\0') || !account_id.is_ascii() {
            return Err(StorageError::Internal(
                "account_id contains invalid characters for use in SQL identifiers".to_owned(),
            ));
        }
        Ok(())
    }

    /// Read the configured data database name (the file path) for the startup
    /// banner. Returns `"(not configured)"` when unset.
    pub async fn data_database_info(&self) -> String {
        sqlx::query_as::<_, (String,)>(
            "SELECT value FROM settings WHERE key = 'data_database_name'",
        )
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten()
        .map_or_else(|| "(not configured)".to_owned(), |(v,)| v)
    }
}

// The real `SnapshotEngine` impl (`snapshot_engine`) uses `sqlx` API the
// wasm32 shim does not provide, so it is compiled off the browser build. The
// `StorageEngine` blanket impl still requires the subtrait, so the wasm build
// answers it with an `Unsupported` error.
#[cfg(target_arch = "wasm32")]
impl extenddb_storage::snapshot::SnapshotEngine for SqliteEngine {
    fn open_table_snapshot(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> futures::future::BoxFuture<
        '_,
        Result<extenddb_storage::snapshot::TableSnapshot, StorageError>,
    > {
        let _ = (account_id, table_name);
        Box::pin(async {
            Err(StorageError::Unsupported(
                extenddb_core::error::webassembly_unsupported_message(
                    "A table snapshot",
                    "its SQLite driver lacks the API the snapshot reader uses",
                ),
            ))
        })
    }
}

impl SqliteEngine {
    /// Build a ready-to-use in-memory engine for an embedded (browser) caller:
    /// open a `:memory:` database, run the catalog migrations on its single
    /// connection, register `account_id`, and switch the control plane to
    /// synchronous (`control_plane_delay_seconds = 0`,
    /// `index_propagation_delay_ms = 0`) so a created table is `ACTIVE` at once
    /// and index maintenance happens on the write path — there are no
    /// background workers in this configuration to drive an asynchronous one.
    ///
    /// The migrations run through the function the server's in-memory startup
    /// calls, and the account row through the statement its bootstrap uses. No
    /// encryption key or admin user is written: an embedded build does no
    /// authentication, and the data-plane operations need only the account row
    /// to exist.
    ///
    /// # Errors
    ///
    /// The database cannot be opened, the migrations fail, or a setup statement
    /// fails.
    #[doc(hidden)]
    pub async fn new_in_memory(
        region: &str,
        account_id: &str,
        max_item_size_bytes: usize,
    ) -> Result<Self, StorageError> {
        let engine = Self::new(":memory:", 1, region, max_item_size_bytes).await?;

        // An in-memory database lives only on the engine's single connection,
        // so its catalog is created there, by the call the server's in-memory
        // startup makes.
        crate::migrations::migrate_in_memory(&engine.pool, ":memory:", "")
            .await
            .map_err(|e| StorageError::Internal(format!("run in-memory migrations: {e}")))?;

        // The account the data-plane operations write under. CreateTable
        // records the owning account, so the row must exist first. The rest of
        // `bootstrap_dev_rows` is not run: it generates the account id and an
        // encryption key and hashes an admin password, none of which an
        // embedded build without authentication uses.
        Self::validate_account_id(account_id)?;
        engine
            .insert_default_account(account_id)
            .await
            .map_err(|e| StorageError::Internal(format!("register account: {e}")))?;

        // No background workers run here, so make the control plane synchronous:
        // a created table is `ACTIVE` at once and index maintenance happens on
        // the write path, not via a poller that never runs. Zero means
        // synchronous for both settings.
        let settings = crate::SqliteCatalogStore::new(engine.pool.clone());
        for (key, value) in [
            ("control_plane_delay_seconds", "0"),
            ("index_propagation_delay_ms", "0"),
        ] {
            settings
                .set_setting(key, value)
                .await
                .map_err(|e| StorageError::Internal(format!("set {key}: {e:?}")))?;
        }

        Ok(engine)
    }
}

#[cfg(test)]
mod d1_write_lock_tests {
    use super::SqliteEngine;
    use serde_json::json;
    use std::time::Duration;

    async fn engine() -> SqliteEngine {
        // The pool size is nominal: `SqliteEngine::new` pins in-memory
        // databases to a single connection regardless. The tests below never
        // hold a pool connection on the asserting side, so a writer that
        // (incorrectly) ignores the lock is stopped by nothing at all, which
        // is what the 200ms grace window detects.
        let engine = SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        sqlx::query(
            "INSERT INTO accounts (account_id, account_name) VALUES ('000000000000', 'default')",
        )
        .execute(&engine.pool)
        .await
        .expect("account");
        // Zero control-plane delay: tables become ACTIVE at create time, since
        // no transition poller runs inside a unit test.
        sqlx::query(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')",
        )
        .execute(&engine.pool)
        .await
        .expect("settings");
        engine
    }

    /// Assert the D1 invariant for one writer: while the engine write lock is
    /// held, the writer must not complete; after release, it must.
    ///
    /// This is the discriminating shape for the 2026-08-27 `run-integration-sqlite`
    /// flake (`PutItem` returning `InternalServerError`, server-side `database is
    /// locked`): a writer outside the lock contends at the SQLite level, where a
    /// slow commit exhausts a concurrent writer's 5s `busy_timeout`. Before the
    /// fix, each writer below completed while the lock was held; with it, they
    /// queue behind the lock and cannot collide.
    async fn assert_serialized<F>(engine: &SqliteEngine, writer: F, name: &str)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let guard = engine.write_lock.lock().await;
        let task = tokio::spawn(writer);
        // Generous grace period: a writer that ignores the lock finishes these
        // single-statement transactions in well under 200ms.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !task.is_finished(),
            "{name} completed while the engine write lock was held (D1 violation)"
        );
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap_or_else(|_| panic!("{name} did not complete after lock release"))
            .expect("writer task panicked");
    }

    #[tokio::test]
    async fn create_table_waits_for_the_write_lock() {
        let engine = engine().await;
        let e = engine.clone();
        assert_serialized(
            &engine,
            async move {
                create_table(&e, "d1-lock-t").await;
            },
            "create_table_impl",
        )
        .await;
    }

    #[tokio::test]
    async fn idempotency_token_cleanup_waits_for_the_write_lock() {
        let engine = engine().await;
        let e = engine.clone();
        assert_serialized(
            &engine,
            async move {
                e.cleanup_expired_idempotency_tokens_impl(0)
                    .await
                    .expect("cleanup");
            },
            "cleanup_expired_idempotency_tokens",
        )
        .await;
    }

    #[tokio::test]
    async fn tag_resource_waits_for_the_write_lock() {
        use extenddb_storage::MetadataEngine;
        let engine = engine().await;
        let e = engine.clone();
        assert_serialized(
            &engine,
            async move {
                MetadataEngine::tag_resource(
                    &e,
                    "arn:aws:dynamodb:us-east-1:000000000000:table/d1",
                    &[extenddb_core::types::Tag {
                        key: "k".to_owned(),
                        value: "v".to_owned(),
                    }],
                )
                .await
                .expect("tag");
            },
            "tag_resource",
        )
        .await;
    }

    #[tokio::test]
    async fn stream_record_cleanup_waits_for_the_write_lock() {
        use extenddb_storage::StreamEngine;
        let engine = engine().await;
        let e = engine.clone();
        assert_serialized(
            &engine,
            async move {
                StreamEngine::cleanup_expired_stream_records(&e, 0)
                    .await
                    .expect("cleanup");
            },
            "cleanup_expired_stream_records",
        )
        .await;
    }

    /// Create a plain table outside the lock window, for the writers whose
    /// pre-lock reads refuse to proceed without one.
    async fn create_table(engine: &SqliteEngine, name: &str) {
        let input: extenddb_core::types::CreateTableInput = serde_json::from_value(json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");
        engine
            .create_table_impl("000000000000", input, false)
            .await
            .expect("create table");
    }

    #[tokio::test]
    async fn delete_backup_waits_for_the_write_lock() {
        use extenddb_storage::{JobPermit, LegacyBackupReader};
        let engine = engine().await;
        create_table(&engine, "d1-bkp-t").await;
        // The backup must exist before the lock window: delete_backup resolves
        // it with a read first and returns early when it is missing, which
        // would complete without ever reaching the writes under test.
        let details = LegacyBackupReader::create(
            &engine,
            "000000000000",
            "d1-bkp-t",
            "b",
            JobPermit::detached(),
        )
        .await
        .expect("backup");
        let e = engine.clone();
        assert_serialized(
            &engine,
            async move {
                LegacyBackupReader::delete(&e, "000000000000", &details.backup_arn)
                    .await
                    .expect("delete backup");
            },
            "delete_backup",
        )
        .await;
    }

    /// Build a catalog store over the engine's pool and, critically, the
    /// engine's OWN write lock, mirroring the server wiring in
    /// `server_backend.rs`. The key holder lets access-key creation encrypt.
    fn catalog_store(engine: &SqliteEngine) -> crate::SqliteCatalogStore {
        let keys = extenddb_storage::secret_keys::SecretKeys::dek_for_tests([0; 32], 1, "test");
        crate::SqliteCatalogStore::with_secret_keys(
            engine.pool.clone(),
            Some(std::sync::Arc::new(keys)),
            std::sync::Arc::clone(&engine.write_lock),
        )
    }

    /// The management-store writer observed losing its file lock in the
    /// `run-integration-sqlite` flake (`put_policy: ... database is locked`,
    /// surfacing as HTTP 500 where 204 was expected).
    #[tokio::test]
    async fn management_put_policy_waits_for_the_write_lock() {
        use extenddb_storage::management_store::ManagementStore;
        let engine = engine().await;
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                ManagementStore::put_policy(
                    &store,
                    "000000000000",
                    "user",
                    "d1-user",
                    "full",
                    &json!({"Version": "2012-10-17", "Statement": []}),
                )
                .await
                .expect("put policy");
            },
            "put_policy",
        )
        .await;
    }

    #[tokio::test]
    async fn management_create_user_waits_for_the_write_lock() {
        use extenddb_storage::management_store::ManagementStore;
        let engine = engine().await;
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                ManagementStore::create_user(&store, "000000000000", "d1-user", None)
                    .await
                    .expect("create user");
            },
            "create_user",
        )
        .await;
    }

    /// The caller-tag lookup resolves tags for a `user/<name>` resource, which
    /// is the form the server passes from the caller ARN. It also resolves a
    /// `role/<name>` and an `assumed-role/<role>/<session>` resource to the
    /// role's tags.
    #[tokio::test]
    async fn fetch_caller_tags_resolves_user_and_role() {
        use extenddb_storage::management_store::ManagementStore;
        let engine = engine().await;
        let store = catalog_store(&engine);

        ManagementStore::create_user(&store, "000000000000", "tag-user", None)
            .await
            .expect("create user");
        ManagementStore::tag_user(
            &store,
            "000000000000",
            "tag-user",
            &[("team".to_owned(), "contractors".to_owned())],
        )
        .await
        .expect("tag user");
        let tags = ManagementStore::fetch_caller_tags(&store, "000000000000", "user/tag-user")
            .await
            .expect("fetch user tags");
        assert_eq!(tags, vec![("team".to_owned(), "contractors".to_owned())]);

        ManagementStore::create_role(
            &store,
            "000000000000",
            "tag-role",
            &json!({"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": "sts:AssumeRole"}]}),
        )
        .await
        .expect("create role");
        ManagementStore::tag_role(
            &store,
            "000000000000",
            "tag-role",
            &[("env".to_owned(), "prod".to_owned())],
        )
        .await
        .expect("tag role");
        let role_tags = ManagementStore::fetch_caller_tags(&store, "000000000000", "role/tag-role")
            .await
            .expect("fetch role tags");
        assert_eq!(role_tags, vec![("env".to_owned(), "prod".to_owned())]);
        let assumed = ManagementStore::fetch_caller_tags(
            &store,
            "000000000000",
            "assumed-role/tag-role/session1",
        )
        .await
        .expect("fetch assumed-role tags");
        assert_eq!(assumed, vec![("env".to_owned(), "prod".to_owned())]);
    }

    #[tokio::test]
    async fn management_create_access_key_waits_for_the_write_lock() {
        use extenddb_storage::management_store::ManagementStore;
        let engine = engine().await;
        // The owning user must exist before the lock window (foreign key);
        // key generation and encryption also run pre-lock inside the writer.
        sqlx::query(
            "INSERT INTO iam_users (account_id, user_name, user_arn) \
             VALUES ('000000000000', 'd1-key-user', 'arn:aws:iam::000000000000:user/d1-key-user')",
        )
        .execute(&engine.pool)
        .await
        .expect("user");
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                ManagementStore::create_access_key(&store, "000000000000", "d1-key-user")
                    .await
                    .expect("create access key");
            },
            "create_access_key",
        )
        .await;
    }

    #[tokio::test]
    async fn management_create_account_waits_for_the_write_lock() {
        use extenddb_storage::management_store::ManagementStore;
        let engine = engine().await;
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                ManagementStore::create_account(&store, "111111111111", "d1-acct")
                    .await
                    .expect("create account");
            },
            "create_account",
        )
        .await;
    }

    #[tokio::test]
    async fn management_create_group_waits_for_the_write_lock() {
        use extenddb_storage::management_store::ManagementStore;
        let engine = engine().await;
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                ManagementStore::create_group(&store, "000000000000", "d1-group")
                    .await
                    .expect("create group");
            },
            "create_group",
        )
        .await;
    }

    #[tokio::test]
    async fn admin_create_waits_for_the_write_lock() {
        use extenddb_storage::management_store::AdminStore;
        let engine = engine().await;
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                AdminStore::create_admin(&store, "d1-admin", "hash")
                    .await
                    .expect("create admin");
            },
            "create_admin",
        )
        .await;
    }

    #[tokio::test]
    async fn set_setting_waits_for_the_write_lock() {
        use extenddb_storage::management_store::SettingsStore;
        let engine = engine().await;
        let store = catalog_store(&engine);
        assert_serialized(
            &engine,
            async move {
                SettingsStore::set_setting(&store, "d1-setting", "v")
                    .await
                    .expect("set setting");
            },
            "set_setting",
        )
        .await;
    }
}

#[cfg(test)]
mod row_buffer_tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::TryStreamExt;

    /// The rows the driver's worker steps ahead of a reader that pulls one
    /// row and stops, on a connection with the engine's options: a collation
    /// the query's `WHERE` applies to every stepped row counts the steps, a
    /// table of large rows (1 MiB each, 40 of them) is read through a plain
    /// scan, the reader takes one row and drops the stream, and the steps
    /// beyond that row are the buffer plus the one the worker holds, five.
    /// With sqlx's default buffer of 50 the count is 51, 1.6 GB of lines at
    /// the cap a page never asked for.
    #[tokio::test]
    async fn the_driver_steps_five_rows_ahead_of_the_pages_reader() {
        let steps = Arc::new(AtomicUsize::new(0));
        let counting = Arc::clone(&steps);
        let options = super::connect_options("sqlite::memory:")
            .expect("options")
            .collation("counting", move |a: &str, b: &str| {
                counting.fetch_add(1, Ordering::SeqCst);
                a.cmp(b)
            });
        let mut conn = sqlx::ConnectOptions::connect(&options)
            .await
            .expect("connect");
        sqlx::query("CREATE TABLE big (pk TEXT COLLATE counting, item_data TEXT)")
            .execute(&mut conn)
            .await
            .expect("create");
        let payload = "x".repeat(1024 * 1024);
        for i in 0..40 {
            sqlx::query("INSERT INTO big (pk, item_data) VALUES (?, ?)")
                .bind(format!("k{i:03}"))
                .bind(&payload)
                .execute(&mut conn)
                .await
                .expect("insert");
        }
        steps.store(0, Ordering::SeqCst);
        // The scan evaluates the comparison on each row it steps, so the
        // collation is called once per step; no index, no sort, so no
        // comparison runs ahead of the stepping.
        let mut rows = sqlx::query("SELECT item_data FROM big WHERE pk <> 'none'").fetch(&mut conn);
        let first = rows.try_next().await.expect("fetch").expect("a row");
        drop(first);
        // The worker runs on until its channel is full and its next send
        // blocks; give it the time to get there.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let stepped = steps.load(Ordering::SeqCst);
        drop(rows);
        assert_eq!(
            stepped - 1,
            super::ROW_BUFFER_ROWS + 1,
            "{stepped} rows stepped for one pulled: the buffer plus the row the worker holds"
        );
        assert_eq!(stepped - 1, 5);
    }
}
