// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The SQLite backend as a server installs it: the [`backend`] registration
//! and the bootstrapper, settings, management, diagnostics and
//! server-components factories it bundles.
//!
//! The factories open a database for a server process or a command run beside
//! one; for a server, the server-components factory also takes the serve lock,
//! runs startup recovery and installs the runtime hooks that start the
//! background workers.
//! The WebAssembly build uses none of them: it opens a `SqliteEngine` over
//! `:memory:` through `SqliteEngine::new_in_memory`, so this module is compiled
//! for native targets only.

use crate::{
    SqliteBootstrapper, SqliteCatalogStore, SqliteCredentialStore, SqliteEngine, config,
    migrations, operations, serve_lock,
};

/// Why `SqliteEngine::bootstrap_dev_rows` stopped.
#[derive(Debug)]
pub(crate) enum DevBootstrapError {
    /// `EXTENDDB_ADMIN_USER` or `EXTENDDB_ADMIN_PASSWORD` failed the checks
    /// the management API applies to an admin; nothing was written for the
    /// admin. The text names the variable and the rule.
    Refused(String),
    /// A catalog read or write failed.
    Store(extenddb_storage::error::StorageError),
}

impl From<extenddb_storage::error::StorageError> for DevBootstrapError {
    fn from(e: extenddb_storage::error::StorageError) -> Self {
        Self::Store(e)
    }
}

impl std::fmt::Display for DevBootstrapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(message) => f.write_str(message),
            Self::Store(e) => e.fmt(f),
        }
    }
}

/// The warnings a dev start logs when it finds admins in the catalog, and so
/// writes no admin and refuses neither variable. They name the variable and
/// the admins the catalog holds, never the value of a variable:
/// `EXTENDDB_ADMIN_USER` set to a name none of them has,
/// `EXTENDDB_ADMIN_PASSWORD` set at all, and a value the management API's
/// checks refuse, with the rule.
pub(crate) fn kept_admin_warnings(
    user: Option<&std::ffi::OsStr>,
    password: Option<&std::ffi::OsStr>,
    admins: &[String],
) -> Vec<String> {
    let user = user.filter(|n| !n.is_empty());
    let password = password.filter(|p| !p.is_empty());
    let mut warnings = Vec::new();
    if user.is_some_and(|named| !admins.iter().any(|a| named == a.as_str())) {
        let noun = if admins.len() == 1 { "admin" } else { "admins" };
        // Escaped: a name stored before the name checks may hold a line break.
        let held: Vec<String> = admins
            .iter()
            .map(|a| a.escape_debug().to_string())
            .collect();
        warnings.push(format!(
            "EXTENDDB_ADMIN_USER names no admin of this database, so no admin was written. \
             The database holds the {noun} {}. Sign in with an admin it holds, and add \
             or remove an admin with `extenddb manage`.",
            held.join(", ")
        ));
    }
    if password.is_some() {
        warnings.push(
            "EXTENDDB_ADMIN_PASSWORD was not applied: the database holds an admin, so the \
             start changes no password. Change one with `extenddb manage \
             change-admin-password`."
                .to_owned(),
        );
    }
    let values = (user.map(ToOwned::to_owned), password.map(ToOwned::to_owned));
    if let Err(refusal) = extenddb_storage::admin_credentials::from_env(values.0, values.1) {
        warnings.push(format!(
            "{refusal}. A start on a database with no admin refuses this value; this \
             database holds an admin, so the server starts and writes no admin."
        ));
    }
    warnings
}

/// The SQLite backend, for installation via
/// [`extenddb_storage::set_backend`] in a thin bin.
///
/// Bundles the bootstrapper, operations engine, config deserializer, and the
/// settings/diagnostics/server-components factories under the `sqlite` name,
/// which also selects the `[storage.sqlite]` config section.
#[must_use]
pub fn backend() -> extenddb_storage::Backend {
    extenddb_storage::Backend {
        name: "sqlite",
        bootstrapper: sqlite_bootstrapper_factory,
        storage_config: config::deserialize_config,
        operations: &operations::SqliteOperationsEngine,
        settings_store: sqlite_settings_store_factory,
        management_store: sqlite_management_store_factory,
        diagnostics_store: sqlite_diagnostics_store_factory,
        server_components: sqlite_server_components_factory,
        catalog_migrations: &migrations::SqliteCatalogMigrations,
    }
}

use extenddb_storage::diagnostics::DiagnosticsStore;
use extenddb_storage::diagnostics_store::DiagnosticsStoreError;
use extenddb_storage::management_store::{ManagementStore, SettingsStore};
use extenddb_storage::management_store_factory::ManagementStoreError;
use extenddb_storage::settings_store::SettingsStoreError;

use crate::sqlite_util::sqlite_url;

/// Open a small catalog-only pool for the settings/diagnostics factories,
/// with the pragmas of every SQLite pool. With `write` the pool opens the
/// file for writing whatever `mode` the location gives, and it sets the file
/// modes the engine sets. With `write` false the pool opens the file
/// read-only, as a status read does: nothing in the file changes (no journal
/// mode switch, no mode change) and a missing file is not created.
pub(crate) async fn catalog_pool(
    connection_string: &str,
    write: bool,
) -> Result<sqlx::SqlitePool, String> {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(4)
        .after_connect(move |conn, _| {
            Box::pin(async move { crate::sqlite_util::set_connection_pragmas(conn, write).await })
        });
    if write {
        return crate::file_mode::connect(connection_string, pool, true).await;
    }
    let options: sqlx::sqlite::SqliteConnectOptions = sqlite_url(connection_string)
        .parse()
        .map_err(|e: sqlx::Error| e.to_string())?;
    pool.connect_with(options.read_only(true))
        .await
        .map_err(|e| e.to_string())
}

// ── Bootstrapper ───────────────────────────────────────────────────────

fn sqlite_bootstrapper_factory(
    config_path: String,
    cli_args: Vec<String>,
) -> futures::future::BoxFuture<
    'static,
    Result<
        Box<dyn extenddb_storage::bootstrapper::Bootstrapper>,
        extenddb_storage::error::StorageError,
    >,
> {
    Box::pin(async move {
        let store = SqliteBootstrapper::from_config(&config_path, &cli_args).await?;
        Ok(Box::new(store) as Box<dyn extenddb_storage::bootstrapper::Bootstrapper>)
    })
}

// ── Operations engine ──────────────────────────────────────────────────

// ── Config deserializer ────────────────────────────────────────────────

// ── Settings store factory ─────────────────────────────────────────────

fn sqlite_settings_store_factory(
    connection_string: &str,
) -> futures::future::BoxFuture<'static, Result<Box<dyn SettingsStore>, SettingsStoreError>> {
    let connection_string = connection_string.to_owned();
    Box::pin(async move {
        let pool = catalog_pool(&connection_string, true)
            .await
            .map_err(|e| SettingsStoreError::ConnectionFailed(e.to_string()))?;
        Ok(Box::new(SqliteCatalogStore::new(pool)) as Box<dyn SettingsStore>)
    })
}

// ── Management store factory ───────────────────────────────────────────

fn sqlite_management_store_factory(
    connection_string: &str,
) -> futures::future::BoxFuture<'static, Result<Box<dyn ManagementStore>, ManagementStoreError>> {
    let connection_string = connection_string.to_owned();
    Box::pin(async move {
        let pool = catalog_pool(&connection_string, true)
            .await
            .map_err(|e| ManagementStoreError::ConnectionFailed(e.to_string()))?;
        Ok(Box::new(SqliteCatalogStore::new(pool)) as Box<dyn ManagementStore>)
    })
}

// ── Diagnostics store factory ──────────────────────────────────────────

fn sqlite_diagnostics_store_factory(
    connection_string: &str,
) -> futures::future::BoxFuture<'static, Result<Box<dyn DiagnosticsStore>, DiagnosticsStoreError>> {
    let connection_string = connection_string.to_owned();
    Box::pin(async move {
        // Read-only: the diagnostics read the catalog and write nothing.
        let pool = catalog_pool(&connection_string, false)
            .await
            .map_err(|e| DiagnosticsStoreError::ConnectionFailed(e.to_string()))?;
        Ok(Box::new(SqliteCatalogStore::new(pool)) as Box<dyn DiagnosticsStore>)
    })
}

// ── Server components factory ──────────────────────────────────────────

use std::sync::Arc;

use extenddb_auth::CredentialStore;
use extenddb_storage::migrations::MigrationError;
use extenddb_storage::server_components::{
    BackendError, KeySource, ServerComponents, load_secret_keys,
};

use crate::hooks::SqliteRuntimeHooks;

pub(crate) fn sqlite_server_components_factory(
    config: &(dyn extenddb_storage::config::StorageConfig + 'static),
    region: &str,
    mut options: extenddb_storage::server_components::ServerComponentsOptions,
) -> futures::future::BoxFuture<'static, Result<ServerComponents, BackendError>> {
    let db_path = config.connection_config().to_owned();
    let pool_size = config.max_connections();
    let region = region.to_owned();
    let key_source = std::mem::take(&mut options.key_source);
    Box::pin(async move {
        // An in-memory catalog is new at each start, so no command of
        // another process can have switched it to a KEK file.
        if matches!(key_source, KeySource::Kek(_))
            && matches!(serve_lock::database_file(&db_path), Ok(None))
        {
            return Err(BackendError::InitializationFailed(
                "an in-memory SQLite catalog cannot use [auth.encryption] key_file: the catalog \
                 is created at each start and has no key ring; unset key_file, or store the \
                 catalog in a database file"
                    .to_owned(),
            ));
        }
        // One server per database file, taken before the database is opened:
        // startup recovery below assumes no other server is using it, and a
        // migration holds the same lock. A file database only; an in-memory
        // one belongs to this process alone. A command reading beside a
        // server (`options.beside_server`) takes no lock and runs none of
        // the recovery: the file is a served database and the server owns
        // both.
        let serve_lock = if options.beside_server {
            // The catalog's status is still read, on a read-only
            // connection: a catalog this binary cannot serve (behind, or
            // ahead with a migration that is not additive) is reported as
            // the server would report it, not as a missing table.
            match migrations::catalog_status(&db_path)
                .await
                .map_err(BackendError::Catalog)?
            {
                extenddb_storage::migrations::CatalogStatus::Current { .. }
                | extenddb_storage::migrations::CatalogStatus::AheadCompatible { .. } => {}
                status => {
                    return Err(BackendError::Catalog(MigrationError::Status(status)));
                }
            }
            None
        } else {
            serve_lock::ServeLock::try_acquire_for_location(&db_path)
                .map_err(|failure| {
                    BackendError::Catalog(match failure {
                        serve_lock::LockFailure::Held(m) => MigrationError::Locked(m),
                        serve_lock::LockFailure::Failed(m) => MigrationError::Store(m),
                    })
                })?
                .map(|lock| {
                    tracing::debug!("holding serve lock {}", lock.path().display());
                    std::sync::Arc::new(lock)
                })
        };
        // The catalog's status is read before the engine opens the file, so
        // a server that refuses has written nothing. `serve` has applied a
        // catalog behind this binary already when its startup policy says
        // to; a dev build creates a catalog in a missing or empty file.
        let dev = options.bootstrap_if_uninitialized;
        if let Some(lock) = &serve_lock {
            migrations::prepare_for_serve(&db_path, options.release, lock, dev)
                .await
                .map_err(BackendError::Catalog)?;
        }
        let mut engine = SqliteEngine::new_for_server(
            &db_path,
            pool_size,
            options.max_concurrent_jobs,
            &region,
            options.max_item_size_bytes,
        )
        .await
        .map_err(|e| BackendError::ConnectionFailed {
            backend: "sqlite".to_owned(),
            details: e.to_string(),
        })?;
        if options.beside_server {
            return components_of(engine, &db_path, key_source).await;
        }

        // An in-memory database exists only on the engine's single
        // connection, so its catalog is created there, by the runner, every
        // time the server starts.
        let in_memory = engine.in_memory;
        if in_memory {
            let report = migrations::migrate_in_memory(&engine.pool, &db_path, options.release)
                .await
                .map_err(BackendError::Catalog)?;
            migrations::log_report(&report);
        }

        // The rows a server needs that `init` writes on a production
        // deployment: written here for an in-memory database and in a dev
        // build, which need no `init`. Each row is written only when absent.
        if in_memory || dev {
            let admin_user = std::env::var_os("EXTENDDB_ADMIN_USER");
            let admin_password = std::env::var_os("EXTENDDB_ADMIN_PASSWORD");
            let printed_user = admin_user
                .as_deref()
                .and_then(std::ffi::OsStr::to_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("admin")
                .to_owned();
            if let Some(password) = engine
                .bootstrap_dev_rows(admin_user, admin_password)
                .await
                .map_err(|e| BackendError::InitializationFailed(e.to_string()))?
            {
                let user = printed_user.as_str();
                let durability = if in_memory {
                    "In-memory backend: ephemeral admin credentials (lost on restart)"
                } else {
                    "Bootstrapped file backend: admin credentials (stored in the database)"
                };
                println!("\n  {durability}\n  Username: {user}\n  Password: {password}\n");
            }
        }

        // A command that writes under the serve lock (`backup purge
        // --confirm`, `options.startup_recovery` off) holds the file alone
        // and resolves what it needs itself (the reconciler's duties with a
        // zero window; its take of the maintenance claim takes over any row
        // under the lock): none of the server's recovery below runs, so the
        // command exits with none of it half done.
        if !options.startup_recovery {
            engine.serve_lock = serve_lock;
            return components_of(engine, &db_path, key_source).await;
        }

        // Recover any in-flight control-plane transitions from a prior run.
        match engine.process_control_plane_transitions().await {
            Ok(transitions) => {
                for (name, transition) in &transitions {
                    tracing::info!("Recovered table '{name}': {transition}");
                }
            }
            Err(e) => tracing::error!("Failed to recover control plane transitions: {e}"),
        }

        // A restore the previous run left mid-copy: one process serves this
        // file, so its owner is gone. Age every RUNNING job record so the
        // engine's reconciler acts on it on its first cycle rather than
        // after the stale window: a store-backed (`manifest`) record is
        // taken over and resumed, an in-catalog (`legacy`) one is failed and
        // its target removed. Before the server takes requests, so no
        // restore of this process can be in flight. A backup the previous
        // run left CREATING is reported to the reconciler by
        // `abandoned_creating_backups` without a step here: no task of this
        // process holds its slot.
        match engine.expire_restore_job_heartbeats().await {
            Ok(aged) => {
                for (name, kind) in &aged {
                    let duty = match kind {
                        extenddb_storage::backup_catalog::RestoreKind::Manifest => {
                            "the reconciler resumes it (a store-backed restore)"
                        }
                        extenddb_storage::backup_catalog::RestoreKind::Legacy => {
                            "the reconciler removes it (an in-catalog restore)"
                        }
                    };
                    tracing::warn!(
                        "table '{name}': its restore did not finish before the last shutdown; \
                         {duty}"
                    );
                }
            }
            Err(e) => tracing::error!("Failed to mark interrupted restores: {e}"),
        }

        // A maintenance claim (`backup purge`) the previous holder left: one
        // process has this file, so the holder is dead whatever the row's
        // heartbeat says, and the row would otherwise make the jobs refuse
        // for the whole stale window.
        match engine.clear_maintenance_claim().await {
            Ok(Some(holder)) => tracing::warn!(
                "the maintenance claim held by {holder} was left behind; cleared (one process \
                 serves this file, so its holder is gone)"
            ),
            Ok(None) => {}
            Err(e) => tracing::error!("Failed to clear a left-behind maintenance claim: {e}"),
        }

        // Rebuild any GSI left mid-backfill (status CREATING) by a prior crash.
        match engine.reconcile_incomplete_gsis().await {
            Ok(n) if n > 0 => tracing::info!("Reconciled {n} incomplete GSI(s) at startup"),
            Ok(_) => {}
            Err(e) => tracing::error!("Failed to reconcile incomplete GSIs: {e}"),
        }

        // Same for a vector index. A separate pass rather than a shared one, because
        // the two live in different catalog tables and are built by different code;
        // a failure to reconcile one must not skip the other.
        match engine.reconcile_incomplete_vector_indexes().await {
            Ok(n) if n > 0 => {
                tracing::info!("Reconciled {n} incomplete vector index(es) at startup");
            }
            Ok(_) => {}
            Err(e) => tracing::error!("Failed to reconcile incomplete vector indexes: {e}"),
        }

        engine.serve_lock = serve_lock;
        components_of(engine, &db_path, key_source).await
    })
}

/// The server components around an opened engine: the catalog and
/// credential stores over a second pool on the same file (the engine's own
/// connection for an in-memory database, whose data lives only there),
/// sharing the one key holder `key_source` loads, and the runtime hooks.
async fn components_of(
    engine: SqliteEngine,
    db_path: &str,
    key_source: KeySource,
) -> Result<ServerComponents, BackendError> {
    let in_memory = engine.in_memory;
    let control_plane_notify = engine.control_plane_notify();
    let engine = Arc::new(engine);

    // Catalog + auth queries: a file-backed database opens a dedicated
    // catalog pool over the same file; an in-memory database must reuse the
    // engine's single shared connection (its data lives only there).

    let catalog_pool = if in_memory {
        engine.pool.clone()
    } else {
        catalog_pool(db_path, true)
            .await
            .map_err(|e| BackendError::ConnectionFailed {
                backend: "sqlite".to_owned(),
                details: format!("catalog pool: {e}"),
            })?
    };

    let keys = load_secret_keys(&SqliteCatalogStore::new(catalog_pool.clone()), key_source).await?;

    // The catalog store writes through the second pool over the same
    // file, so its writers must hold the SAME lock instance as the
    // engine's (design decision D1); an unshared lock would leave the two
    // pools contending at the SQLite level, where a slow commit exhausts
    // a concurrent writer's busy_timeout ("database is locked" -> 500).
    // For an in-memory database the pools are one and the sharing is
    // harmless. The credential store only reads and needs no lock.
    let catalog_store: Arc<dyn extenddb_storage::CatalogStore> =
        Arc::new(SqliteCatalogStore::with_secret_keys(
            catalog_pool.clone(),
            keys.clone(),
            Arc::clone(&engine.write_lock),
        ));
    let credential_store: Arc<dyn CredentialStore> =
        Arc::new(SqliteCredentialStore::new(catalog_pool, keys));

    let runtime_hooks = Box::new(SqliteRuntimeHooks {
        engine: engine.clone(),
        control_plane_notify,
    });

    Ok(ServerComponents {
        engine,
        catalog_store,
        credential_store,
        runtime_hooks: Some(runtime_hooks),
    })
}

#[cfg(all(test, unix))]
mod serve_lock_tests {
    /// The server factory itself takes the lock: a second server on the same
    /// file fails to start while the first is up, and starts once it is gone.
    #[tokio::test]
    async fn a_second_server_on_one_file_is_refused() {
        let dir = std::env::temp_dir().join(format!(
            "extenddb-serve-lock-factory-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        let config = crate::config::SqliteConfig {
            path: dir.join("db.sqlite").to_string_lossy().into_owned(),
            pool_size: 2,
        };
        let mut options = extenddb_storage::server_components::ServerComponentsOptions::default();
        options.bootstrap_if_uninitialized = true;
        let first = super::sqlite_server_components_factory(&config, "us-east-1", options.clone())
            .await
            .expect("first server");
        let Err(err) =
            super::sqlite_server_components_factory(&config, "us-east-1", options.clone()).await
        else {
            panic!("a second server on the same file started");
        };
        assert!(
            err.to_string().contains("another extenddb process"),
            "{err}"
        );
        drop(first);
        let again = super::sqlite_server_components_factory(&config, "us-east-1", options)
            .await
            .expect("starts once the first is gone");
        drop(again);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A maintenance claim a killed `backup purge` left (its row's heartbeat
    /// young) is cleared when a server starts on the file: under the serve
    /// lock no holder can be alive, so the jobs' check answers free at once
    /// rather than after the stale window.
    #[tokio::test]
    async fn a_server_start_clears_a_left_behind_maintenance_claim() {
        let dir = std::env::temp_dir().join(format!(
            "extenddb-serve-clears-claim-{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&dir).expect("dir");
        let config = crate::config::SqliteConfig {
            path: dir.join("db.sqlite").to_string_lossy().into_owned(),
            pool_size: 2,
        };
        let mut options = extenddb_storage::server_components::ServerComponentsOptions::default();
        options.bootstrap_if_uninitialized = true;
        let stale = std::time::Duration::from_secs(300);
        let first = super::sqlite_server_components_factory(&config, "us-east-1", options.clone())
            .await
            .expect("first server");
        let claim = first
            .engine
            .maintenance_claim("purge on this host (pid 1)", stale)
            .await
            .expect("claim");
        assert!(
            first
                .engine
                .check_maintenance_claim(stale)
                .await
                .expect("check")
        );
        // The holder dies without releasing: the row stays, heartbeat young.
        drop(claim);
        drop(first);

        let second = super::sqlite_server_components_factory(&config, "us-east-1", options)
            .await
            .expect("starts once the first is gone");
        assert!(
            !second
                .engine
                .check_maintenance_claim(stale)
                .await
                .expect("check"),
            "the claim a dead holder left is cleared at startup, not honoured for the window"
        );
        // The claim is free to a new holder at once.
        let taken = second
            .engine
            .maintenance_claim("purge on this host (pid 2)", stale)
            .await
            .expect("a new holder takes the cleared claim");
        taken.release().await.expect("release");
        drop(second);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
