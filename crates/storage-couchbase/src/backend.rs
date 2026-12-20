// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The [`Backend`] value ExtendDB installs.
//!
//! This is the whole registration surface. The published manual still describes
//! an `inventory`-based mechanism; that was removed in favour of an explicit
//! `set_backend()` call from a thin bin, because linker-dependent registration
//! failed invisibly when a binary did not reference the backend crate.

use std::sync::Arc;

use extenddb_storage::Backend;
use extenddb_storage::hooks::{ServerRuntimeHooks, WorkerContext};
use extenddb_storage::server_components::ServerComponents;

use crate::authn::GuardedCredentialStore;
use crate::bootstrap::{CouchbaseBootstrapper, CouchbaseDiagnostics, CouchbaseOperations};
use crate::catalog::CouchbaseCatalogStore;
use crate::config::CouchbaseStorageConfig;
use crate::engine::CouchbaseEngine;

/// Runtime hooks: spawns the TTL sweeper (`ttl_worker`) once the server is up.
struct CouchbaseRuntimeHooks {
    engine: Arc<CouchbaseEngine>,
    region: Arc<str>,
    /// The redacted data store (`couchbase://***@hosts/bucket`), for the serve
    /// banner's `data_db=` line — hosts and bucket, never credentials (#179).
    data_store: String,
}

#[async_trait::async_trait]
impl ServerRuntimeHooks for CouchbaseRuntimeHooks {
    async fn spawn_workers(&self, ctx: &WorkerContext) -> Vec<tokio::task::JoinHandle<()>> {
        // Wire the metrics collector into the engine now that it exists (the
        // engine was constructed earlier, in server_components). This lets the
        // data path record query-transaction latency, errors and CAS retries.
        self.engine.set_metrics(ctx.metrics.clone());
        // Once per start: the descending twin of every sort-capable index that
        // predates the twins (`migrate` returns before its data step on a
        // current catalog, so this is where an existing deployment gets them).
        let engine = self.engine.clone();
        tokio::spawn(async move {
            match engine.ensure_desc_twins().await {
                Ok(0) => {}
                Ok(n) => tracing::info!("Couchbase backend: created {n} descending twin index(es)"),
                Err(e) => tracing::warn!("Couchbase backend: descending twin check failed: {e}"),
            }
        });
        let engine = self.engine.clone();
        let metrics = ctx.metrics.clone();
        let region = self.region.clone();
        let shutdown = ctx.shutdown.clone();
        let ttl = tokio::spawn(async move {
            crate::ttl_worker::ttl_cleanup_worker(engine, metrics, region, shutdown).await;
        });
        tracing::info!("Couchbase backend: TTL sweeper spawned");

        // The reindex reconciler: drains data.reindex_queue (populated by an
        // Eventing function on out-of-band writes) and rebuilds the derived
        // `_xdb` index columns so external edits — Couchbase Mobile / Sync
        // Gateway, other SDKs — don't leave the GSIs stale.
        let engine = self.engine.clone();
        let shutdown = ctx.shutdown.clone();
        let reindex = tokio::spawn(async move {
            crate::reindex::reindex_worker(engine, shutdown).await;
        });
        tracing::info!("Couchbase backend: reindex reconciler spawned");

        // The table janitor: finishes DeleteTable cleanups from their
        // tombstones once no instance can still write under the dead table id.
        let engine = self.engine.clone();
        let shutdown = ctx.shutdown.clone();
        let janitor = tokio::spawn(async move {
            crate::engine::table_janitor_worker(engine, shutdown).await;
        });
        tracing::info!("Couchbase backend: table janitor spawned");

        // The GSI reconcile worker: the delayed pass that repairs the derived
        // columns of writes racing an UpdateTable that added a GSI.
        let engine = self.engine.clone();
        let shutdown = ctx.shutdown.clone();
        let gsi = tokio::spawn(async move {
            crate::engine::gsi_reconcile_worker(engine, shutdown).await;
        });
        tracing::info!("Couchbase backend: GSI reconcile worker spawned");

        // The storage watchdog (CB-02): replaces the SDK connection when KV stops
        // answering, and (opt-in) exits the process if storage stays unreachable.
        let conn = self.engine.conn.clone();
        let shutdown = ctx.shutdown.clone();
        let watchdog = tokio::spawn(async move {
            conn.run_watchdog(shutdown).await;
        });
        tracing::info!("Couchbase backend: storage watchdog spawned");

        // The cluster-clock sampler: its own loop, so the offset stays current
        // when the watchdog is disabled.
        let conn = self.engine.conn.clone();
        let shutdown = ctx.shutdown.clone();
        let clock_sync = tokio::spawn(async move {
            conn.run_clock_sync(shutdown).await;
        });
        tracing::info!("Couchbase backend: cluster-clock sampler spawned");

        // The node heartbeat: the rolling-upgrade gate of stream generations
        // reads it ([`crate::node_heartbeat`]).
        let conn = self.engine.conn.clone();
        let shutdown = ctx.shutdown.clone();
        let heartbeat = tokio::spawn(async move {
            crate::node_heartbeat::heartbeat_worker(conn, shutdown).await;
        });
        tracing::info!("Couchbase backend: node heartbeat spawned");

        vec![ttl, reindex, janitor, gsi, watchdog, clock_sync, heartbeat]
    }

    fn backend_info(&self) -> Option<String> {
        // Upstream prints this as the serve banner's `data_db=`, so it must name
        // the data store (redacted connection string: hosts + bucket, no
        // credentials), not the worker list (#179).
        Some(self.data_store.clone())
    }
}

/// Construct the Couchbase backend.
///
/// Handed to `extenddb_storage::set_backend` exactly once, from `main`.
pub fn backend() -> Backend {
    Backend {
        name: "couchbase",

        catalog_migrations: &crate::migrations::MIGRATIONS,

        bootstrapper: |config_path, cli_args| {
            let config_path = config_path.to_string();
            let cli_args = cli_args.to_vec();
            Box::pin(async move {
                let bs = CouchbaseBootstrapper::from_config(&config_path, &cli_args).await?;
                Ok(Box::new(bs) as Box<dyn extenddb_storage::bootstrapper::Bootstrapper>)
            })
        },

        storage_config: |table| {
            let config = CouchbaseStorageConfig::from_table(table)?;
            Ok(Box::new(config) as Box<dyn extenddb_storage::config::StorageConfig>)
        },

        operations: &CouchbaseOperations,

        settings_store: |connection_string| {
            let connection_string = connection_string.to_string();
            Box::pin(async move {
                let conn = crate::conn::CouchbaseConn::from_url(&connection_string)
                    .await
                    .map_err(|e| {
                        extenddb_storage::settings_store::SettingsStoreError::ConnectionFailed(
                            e.to_string(),
                        )
                    })?;
                // Under ExtendDB main the `settings` CLI masks secret values itself
                // (`should_redact`), and the key commands read the `encryption_key`
                // row through this store: masked here, `encryption-key status` found
                // the mask where it expected a key. The pinned release's CLI does not
                // mask, so that build keeps the masking store.
                let store = CouchbaseCatalogStore::new(conn);
                Ok(Box::new(store)
                    as Box<
                        dyn extenddb_storage::management_store::SettingsStore,
                    >)
            })
        },

        // Catalog-only management store (used by `migrate`): the same catalog
        // store, which already implements `ManagementStore`.
        management_store: |connection_string| {
            let connection_string = connection_string.to_string();
            Box::pin(async move {
                let conn = crate::conn::CouchbaseConn::from_url(&connection_string)
                    .await
                    .map_err(|e| {
                        extenddb_storage::management_store_factory::ManagementStoreError::ConnectionFailed(
                            e.to_string(),
                        )
                    })?;
                Ok(Box::new(CouchbaseCatalogStore::new(conn))
                    as Box<
                        dyn extenddb_storage::management_store::ManagementStore,
                    >)
            })
        },

        diagnostics_store: |connection_string| {
            let connection_string = connection_string.to_string();
            Box::pin(async move {
                let conn = crate::conn::CouchbaseConn::from_url(&connection_string)
                    .await
                    .map_err(|e| {
                        extenddb_storage::diagnostics_store::DiagnosticsStoreError::ConnectionFailed(
                            e.to_string(),
                        )
                    })?;
                Ok(Box::new(CouchbaseDiagnostics::new(conn))
                    as Box<dyn extenddb_storage::diagnostics::DiagnosticsStore>)
            })
        },

        // NOTE: the second parameter is the AWS *region*, not a connection
        // string. The connection string comes from the config.
        server_components: |config, region, opts| {
            let connection_string = config.connection_config().to_string();
            let region: Arc<str> = Arc::from(region);
            Box::pin(async move {
                let _ = &opts;

                // Under ExtendDB main the key holder comes from the catalog
                // (the catalog key, or a ring opened by the command's key file).
                let conn = crate::conn::CouchbaseConn::from_url(&connection_string)
                    .await
                    .map_err(|e| {
                        extenddb_storage::server_components::BackendError::ConnectionFailed {
                            backend: "couchbase".into(),
                            details: e.to_string(),
                        }
                    })?;
                // A catalog whose storage format a newer build wrote is refused before
                // any key is loaded or anything served (CB-52). The default build does
                // the same in `CouchbaseConn::for_server`, with the version and ledger
                // checks ExtendDB's runner does here.
                crate::storage_format::check(&conn)
                    .await
                    .map_err(|details| {
                        extenddb_storage::server_components::BackendError::InitializationFailed(
                            details,
                        )
                    })?;
                let keys = extenddb_storage::server_components::load_secret_keys(
                    &CouchbaseCatalogStore::new(conn.clone()),
                    opts.key_source.clone(),
                )
                .await?;
                let engine = Arc::new(CouchbaseEngine::new(conn.clone()).with_region(&region));
                let data_store = crate::bootstrap::redact(&connection_string);
                Ok(ServerComponents {
                    engine: engine.clone(),
                    catalog_store: Arc::new(
                        CouchbaseCatalogStore::new(conn.clone()).with_keys(keys.clone()),
                    ),
                    credential_store: Arc::new(
                        GuardedCredentialStore::new(conn.clone()).with_keys(keys),
                    ),
                    runtime_hooks: Some(Box::new(CouchbaseRuntimeHooks {
                        engine,
                        region,
                        data_store,
                    })),
                })
            })
        },
    }
}
