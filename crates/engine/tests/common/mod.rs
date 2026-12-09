// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The file-backed `SqliteEngine` and the [`OperationContext`] that the
//! export tests of this directory run the handlers on.

#![allow(dead_code)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use extenddb_core::limits::LimitsConfig;
use extenddb_engine::{AuthorizedKeyInfo, BackupRuntime, OperationContext};
use extenddb_storage::server_components::ServerComponentsOptions;
use extenddb_storage_sqlite::SqliteConfig;
use tempfile::TempDir;

pub const REGION: &str = "us-east-1";

/// A context on a file-backed `SqliteEngine` under `base`, in the account
/// the engine bootstrapped, exporting to `root` under `limits`.
pub async fn context(base: &Path, root: &Path, limits: LimitsConfig) -> OperationContext {
    let config = SqliteConfig {
        path: base.join("catalog.sqlite").display().to_string(),
        pool_size: 2,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(&config, REGION, {
        let mut options = ServerComponentsOptions::default();
        options.bootstrap_if_uninitialized = true;
        options.release = "test";
        options
    })
    .await
    .unwrap_or_else(|e| panic!("server components: {e:?}"));
    let account_id = components
        .catalog_store
        .default_account_id()
        .await
        .unwrap()
        .expect("the bootstrapped account");
    // A table is created ACTIVE, so the export finds it without a worker.
    components
        .catalog_store
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .unwrap();
    OperationContext {
        storage: components.engine,
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(limits),
        region: Arc::from(REGION),
        account_id: Arc::from(account_id),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(vec![Arc::new(root.canonicalize().unwrap())]),
        authorized_key_info: AuthorizedKeyInfo::new(),
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        bulk: None,
        bulk_authorizer: None,
        bulk_principal: None,
        table_key_info_lookup: None,
        metrics: Arc::new(extenddb_core::metrics::MetricsCollector::new()),
        item_authorizer: None,
    }
}

/// A fresh `0755` directory under the temp dir, removed when dropped.
///
/// The temp dir is canonicalized first. The export root is passed
/// canonicalized and the export path is checked against it as written, so a
/// temp dir reached through a symlink (`/var` on macOS) would put the export
/// path outside the root. The mode is set so that `private_modes` sees the
/// mode it expects under umask 0.
pub fn scratch(name: &str) -> TempDir {
    let dir = tempfile::Builder::new()
        .prefix(&format!("extenddb-{name}-"))
        .tempdir_in(std::env::temp_dir().canonicalize().unwrap())
        .unwrap();
    set_mode(dir.path(), 0o755);
    dir
}

pub fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

pub fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}
