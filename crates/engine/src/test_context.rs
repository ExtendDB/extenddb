// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The storage engine and the [`OperationContext`] that the engine's unit
//! tests build: an empty in-memory SQLite database, a context on a given
//! engine with no item authorizer and no authorized keys, and a context on
//! a bootstrapped SQLite catalog.

use std::sync::Arc;

use extenddb_core::limits::LimitsConfig;
use extenddb_storage::StorageEngine;
use extenddb_storage::server_components::ServerComponentsOptions;
use extenddb_storage_sqlite::{SqliteConfig, SqliteEngine};
use tempfile::TempDir;

use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext};

/// A storage engine on an empty in-memory SQLite database.
pub(crate) async fn memory_engine() -> Arc<dyn StorageEngine> {
    Arc::new(
        SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("an in-memory database opens"),
    )
}

/// A context on `storage` for `account_id` in us-east-1, with the default
/// limits, no item authorizer and no authorized keys.
pub(crate) fn context_on(storage: Arc<dyn StorageEngine>, account_id: &str) -> OperationContext {
    OperationContext {
        storage,
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(account_id),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: AuthorizedKeyInfo::new(),
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

/// A context on a bootstrapped SQLite catalog in `dir`, where a table is
/// created ACTIVE.
pub(crate) async fn catalog_context(dir: &TempDir) -> OperationContext {
    let config = SqliteConfig {
        path: dir.path().join("catalog.sqlite").display().to_string(),
        pool_size: 2,
    };
    let mut options = ServerComponentsOptions::default();
    options.bootstrap_if_uninitialized = true;
    options.release = "test";
    let components =
        (extenddb_storage_sqlite::backend().server_components)(&config, "us-east-1", options)
            .await
            .unwrap_or_else(|e| panic!("server components: {e:?}"));
    let account_id = components
        .catalog_store
        .default_account_id()
        .await
        .unwrap()
        .expect("the bootstrapped account");
    components
        .catalog_store
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .unwrap();
    context_on(components.engine, &account_id)
}
