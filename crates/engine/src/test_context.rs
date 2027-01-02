// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The storage engine and the [`OperationContext`] that the engine's unit
//! tests build: an empty in-memory SQLite database, a context on a given
//! engine with no item authorizer and no authorized keys, and a context on
//! a bootstrapped SQLite catalog. Also the [`Warnings`] subscriber, which
//! keeps the warnings a test's thread logs.

use std::sync::{Arc, Mutex};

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
    catalog_context_with(dir, &[]).await
}

/// [`catalog_context`] with the catalog `settings` set as well, for example
/// `index_propagation_delay_ms` 0 so a write applies its GSI rows at once.
pub(crate) async fn catalog_context_with(
    dir: &TempDir,
    settings: &[(&str, &str)],
) -> OperationContext {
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
    for (key, value) in settings {
        components
            .catalog_store
            .set_setting(key, value)
            .await
            .unwrap();
    }
    context_on(components.engine, &account_id)
}

/// The warnings logged on this thread while the guard [`Warnings::capture`]
/// returns is held, one line each: the message, then the other fields as
/// ` name=value`.
#[derive(Clone, Default)]
pub(crate) struct Warnings(Arc<Mutex<Vec<String>>>);

impl Warnings {
    /// Make a `Warnings` this thread's default subscriber until the guard is
    /// dropped.
    pub(crate) fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let warnings = Self::default();
        let guard = tracing::subscriber::set_default(warnings.clone());
        (warnings, guard)
    }

    pub(crate) fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut line = String::new();
        event.record(&mut Line(&mut line));
        self.0.lock().unwrap().push(line);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Writes an event's message first, whatever the order the fields come in,
/// and each other field as ` name=value`.
struct Line<'a>(&'a mut String);

impl tracing::field::Visit for Line<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        if field.name() == "message" {
            self.0.insert_str(0, &format!("{value:?}"));
        } else {
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }
}
