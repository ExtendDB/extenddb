// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Storage configuration for the SQLite backend (`[storage.sqlite]`).

use std::any::Any;

use extenddb_storage::config::StorageConfig;
use serde::Deserialize;

/// SQLite backend configuration.
///
/// `path` is the database file location; `:memory:` selects an ephemeral
/// in-memory database. `pool_size` bounds the connection pool (writes are
/// serialized by the engine regardless). File databases clamp this to at least
/// two connections so a backup reader can coexist with its batched writer, and
/// log at info when they do. A backup holds its reader connection for its whole
/// duration, so `pool_size >= 3` keeps a running backup from contending with
/// ordinary requests for connections. The process has `pool_size / 2 - 1`
/// server slots (integer division, at least 1, at most 16: 4 for the default
/// of 10, and 1 for every `pool_size` of 5 or less; this is the one statement
/// of the formula, `backup::backup_server_slot_count` computes it), shared by
/// backups and table snapshots: each running backup and each open snapshot
/// stream (file-backed or in-memory) holds one. A snapshot or a `CreateBackup`
/// that finds no slot free is refused at once with `LimitExceededException`,
/// so no backup runs while snapshots hold every slot. With one slot, one held
/// snapshot refuses every `CreateBackup` for as long as it is open. A server
/// with `backup.max_concurrent_jobs` over the slot count raises a file-backed
/// `pool_size` to `2 * (max_concurrent_jobs + 1)` (10 at the default of 4,
/// which is the default pool; 34 at most, where the 16-slot cap is reached),
/// logging a warning that names both numbers, so the slot never refuses a job
/// the engine's permit admitted (`backup::pool_size_for_jobs` computes it);
/// an in-memory database has one connection and one slot whatever the jobs.
/// Running backups hold one connection each for their read snapshot plus one
/// shared writer (`n` backups hold `n + 1`), so from `pool_size` 4 up a flood
/// of backups leaves at least half the pool to other requests; with 2 or 3
/// the one admitted backup holds two of them.
#[derive(Debug, Clone, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
pub struct SqliteConfig {
    #[serde(default = "default_path")]
    pub path: String,
    // Environment overrides (EXTENDDB__STORAGE__SQLITE__POOL_SIZE=4) reach
    // this deserializer as strings; accept both forms (issue #539).
    #[serde(
        default = "default_pool_size",
        deserialize_with = "extenddb_storage::config::string_coerce::u32"
    )]
    pub pool_size: u32,
}

impl Default for SqliteConfig {
    fn default() -> Self {
        Self {
            path: default_path(),
            pool_size: default_pool_size(),
        }
    }
}

/// The compiled-in default database location.
///
/// With the `memory` feature the default is `:memory:`, producing an ephemeral,
/// bootstrap-on-serve deployment with no file on disk. Otherwise the default is
/// a file in the working directory.
fn default_path() -> String {
    if cfg!(feature = "memory") {
        ":memory:".to_owned()
    } else {
        "extenddb.sqlite".to_owned()
    }
}

fn default_pool_size() -> u32 {
    10
}

impl StorageConfig for SqliteConfig {
    fn connection_config(&self) -> &str {
        &self.path
    }

    fn database_file(&self) -> Option<std::path::PathBuf> {
        crate::serve_lock::database_file(&self.path).ok().flatten()
    }

    fn database_location(&self) -> Result<Option<std::path::PathBuf>, String> {
        crate::serve_lock::database_file(&self.path)
    }

    fn max_connections(&self) -> u32 {
        self.pool_size
    }

    fn max_catalog_connections(&self) -> u32 {
        // Single SQLite file — catalog and data share one connection pool.
        self.pool_size
    }

    fn clone_box(&self) -> Box<dyn StorageConfig> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Deserialize a `[storage.sqlite]` TOML table into a boxed `StorageConfig`.
pub fn deserialize_config(table: &toml::Table) -> Result<Box<dyn StorageConfig>, String> {
    let mut config: SqliteConfig = extenddb_storage::config::parse_table(table, "sqlite")?;
    config.path = resolve_path(config.path);
    Ok(Box::new(config))
}

/// Resolve a relative database file path to absolute, against the current
/// working directory.
///
/// This runs at config load — before `serve` daemonizes. Daemonization changes
/// the process working directory, so a relative `path` would otherwise resolve
/// differently (or fail to open) in the daemonized child. In-memory and URI
/// paths are left untouched.
fn resolve_path(path: String) -> String {
    if path.contains(":memory:") || path.starts_with("file:") || path.starts_with("sqlite:") {
        return path;
    }
    let p = std::path::Path::new(&path);
    if p.is_absolute() {
        return path;
    }
    match std::env::current_dir() {
        Ok(cwd) => cwd.join(p).to_string_lossy().into_owned(),
        Err(_) => path,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let c = SqliteConfig::default();
        #[cfg(not(feature = "memory"))]
        assert_eq!(c.path, "extenddb.sqlite");
        #[cfg(feature = "memory")]
        assert_eq!(c.path, ":memory:");
        assert_eq!(c.pool_size, 10);
        assert_eq!(c.max_connections(), 10);
        assert_eq!(c.max_catalog_connections(), 10);
    }

    #[cfg(feature = "memory")]
    #[test]
    fn memory_feature_defaults_to_in_memory() {
        assert_eq!(SqliteConfig::default().path, ":memory:");
        assert_eq!(default_path(), ":memory:");
    }

    #[test]
    fn deserialize_full() {
        let mut t = toml::Table::new();
        t.insert("path".into(), toml::Value::String(":memory:".into()));
        t.insert("pool_size".into(), toml::Value::Integer(4));
        let boxed = deserialize_config(&t).expect("parse");
        assert_eq!(boxed.connection_config(), ":memory:");
        assert_eq!(boxed.max_connections(), 4);
    }

    #[test]
    fn deserialize_rejects_unknown_field() {
        let mut t = toml::Table::new();
        t.insert("bogus".into(), toml::Value::Integer(1));
        assert!(deserialize_config(&t).is_err());
    }

    /// Issue #539: `EXTENDDB__STORAGE__SQLITE__POOL_SIZE=4` arrives in the
    /// `[storage.sqlite]` table as the string "4".
    #[test]
    fn deserialize_accepts_pool_size_in_string_form() {
        let mut t = toml::Table::new();
        t.insert("path".into(), toml::Value::String(":memory:".into()));
        t.insert("pool_size".into(), toml::Value::String("4".into()));
        let boxed = deserialize_config(&t).expect("string-valued pool_size must parse");
        assert_eq!(boxed.max_connections(), 4);
    }

    #[test]
    fn deserialize_rejects_a_pool_size_that_is_not_a_number() {
        let mut t = toml::Table::new();
        t.insert("pool_size".into(), toml::Value::String("four".into()));
        let err = deserialize_config(&t).expect_err("non-numeric pool_size must be rejected");
        assert_eq!(
            err,
            "Failed to parse sqlite config: pool_size: invalid u32 value \"four\": invalid digit \
             found in string"
        );
    }
}
