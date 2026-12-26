// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Configuration types and loading for ExtendDB.
//!
//! Owns [`AppConfig`] and its subsections, config-file loading, redaction
//! helpers, and runtime-path helpers (PID file). This crate is
//! backend-agnostic: it depends only on the `extenddb-storage` trait surface
//! (never on a concrete backend), so both `extenddb-server` (for `serve`) and
//! the CLI/app layer can depend on it without pulling in a backend or forming
//! a dependency cycle.

use std::ffi::OsString;
use std::path::PathBuf;

use extenddb_core::limits::LimitsConfig;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    #[serde(default)]
    pub server: ServerConfig,
    pub storage: StorageConfig,
    /// Auth provider configuration. `provider = "builtin"` for `SigV4` with
    /// local credential store. The server refuses to start with `provider = "none"`.
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    /// The knobs backup and restore jobs read ([`backup::BackupConfig`]).
    #[serde(default)]
    pub backup: backup::BackupConfig,
    /// Import configuration. Lists allowed source directories for import
    /// operations. If empty or absent, imports are denied (secure default).
    #[serde(default, rename = "import")]
    pub import_config: ImportExportPathConfig,
    /// Export configuration. Lists allowed destination directories for export
    /// operations. If empty or absent, exports are denied (secure default).
    #[serde(default, rename = "export")]
    pub export_config: ImportExportPathConfig,
    /// Maximum import file size in bytes. Defaults to 10 GB.
    pub max_import_bytes: Option<u64>,
    /// Path to the rendered documentation directory (`/console/docs`).
    pub docs_dir: Option<String>,
    /// Deprecated: single root for both import and export. Superseded by
    /// `[import]` and `[export]` sections. If set and the new sections are
    /// empty, this value is used for both import and export paths.
    pub import_export_root: Option<String>,
}

/// Configuration for import or export allowed paths.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ImportExportPathConfig {
    /// Allowed directories. All file paths are canonicalized and must resolve
    /// under one of these roots. Symlinks escaping a root are rejected.
    ///
    /// An environment override carries one string, so
    /// `EXTENDDB__IMPORT__PATHS="/data/in,/data/shared"` is split on commas,
    /// each item trimmed and empty items dropped (issue #539); see
    /// `extenddb_storage::config::string_coerce::string_list`.
    #[serde(
        default,
        deserialize_with = "extenddb_storage::config::string_coerce::string_list"
    )]
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_region")]
    pub region: String,
    /// Directory for runtime files (PID file). Defaults to `~/.extenddb/run`.
    #[serde(default = "default_run_dir")]
    pub run_dir: String,
    /// TLS configuration. When enabled, the server serves HTTPS.
    #[serde(default)]
    pub tls: TlsConfig,
    /// Enable provisioned throughput throttling via token buckets.
    /// When `None` or `false`, all requests are allowed regardless of capacity.
    pub throttling_enabled: Option<bool>,
    /// Seconds a connection may take to deliver its request headers, and
    /// seconds a request body may go without delivering data, before the
    /// server closes the connection. Bounds how long a stalled or malicious
    /// client can hold a connection open. The same value bounds how long a
    /// request waits for one of the server's request slots before it is
    /// answered `ServiceUnavailable` without running. Default 30.
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// What `serve` does with a catalog that is behind this binary: refuse
    /// it, or apply its pending migrations before it serves. `refuse` by
    /// default, `apply` in a dev-mode build. `serve --migrate` sets `apply`
    /// for one run.
    #[serde(default = "catalog_upgrade::default_catalog_upgrade")]
    pub catalog_upgrade: CatalogUpgrade,
    /// Seconds `serve` waits under `catalog_upgrade = "apply"` for the
    /// migration lock and for running servers before it exits 6 (default
    /// 60, at most 86400).
    #[serde(default = "catalog_upgrade::default_catalog_upgrade_lock_timeout")]
    pub catalog_upgrade_lock_timeout: u64,
    /// Developer mode only: a single comma-separated string of bare host names
    /// (no port, scheme or wildcard). The dev-mode host guard serves a browser
    /// request, and any request to `/management` or `/metrics`, only under an
    /// IP address, `localhost`, a `.localhost` name or one of these names.
    /// `extenddb.sample.toml` describes the setting. A production build does
    /// not use the value, but an array or a table still stops it at startup.
    #[serde(default)]
    pub dev_allowed_hosts: Option<String>,
    /// Run `serve` in the foreground, as `serve --foreground` does: no
    /// daemon, logs to stderr, and a PID file only with `--write-pid-file`.
    /// The flag turns foreground mode on whatever this says; the flag's
    /// absence leaves the choice to this key. Default `false`.
    #[serde(default)]
    pub foreground: bool,
}

fn default_request_timeout_secs() -> u64 {
    30
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: default_bind_addr(),
            port: default_port(),
            region: default_region(),
            run_dir: default_run_dir(),
            tls: TlsConfig::default(),
            throttling_enabled: None,
            request_timeout_secs: default_request_timeout_secs(),
            catalog_upgrade: catalog_upgrade::default_catalog_upgrade(),
            catalog_upgrade_lock_timeout: catalog_upgrade::default_catalog_upgrade_lock_timeout(),
            dev_allowed_hosts: None,
            foreground: false,
        }
    }
}

impl ServerConfig {
    /// Operator-facing warnings for server settings that work but cost
    /// something: today a `region` outside `[a-z0-9-]`, under which
    /// `CreateBackup` is refused (see
    /// [`extenddb_storage::config::server_region_warning`]). Shown in the
    /// `serve` banner; the same warning is logged when the storage components
    /// are created.
    #[must_use]
    pub fn startup_warnings(&self) -> Vec<extenddb_storage::config::StartupWarning> {
        extenddb_storage::config::server_region_warning(&self.region)
            .into_iter()
            .collect()
    }
}

/// TLS configuration for HTTPS.
///
/// TLS is always enabled. The `enabled` field is accepted for backward
/// compatibility but the server refuses to start if set to `false`.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// TLS is mandatory. Accepted for backward compatibility; the server
    /// refuses to start if explicitly set to `false`.
    #[serde(default = "default_tls_enabled")]
    pub enabled: bool,
    /// Path to the TLS certificate file (PEM). Defaults to `~/.extenddb/tls/cert.pem`.
    #[serde(default = "default_tls_cert_path")]
    pub cert_path: String,
    /// Path to the TLS private key file (PEM). Defaults to `~/.extenddb/tls/key.pem`.
    #[serde(default = "default_tls_key_path")]
    pub key_path: String,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            cert_path: default_tls_cert_path(),
            key_path: default_tls_key_path(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct StorageConfig {
    /// Storage backend selector (e.g. "postgres").
    pub backend: String,
    /// Backend-specific configuration (trait object).
    config: Box<dyn extenddb_storage::config::StorageConfig>,
}

impl StorageConfig {
    /// Get the connection configuration string for this backend.
    ///
    /// Delegates to the backend-specific config trait object. This wrapper
    /// provides a clean API without exposing the trait object to callers.
    pub fn connection_config(&self) -> &str {
        self.config.connection_config()
    }

    /// Get the maximum connections for data operations.
    pub fn max_connections(&self) -> u32 {
        self.config.max_connections()
    }

    /// Get the maximum connections for catalog operations.
    pub fn max_catalog_connections(&self) -> u32 {
        self.config.max_catalog_connections()
    }

    /// Get the explicit data-pool override, if one was configured.
    pub fn max_connections_override(&self) -> Option<u32> {
        self.config.max_connections_override()
    }

    /// Get the explicit catalog-pool override, if one was configured.
    pub fn max_catalog_connections_override(&self) -> Option<u32> {
        self.config.max_catalog_connections_override()
    }

    /// Get operator-facing warnings for non-default storage settings.
    pub fn startup_warnings(&self) -> Vec<extenddb_storage::config::StartupWarning> {
        self.config.startup_warnings()
    }

    /// The local file the database lives in, when the backend's database is
    /// one file on this host ([`extenddb_storage::config::StorageConfig::database_file`]).
    #[must_use]
    pub fn database_file(&self) -> Option<PathBuf> {
        self.config.database_file()
    }

    /// [`Self::database_file`] with the reason a location names no usable
    /// file ([`extenddb_storage::config::StorageConfig::database_location`]).
    ///
    /// # Errors
    ///
    /// The backend's reason the location is not usable.
    pub fn database_location(&self) -> Result<Option<PathBuf>, String> {
        self.config.database_location()
    }

    /// Get a reference to the underlying trait object for factory calls.
    pub fn as_trait(&self) -> &(dyn extenddb_storage::config::StorageConfig + 'static) {
        &*self.config
    }

    /// Make the file paths of the backend's section absolute against `cwd`
    /// ([`extenddb_storage::config::StorageConfig::make_paths_absolute`]).
    pub fn make_paths_absolute(&mut self, cwd: &std::path::Path) {
        self.config.make_paths_absolute(cwd);
    }

    /// Set the node's instance identifier on the underlying config.
    ///
    /// Backends that need a per-node identity read this via
    /// [`extenddb_storage::config::StorageConfig::instance_id`]. Call this
    /// before passing the config to the backend factory.
    pub fn set_instance_id(&mut self, instance_id: &str) {
        self.config.set_instance_id(instance_id);
    }
}

impl<'de> serde::Deserialize<'de> for StorageConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error;

        // Deserialize into a raw TOML value first
        let value: toml::Value = toml::Value::deserialize(deserializer)?;

        // The installed backend is authoritative: it supplies the name used to
        // locate its `[storage.<name>]` section. The file's `backend` key is
        // therefore optional, and when present it is validated against the
        // compiled-in backend rather than used to choose one. A binary contains
        // exactly one backend, so a mismatch is an operator error worth naming
        // instead of silently ignoring.
        let backend = extenddb_storage::backend_name().ok_or_else(|| {
            D::Error::custom("no storage backend installed (set_backend was not called)")
        })?;

        if let Some(requested) = value.get("backend").and_then(|v| v.as_str())
            && requested != backend
        {
            return Err(D::Error::custom(format!(
                "[storage] backend = \"{requested}\" does not match this binary's \
                 compiled-in backend \"{backend}\". This binary can only serve \
                 \"{backend}\"; either remove the key or install the \
                 extenddb-{requested} binary."
            )));
        }

        if let Some(table) = value.as_table() {
            check_storage_keys(table, backend, installed_backend_section)
                .map_err(D::Error::custom)?;
        }

        // Get the backend-specific table (e.g., [storage.postgres])
        let backend_table: &toml::Table = value
            .get(backend)
            .and_then(|v| v.as_table())
            .ok_or_else(|| {
                D::Error::custom(format!("Missing [storage.{backend}] section in config"))
            })?;

        // Hand the section to the installed backend's deserializer.
        let config = extenddb_storage::config::deserialize_storage_config(backend_table)
            .map_err(D::Error::custom)?;

        Ok(StorageConfig {
            backend: backend.to_owned(),
            config,
        })
    }
}

/// The section names a `[storage]` table may hold besides `backend`: one
/// for each storage backend. A file carries the sections of the other
/// backends too, and the installed backend reads only its own.
const STORAGE_BACKEND_SECTIONS: [&str; 4] = ["postgres", "sqlite", "mongodb", "cassandra"];

/// Refuse a key of `[storage]` that is neither `backend` nor the section of a
/// backend (issue #1638). A table written one level too high, such as
/// `[storage.tls]` for `[storage.cassandra.tls]`, would otherwise be dropped
/// without a word. `section` is the backend's section deserializer, asked
/// whether the nested hint names a section that exists.
fn check_storage_keys(
    table: &toml::Table,
    backend: &str,
    section: fn(&toml::Table) -> Result<(), String>,
) -> Result<(), String> {
    for (key, value) in table {
        if key == "backend" || key == backend || STORAGE_BACKEND_SECTIONS.contains(&key.as_str()) {
            continue;
        }
        let hint = if looks_like_backend_name(key, backend) {
            format!("; did you mean [storage.{backend}]?")
        } else if value.is_table() && has_section(key, section) {
            format!("; did you mean [storage.{backend}.{key}]?")
        } else {
            String::new()
        };
        return Err(format!(
            "unknown key `{key}` in [storage]; it accepts `backend` and the \
             [storage.postgres|sqlite|mongodb|cassandra] sections{hint}"
        ));
    }
    Ok(())
}

/// The installed backend's deserializer of its `[storage.<backend>]` section.
fn installed_backend_section(table: &toml::Table) -> Result<(), String> {
    extenddb_storage::config::deserialize_storage_config(table).map(drop)
}

/// Whether the backend section that `section` reads has a table named `key`,
/// such as `tls` in `[storage.cassandra]`, so that the nested hint names only
/// a section that exists. `section` is asked with `{ key = {} }`: it refuses a
/// key it does not have with "unknown field" and a key that is not a table
/// with "invalid type", while for a table it succeeds or reports a missing
/// field.
fn has_section(key: &str, section: fn(&toml::Table) -> Result<(), String>) -> bool {
    let mut probe = toml::Table::new();
    probe.insert(key.to_owned(), toml::Value::Table(toml::Table::new()));
    match section(&probe) {
        Ok(()) => true,
        Err(e) => e.contains("missing field"),
    }
}

/// Whether `key` reads as a misspelled backend section name, such as
/// `postgresql`, `mongo`, `sqlite3` or `cass`: it starts with a backend name,
/// or is a prefix of one at least four characters long.
fn looks_like_backend_name(key: &str, backend: &str) -> bool {
    let key = key.to_ascii_lowercase();
    STORAGE_BACKEND_SECTIONS
        .iter()
        .chain(std::iter::once(&backend))
        .any(|name| key.starts_with(name) || (key.len() >= 4 && name.starts_with(key.as_str())))
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfig {
    /// Auth provider: `"builtin"` (`SigV4` + IAM policies). The `"none"` value
    /// is no longer accepted at startup — the server refuses to start without
    /// authentication enabled.
    #[serde(default = "default_provider")]
    pub provider: String,
    /// Configuration for the in-memory auth/authz caches. Optional; defaults
    /// apply when absent.
    #[serde(default)]
    pub cache: AuthCacheConfigToml,
    /// Where the key that encrypts stored secrets comes from
    /// (`[auth.encryption]`). Optional; without it the server uses the
    /// catalog key.
    #[serde(default)]
    pub encryption: EncryptionConfig,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            provider: default_provider(),
            cache: AuthCacheConfigToml::default(),
            encryption: EncryptionConfig::default(),
        }
    }
}

/// Configuration for the in-memory auth/authz caches (`[auth.cache]` section).
///
/// Each `*_seconds` field has a sensible default; operators only need to
/// override values when they want to deviate from the docs. The configuration
/// is static — values are read once at startup.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthCacheConfigToml {
    /// Master switch. When `false`, all caches operate in pass-through mode
    /// (fall through to the underlying store on every request) — useful as a
    /// kill switch during incident response.
    #[serde(default = "default_cache_enabled")]
    pub enabled: bool,
    /// Hard TTL: cached values older than this trigger a fresh load.
    #[serde(default = "default_cache_ttl_seconds")]
    pub ttl_seconds: u64,
    /// Soft TTL: cached values older than this trigger a background refresh
    /// while still returning the cached value to the caller.
    #[serde(default = "default_cache_soft_ttl_seconds")]
    pub soft_ttl_seconds: u64,
    /// TTL applied to negative results (`Ok(None)` from the loader). Typically
    /// shorter than `ttl_seconds` so newly-created entities become visible
    /// quickly.
    #[serde(default = "default_cache_negative_ttl_seconds")]
    pub negative_ttl_seconds: u64,
    /// Maximum entries per cache. When exceeded, LRU eviction kicks in.
    #[serde(default = "default_cache_max_entries")]
    pub max_entries: u64,
}

impl Default for AuthCacheConfigToml {
    fn default() -> Self {
        Self {
            enabled: default_cache_enabled(),
            ttl_seconds: default_cache_ttl_seconds(),
            soft_ttl_seconds: default_cache_soft_ttl_seconds(),
            negative_ttl_seconds: default_cache_negative_ttl_seconds(),
            max_entries: default_cache_max_entries(),
        }
    }
}

fn default_cache_enabled() -> bool {
    true
}
fn default_cache_ttl_seconds() -> u64 {
    60
}
fn default_cache_soft_ttl_seconds() -> u64 {
    30
}
fn default_cache_negative_ttl_seconds() -> u64 {
    5
}
fn default_cache_max_entries() -> u64 {
    10_000
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default = "default_log_format")]
    pub format: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            format: default_log_format(),
        }
    }
}

fn default_bind_addr() -> String {
    "127.0.0.1".to_owned()
}
fn default_port() -> u16 {
    18443
}
fn default_region() -> String {
    "us-east-1".to_owned()
}
fn default_run_dir() -> String {
    std::env::var("HOME").map_or_else(
        |_| "/tmp".to_owned(),
        |home| format!("{home}/.extenddb/run"),
    )
}

pub use extenddb_storage::config::{absolute_path, expand_tilde};

fn default_tls_enabled() -> bool {
    true
}
fn default_tls_cert_path() -> String {
    std::env::var("HOME").map_or_else(
        |_| "/tmp/extenddb-cert.pem".to_owned(),
        |home| format!("{home}/.extenddb/tls/cert.pem"),
    )
}
fn default_tls_key_path() -> String {
    std::env::var("HOME").map_or_else(
        |_| "/tmp/extenddb-key.pem".to_owned(),
        |home| format!("{home}/.extenddb/tls/key.pem"),
    )
}
fn default_provider() -> String {
    "builtin".to_owned()
}
fn default_log_level() -> String {
    "info".to_owned()
}
fn default_log_format() -> String {
    "pretty".to_owned()
}

/// Effective TLS state for a loaded config.
///
/// A `dev-mode` build always serves plain HTTP on loopback regardless of the
/// configured `server.tls.enabled` (which defaults to `true`). This is the
/// single source of truth so the server (`cmd_serve`) and the `manage` client
/// agree on the scheme; reading `config.server.tls.enabled` directly is a bug
/// in dev-mode builds.
#[must_use]
pub fn is_tls_enabled(config: &AppConfig) -> bool {
    serves_tls(&config.server.tls)
}

/// [`is_tls_enabled`] for the TLS section alone: whether a server with this
/// section loads its certificate and key.
#[must_use]
pub fn serves_tls(tls: &TlsConfig) -> bool {
    tls.enabled && !cfg!(feature = "dev-mode")
}

/// Load `AppConfig` from a config file (optional) and environment variables.
///
/// # Errors
///
/// Returns an error if the config file exists but is malformed, if the name
/// or value of an `EXTENDDB__` variable is not UTF-8, or if environment
/// variable values cannot be deserialized.
pub fn load(config_path: &str) -> anyhow::Result<AppConfig> {
    let config = config::Config::builder()
        .add_source(config::File::with_name(config_path).required(false))
        .add_source(ProcessEnvironment)
        .build()
        .map_err(file_error)?;
    validated(config.try_deserialize()?)
}

/// Check only the keys of `[storage]`, from the file at `config_path` (when it
/// exists) and the `EXTENDDB__STORAGE__*` variables, as [`load`] reads them.
/// For a command that does not load the whole configuration, such as `init
/// --backend`, which writes a new file: a table such as `[storage.tls]` is
/// refused there too rather than dropped (issue #1638).
///
/// # Errors
///
/// The file does not parse, no backend is installed, or `[storage]` holds a
/// key other than `backend` and the backend sections.
pub fn check_storage_section(config_path: &str) -> anyhow::Result<()> {
    let config = config::Config::builder()
        .add_source(config::File::with_name(config_path).required(false))
        .add_source(ProcessEnvironment)
        .build()
        .map_err(file_error)?;
    let storage: Option<toml::Table> = match config.get("storage") {
        Ok(table) => Some(table),
        Err(config::ConfigError::NotFound(_)) => None,
        Err(e) => return Err(e.into()),
    };
    let Some(storage) = storage else {
        return Ok(());
    };
    let backend = extenddb_storage::backend_name()
        .ok_or_else(|| anyhow::anyhow!("no storage backend installed"))?;
    check_storage_keys(&storage, backend, installed_backend_section).map_err(anyhow::Error::msg)
}

/// A config file that does not parse, described without the text of the line:
/// the `config` crate's message quotes it, and the line may hold a password or
/// a connection string.
fn file_error(error: config::ConfigError) -> anyhow::Error {
    let config::ConfigError::FileParse { uri, cause } = &error else {
        return error.into();
    };
    let content = uri
        .as_deref()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .unwrap_or_default();
    let detail = match cause.downcast_ref::<toml::de::Error>() {
        Some(toml_error) => extenddb_storage::config::redact::toml_error_text(&content, toml_error),
        None => uri
            .as_deref()
            .and_then(|path| syntax_error_text(path, &cause.to_string()))
            .unwrap_or_else(|| "the file does not parse (the line is not shown)".to_owned()),
    };
    match uri {
        Some(path) => anyhow::anyhow!("{detail} in {path}"),
        None => anyhow::anyhow!("{detail}"),
    }
}

/// The kind and position of a JSON, YAML or RON syntax error, from the text
/// the parser's error prints, with nothing the parser took from the file.
///
/// The format is the file's extension, the one the `config` crate chose the
/// parser by. `None` for any other format (JSON5 and INI quote the line) and
/// for a message that does not have the shape described below, so a caller
/// falls back to a text that names no position.
fn syntax_error_text(path: &str, cause: &str) -> Option<String> {
    let extension = std::path::Path::new(path)
        .extension()?
        .to_str()?
        .to_ascii_lowercase();
    match extension.as_str() {
        "json" => json_error_text(cause),
        "yaml" | "yml" => yaml_error_text(cause),
        "ron" => ron_error_text(cause),
        _ => None,
    }
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

/// `<kind> at line L column C`, which names no text of the file.
fn json_error_text(cause: &str) -> Option<String> {
    let (kind, position) = cause.rsplit_once(" at line ")?;
    let (line, column) = position.split_once(" column ")?;
    (is_number(line) && is_number(column)).then(|| format!("{kind} at line {line} column {column}"))
}

/// `<kind> at byte B line L column C`. Two kinds repeat the file: an
/// unexpected character, and a duplicated key with the key.
fn yaml_error_text(cause: &str) -> Option<String> {
    let (kind, position) = cause.rsplit_once(" at byte ")?;
    let (byte, position) = position.split_once(" line ")?;
    let (line, column) = position.split_once(" column ")?;
    if !(is_number(byte) && is_number(line) && is_number(column)) {
        return None;
    }
    let kind = if kind.ends_with(": duplicated key in mapping") {
        "duplicated key in mapping"
    } else if kind.starts_with("unexpected character") {
        "unexpected character"
    } else {
        kind
    };
    Some(format!("{kind} at byte {byte} line {line} column {column}"))
}

/// What the RON parser says about a syntax error when the message holds no
/// text of the file.
const RON_KINDS: [&str; 22] = [
    "Unexpected end of RON",
    "Expected opening `[`",
    "Expected closing `]`",
    "Expected boolean",
    "Expected comma",
    "Expected char",
    "Expected float",
    "Unexpected underscore in float",
    "Expected integer",
    "Expected option",
    "Expected closing `)`",
    "Expected opening `{`",
    "Expected colon",
    "Expected closing `}`",
    "Expected opening `(`",
    "Expected unit",
    "Expected string",
    "Expected end of string",
    "Expected identifier",
    "Unclosed block comment",
    "Unexpected leading underscore in an integer",
    "Non-whitespace trailing characters",
];

/// `L:C: <kind>`. A kind that is not in [`RON_KINDS`] may quote the file (an
/// unexpected byte, an identifier), so only the position is kept.
fn ron_error_text(cause: &str) -> Option<String> {
    let (line, rest) = cause.split_once(':')?;
    let (column, kind) = rest.split_once(": ")?;
    if !(is_number(line) && is_number(column)) {
        return None;
    }
    if RON_KINDS.contains(&kind) {
        Some(format!("{line}:{column}: {kind}"))
    } else {
        Some(format!(
            "{line}:{column}: syntax error (the text is not shown)"
        ))
    }
}

/// The prefix and separator of setting variables: `EXTENDDB__SERVER__PORT` sets `server.port`.
const ENV_PREFIX: &str = "EXTENDDB";
const ENV_SEPARATOR: &str = "__";

/// The `EXTENDDB__*` variables of `vars` as a configuration source.
fn environment(vars: config::Map<String, String>) -> config::Environment {
    config::Environment::with_prefix(ENV_PREFIX)
        .separator(ENV_SEPARATOR)
        .source(Some(vars))
}

/// The process environment as a configuration source. The config crate's own
/// read of the environment panics on a name or value that is not UTF-8. This
/// source reads it with [`collect_vars`] when the config is built, where the
/// crate reads it, so a malformed config file is reported before a variable.
#[derive(Debug)]
struct ProcessEnvironment;

impl config::Source for ProcessEnvironment {
    fn clone_into_box(&self) -> Box<dyn config::Source + Send + Sync> {
        Box::new(Self)
    }

    fn collect(&self) -> Result<config::Map<String, config::Value>, config::ConfigError> {
        collect_vars(std::env::vars_os())
    }
}

/// The configuration values of `vars`, an environment in its order. A
/// variable whose name does not start with `EXTENDDB__` in any letter case, as
/// the config crate compares it, is skipped, whatever bytes it holds. An
/// `EXTENDDB__` variable whose name or value is not UTF-8 is an error that
/// names it. When two variables set one setting, the later one wins.
fn collect_vars(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> Result<config::Map<String, config::Value>, config::ConfigError> {
    let prefix = [ENV_PREFIX, ENV_SEPARATOR].concat();
    let mut settings = config::Map::new();
    for (name, value) in vars {
        if !name
            .as_encoded_bytes()
            .get(..prefix.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(prefix.as_bytes()))
        {
            continue;
        }
        // The `Debug` form quotes the name and escapes its bytes that are not
        // UTF-8 and its control characters.
        #[allow(clippy::unnecessary_debug_formatting)]
        let (Some(text), Some(value)) = (name.to_str(), value.to_str()) else {
            return Err(config::ConfigError::Message(format!(
                "environment variable {name:?} is not valid UTF-8; every {prefix} variable is a \
                 setting, and a setting must be UTF-8 text. Unset it, or give it a UTF-8 name \
                 and value."
            )));
        };
        let var = config::Map::from([(text.to_owned(), value.to_owned())]);
        settings.extend(config::Source::collect(&environment(var))?);
    }
    Ok(settings)
}

/// The cross-field checks a deserialized config still has to pass, and the
/// paths made absolute while the working directory is still the shell's.
fn validated(mut config: AppConfig) -> anyhow::Result<AppConfig> {
    config.backup.validate().map_err(|e| anyhow::anyhow!(e))?;
    if let Ok(cwd) = std::env::current_dir() {
        config.backup.make_paths_absolute(&cwd);
        config.storage.make_paths_absolute(&cwd);
    }
    Ok(config)
}

/// Load `AppConfig` entirely from built-in defaults and environment variables,
/// with no config file.
///
/// Supports zero-config `serve` in dev-mode builds: the installed backend's
/// `[storage.<name>]` section is synthesized empty, so every storage field
/// takes its default (for the SQLite dev build that is the in-memory path).
/// Server defaults are loopback + port 18443, satisfying the dev-mode
/// loopback guard. `EXTENDDB__*` environment overrides still apply on top.
///
/// A backend whose storage config has required fields fails deserialization
/// here with that field named, which is correct: such a backend cannot run
/// without a config file.
///
/// # Errors
///
/// Returns an error if no backend is installed, if the name or value of an
/// `EXTENDDB__` variable is not UTF-8, or if environment variable values
/// cannot be deserialized.
pub fn load_builtin_defaults() -> anyhow::Result<AppConfig> {
    let backend = extenddb_storage::backend_name()
        .ok_or_else(|| anyhow::anyhow!("no storage backend installed"))?;
    let storage_section = format!("[storage.{backend}]\n");
    let config = config::Config::builder()
        .add_source(config::File::from_str(
            &storage_section,
            config::FileFormat::Toml,
        ))
        .add_source(ProcessEnvironment)
        .build()?;
    validated(config.try_deserialize()?)
}

/// Redact password from a connection string for safe logging (REQ-LOG-002).
///
/// Uses the backend-specific operations engine to handle different connection
/// string formats (`PostgreSQL`). With no engine registered nothing tells
/// which part is secret, so the string is not shown.
#[must_use]
pub fn redact_password(conn: &str) -> String {
    extenddb_storage::operations::redact_connection_string(conn)
        .unwrap_or_else(|_| "***".to_owned())
}

/// Return the current OS username, falling back to given default username: e.g. `"postgres"`.
#[must_use]
pub fn whoami(default: &str) -> String {
    std::env::var("USER").unwrap_or_else(|_| default.to_owned())
}

/// Validate that a string is safe to use as a database identifier for DDL.
///
/// Delegates to the backend-specific operations engine. Rejects strings
/// containing characters unsafe for `format!`-based DDL where parameterized
/// queries are not supported (e.g. `CREATE DATABASE`, `DROP DATABASE`).
///
/// # Errors
///
/// Returns an error describing the invalid character found.
pub fn validate_identifier(name: &str, label: &str) -> anyhow::Result<()> {
    extenddb_storage::operations::validate_identifier(name, label)
        .map_err(|e| anyhow::anyhow!("{e:?}"))
}

/// PID file path for a given port and run directory.
///
/// Used by `serve` (write) and `status`/`stop` (read).
#[must_use]
pub fn pid_file_path(run_dir: &str, port: u16) -> PathBuf {
    PathBuf::from(format!("{run_dir}/extenddb-{port}.pid"))
}

/// PID file path using the default run directory. Used by `status` when
/// no config file is loaded.
#[must_use]
pub fn pid_file_path_default(port: u16) -> PathBuf {
    pid_file_path(&ServerConfig::default().run_dir, port)
}

pub mod backup;
mod catalog_upgrade;
pub use catalog_upgrade::{CatalogUpgrade, MAX_CATALOG_UPGRADE_LOCK_TIMEOUT};

mod display;
mod encryption;
pub use display::{MASK, build_config_entries, should_redact};
pub use encryption::EncryptionConfig;

#[cfg(test)]
mod sample_toml_support;
#[cfg(test)]
mod sample_toml_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "redact_password_tests.rs"]
mod redact_password_tests;
