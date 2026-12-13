// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `serve` library entrypoint.
//!
//! A backend's thin `main` loads config, binds the listening socket, and then
//! calls [`serve`] to run the server. There is no backend selection: `serve`
//! assembles server components from the single backend installed via
//! [`set_backend`](extenddb_storage::set_backend), wires the auth/authz/table-key
//! caches and [`AppState`](crate::AppState), spawns the generic + backend workers,
//! and serves until shutdown. Daemonization, PID-file creation, and CLI argument
//! handling stay in the app/CLI layer that calls this function.

use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use std::path::PathBuf;

use extenddb_config as config;
use extenddb_storage::CancellationToken;
#[cfg(unix)]
use syslog_tracing::{Facility, Options, Syslog};
use tracing_subscriber::{
    EnvFilter, Layer, fmt, fmt::writer::BoxMakeWriter, layer::SubscriberExt, reload,
    util::SubscriberInitExt,
};

use crate::AppState;
use crate::registration::WorkerControl;
use crate::workers;

/// Build provenance of the deployed binary.
///
/// The library crates cannot read the bin's `build.rs` environment variables or
/// its package version, so the thin `main` passes them in. Surfaced by
/// `extenddb version`, the startup banner, and the console version string.
///
/// String fields are `&'static str` because every value originates from a
/// compile-time `env!` and is baked into the binary. Declaring the true
/// lifetime up front means the values can later be stored beyond the call (in
/// a struct, a metrics label, a spawned task) without a breaking signature
/// change.
#[derive(Debug, Clone, Copy)]
pub struct BuildInfo {
    /// Package version of the deployed binary (e.g. `env!("CARGO_PKG_VERSION")`
    /// from the bin crate — not from a library crate, whose version may drift).
    pub version: &'static str,
    /// Git commit hash of the build (e.g. `env!("EXTENDDB_GIT_HASH")`): the
    /// full SHA in release images and in builds from crates.io, the short form
    /// in local builds.
    pub git_hash: &'static str,
    /// Build timestamp (e.g. `env!("EXTENDDB_BUILD_TIME")`).
    pub build_time: &'static str,
    /// Whether deterministic MongoDB backfill test hooks are compiled in.
    pub test_hooks_enabled: bool,
}

/// Where the server writes its log output.
///
/// This is the library's whole view of the deployment model: it decides where
/// logs go and nothing else. Whether the process daemonized, runs under a
/// container, or is supervised by systemd is the caller's concern.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogTarget {
    /// Write logs to the POSIX syslog. Used by the daemonized deployment, where
    /// stderr is `/dev/null` after the double fork.
    Syslog,
    /// Write logs to stderr, for a container or process supervisor that
    /// captures the process's own streams.
    Stderr,
}

impl LogTarget {
    /// Short label for the startup banner.
    const fn label(self) -> &'static str {
        match self {
            Self::Syslog => "syslog",
            Self::Stderr => "stderr",
        }
    }
}

/// Everything [`serve`] needs to run a server.
///
/// Marked `#[non_exhaustive]`, so construct it with [`ServeParams::new`] and the
/// `with_*` methods rather than a struct literal — new fields can then be added
/// without breaking third-party backends.
#[non_exhaustive]
pub struct ServeParams {
    /// Parsed application configuration.
    pub app_config: config::AppConfig,
    /// Already-bound listening socket. The caller binds before daemonizing so
    /// port conflicts surface on stderr before the parent exits. The listening
    /// port is read from this socket, so it cannot disagree with it.
    pub listener: TcpListener,
    /// Where to write the PID file, or `None` to write none.
    ///
    /// `None` suits a supervised deployment: the supervisor owns the process,
    /// and skipping the file means no writable run directory is needed, so the
    /// root filesystem can be read-only. `extenddb status` and `extenddb stop`
    /// locate the file by convention, so a caller that wants them to work should
    /// pass the conventional path from `extenddb_config::pid_file_path`.
    pub pid_file: Option<PathBuf>,
    /// Where log output is written.
    pub log_target: LogTarget,
    /// Build provenance of the deployed binary.
    pub build: BuildInfo,
    /// Developer mode: serve plain HTTP, open authorization for authenticated
    /// callers (SigV4 still verified), and seed the well-known dev credential.
    /// Only a `dev-mode` build of the app crate ever sets this, and it enforces
    /// the loopback-only bind before handing over the listener.
    pub dev_mode: bool,
    /// Skip the ±15 minute `X-Amz-Date` check (`EXTENDDB_DEV_IGNORE_CLOCK_SKEW`).
    /// Ignored unless `dev_mode` is also set.
    pub ignore_clock_skew: bool,
    /// The config file `serve` was started with, named in the command a
    /// catalog refusal prints. `None` when it started from built-in defaults.
    pub config_path: Option<String>,
}

impl ServeParams {
    /// Create parameters that log to syslog (the daemon default).
    #[must_use]
    pub fn new(
        app_config: config::AppConfig,
        listener: TcpListener,
        pid_file: Option<PathBuf>,
        build: BuildInfo,
    ) -> Self {
        Self {
            app_config,
            listener,
            pid_file,
            log_target: LogTarget::Syslog,
            build,
            dev_mode: false,
            ignore_clock_skew: false,
            config_path: None,
        }
    }

    /// Send log output to `target` instead of the syslog default.
    #[must_use]
    pub fn with_log_target(mut self, target: LogTarget) -> Self {
        self.log_target = target;
        self
    }

    /// Enable developer mode (plain HTTP, open authorization, seeded dev
    /// credential). The caller is responsible for the loopback-only bind.
    #[must_use]
    pub fn with_dev_mode(mut self, dev_mode: bool) -> Self {
        self.dev_mode = dev_mode;
        self
    }

    /// Skip the ±15 minute `X-Amz-Date` check. Ignored unless dev mode is on.
    #[must_use]
    pub fn with_ignore_clock_skew(mut self, ignore_clock_skew: bool) -> Self {
        self.ignore_clock_skew = ignore_clock_skew;
        self
    }

    /// Name the config file in the command a catalog refusal prints.
    #[must_use]
    pub fn with_config_path(mut self, config_path: impl Into<String>) -> Self {
        self.config_path = Some(config_path.into());
        self
    }
}

/// `serve` stopped on the catalog's status before it opened the database:
/// the message names the status and the command that resolves it, and the
/// process should end with `exit_code` (the exit codes `migrate` and
/// `verify` use for the same status).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogRefusal {
    pub exit_code: u8,
    pub message: String,
}

impl std::fmt::Display for CatalogRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CatalogRefusal {}

/// The refusal for a catalog error the backend's factory returned, for
/// `serve` and for every command that opens the catalog through the factory
/// (`extenddb backup list` and `purge`): the message, with the command that
/// resolves the status, and the exit code `migrate` and `verify` use for it
/// (3 for a catalog behind this binary, 6 while a migration runs).
/// `serving` marks the refusal of `serve` itself, whose message for a catalog
/// behind this binary also names `serve --migrate`.
pub async fn catalog_refusal(
    error: &extenddb_storage::migrations::MigrationError,
    release: &'static str,
    app_config: &config::AppConfig,
    config_path: Option<&str>,
    serving: bool,
) -> CatalogRefusal {
    use extenddb_storage::migrations::{Target, advice, installed};
    // A server started without a config file (a dev server configured
    // by `EXTENDDB__` variables) advises `migrate` without one, which
    // reads the same variables. The backup clause names the data
    // store the catalog records.
    let target = Target::at(app_config.storage.connection_config());
    let named = match installed() {
        Some(migrations) => Target {
            data_store: migrations.data_store_name(&target).await,
            ..target
        },
        None => target,
    };
    let advice = advice::AdviceFor::new(
        release,
        config::redact_password(app_config.storage.connection_config()),
        installed(),
        &named,
        config_path,
    );
    let advice = if serving { advice.for_server() } else { advice };
    CatalogRefusal {
        exit_code: error.exit_code(),
        message: advice::error_message(error, &advice.advice()),
    }
}

/// `serve` stopped because the backend's serving registration was lost and
/// could not be taken again. It stopped through the shutdown path a signal
/// takes: the listener drained, the workers stopped and the PID file was
/// removed. The process should end with exit status 1; the message, which
/// `serve` has logged, says why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrationLost {
    pub message: String,
}

impl std::fmt::Display for RegistrationLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RegistrationLost {}

/// The largest `request_timeout_secs` the server accepts.
///
/// hyper adds the HTTP/1 header read timeout to `Instant::now()` once per
/// connection, and that addition panics on overflow, so a value near
/// `u64::MAX` panics the task of every connection the server accepts. A day
/// is longer than any pause a client takes between connecting and sending a
/// request, and it leaves the addition far from the overflow point.
const MAX_REQUEST_TIMEOUT_SECS: u64 = 86_400;

/// Check the `request_timeout_secs` value from the `[server]` section.
///
/// Returns the startup error message when the value is outside the accepted
/// range, so misconfiguration fails fast instead of reaching the listener.
pub fn check_request_timeout_secs(secs: u64) -> Result<(), String> {
    if secs == 0 {
        return Err(
            "Invalid [server] configuration: request_timeout_secs must be at least 1 \
                    (0 would close every connection before it could send a request)."
                .to_owned(),
        );
    }
    if secs > MAX_REQUEST_TIMEOUT_SECS {
        return Err(format!(
            "Invalid [server] configuration: request_timeout_secs must be at most \
             {MAX_REQUEST_TIMEOUT_SECS} (a day); the per-connection timers add it to the \
             current instant, and a larger value overflows that addition and panics the \
             connection task."
        ));
    }
    Ok(())
}

/// Run the ExtendDB server on the pre-bound listener in `params` until shutdown.
///
/// On any error before the HTTP server starts, and on [`RegistrationLost`]
/// after it stopped, the PID file is removed and a fatal message is written
/// to the configured [`LogTarget`].
///
/// The runtime this runs on must give its threads at least
/// [`crate::REQUEST_WORKER_STACK_SIZE`] of stack; see [`crate::start_server`].
///
/// # Errors
///
/// Returns an error if logging init, backend component creation, cache
/// configuration, path resolution, or the HTTP server fails.
pub async fn serve(params: ServeParams) -> anyhow::Result<()> {
    // The listener is the single source of truth for the port: it is already
    // bound, so reading it back cannot disagree with the caller's intent (and
    // resolves port 0 to the kernel-assigned port).
    let port = params
        .listener
        .local_addr()
        .map_err(|e| anyhow::anyhow!("Failed to read listener address: {e}"))?
        .port();

    // CB-27: Clean up PID file if serve fails before reaching the HTTP server
    // (e.g., backend connection failure). The PID file was already written by
    // the daemonize step in the caller.
    let pid_path = params.pid_file.clone();
    let log_target = params.log_target;
    let result = serve_inner(params, port).await;
    if let Err(ref e) = result {
        if let Some(ref path) = pid_path {
            remove_own_pid_file(path);
        }
        // P57 Bug 7: Log fatal errors where the operator will see them. After
        // daemonize, stderr is /dev/null so anyhow's error display is lost. Use
        // tracing if available, fall back to the raw writer if tracing isn't
        // initialized yet.
        tracing::error!("extenddb fatal: {e:#}");
        match log_target {
            LogTarget::Stderr => eprintln!("extenddb fatal: {e:#}"),
            LogTarget::Syslog => log_to_syslog_raw(&format!("extenddb fatal: {e:#}")),
        }
    }
    result
}

/// Remove the PID file at `path` only when it names this process: another
/// running server may hold the path when the two share a port number on
/// different addresses.
fn remove_own_pid_file(path: &std::path::Path) {
    if std::fs::read_to_string(path).is_ok_and(|s| s.trim() == std::process::id().to_string()) {
        let _ = std::fs::remove_file(path);
    }
}

/// The PID file a server writes and the lock it keeps on it.
struct PidFileGuard {
    /// The file this server owns, which `start_server` removes at shutdown.
    path: Option<PathBuf>,
    /// Keeps the lock on the file this process wrote; `None` when there is no
    /// file, or when `daemonize` holds the lock.
    lock: Option<std::fs::File>,
    /// The path and PID of a file another running process holds instead.
    held_by_other: Option<String>,
}

#[cfg(unix)]
fn take_pid_file(pid_file: Option<PathBuf>) -> anyhow::Result<PidFileGuard> {
    use crate::pid_file::Hold;

    let Some(path) = pid_file else {
        return Ok(PidFileGuard {
            path: None,
            lock: None,
            held_by_other: None,
        });
    };
    let hold = crate::pid_file::hold(&path)
        .map_err(|e| anyhow::anyhow!("Failed to write PID file {}: {e}", path.display()))?;
    Ok(match hold {
        Hold::Taken(file) => PidFileGuard {
            path: Some(path),
            lock: Some(file),
            held_by_other: None,
        },
        Hold::Daemonized => PidFileGuard {
            path: Some(path),
            lock: None,
            held_by_other: None,
        },
        Hold::HeldByOther(pid) => PidFileGuard {
            held_by_other: Some(format!("{} (pid {pid})", path.display())),
            path: None,
            lock: None,
        },
    })
}

/// Non-unix: no locks, and `stop` and `status` do not read PID files.
#[cfg(not(unix))]
fn take_pid_file(pid_file: Option<PathBuf>) -> anyhow::Result<PidFileGuard> {
    if let Some(ref path) = pid_file {
        std::fs::write(path, format!("{}\n", std::process::id()))
            .map_err(|e| anyhow::anyhow!("Failed to write PID file {}: {e}", path.display()))?;
    }
    Ok(PidFileGuard {
        path: pid_file,
        lock: None,
        held_by_other: None,
    })
}

/// Whether to skip the clock skew check: only in dev mode, which prints the
/// banner and warning that say it is off.
fn skips_clock_skew_check(ignore_clock_skew: bool, dev_mode: bool) -> bool {
    ignore_clock_skew && dev_mode
}

/// Inner serve function — separated so [`serve`] can clean up the PID file on
/// any error path.
async fn serve_inner(params: ServeParams, port: u16) -> anyhow::Result<()> {
    let ServeParams {
        mut app_config,
        listener: std_listener,
        pid_file,
        log_target,
        build,
        dev_mode,
        ignore_clock_skew,
        config_path,
    } = params;
    let catalog_version = extenddb_storage::migrations::binary_catalog_label();

    // Write the PID file, when the caller asked for one, so `extenddb status`,
    // `extenddb stop`, and `start_server`'s graceful shutdown cleanup work. A
    // supervised deployment passes `None` and needs no writable run directory
    // at all. On unix the server holds a lock on the file until it exits, which
    // is how `status` and `stop` tell its PID from a stale one; in daemon mode
    // `daemonize` has already written the same PID and holds that lock.
    let PidFileGuard {
        path: pid_file,
        lock: _pid_file_lock,
        held_by_other,
    } = take_pid_file(pid_file)?;

    // Init logging (REQ-LOG-003, REQ-LOG-006) — the caller chose the target via
    // [`LogTarget`]; a supervised/container deployment picks stderr so the
    // supervisor can capture logs.
    // D-3: sqlx messages are controlled by an independent `sqlx_log_level`
    // runtime setting (default: warn). Both extenddb and sqlx messages use the
    // `extenddb` syslog identifier (POSIX syslog supports only one identity per
    // process). sqlx messages are identifiable by their `sqlx::query` target.
    // Filter with: `journalctl -t extenddb | grep -v sqlx` (exclude) or
    // `journalctl -t extenddb | grep sqlx` (include only).
    //
    // The EnvFilter encodes both levels (`workers::log_filter`).
    // The poll_log_level worker reloads the filter when either setting changes.
    let filter_str = crate::workers::log_filter(&app_config.logging.level, "warn");
    // CB-29: Always use the config file log level, never RUST_LOG. The runtime
    // settings poller handles dynamic level changes. RUST_LOG silently
    // overriding the config is an operational surprise.
    let filter = EnvFilter::new(&filter_str);
    let (filter_layer, reload_handle) = reload::Layer::new(filter);

    // Pick the writer first (stderr vs syslog), then the format (text vs json).
    // syslog supplies its own timestamps, so we strip them with
    // `.without_time()` only on the syslog path.
    let (writer, with_time): (BoxMakeWriter, bool) = match log_target {
        LogTarget::Stderr => (BoxMakeWriter::new(std::io::stderr), true),
        #[cfg(unix)]
        LogTarget::Syslog => {
            let syslog = Syslog::new(
                c"extenddb",
                Options::LOG_PID | Options::LOG_NDELAY,
                Facility::Daemon,
            )
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Failed to initialize syslog — another syslog logger may already be active"
                )
            })?;
            (BoxMakeWriter::new(syslog), false)
        }
        // POSIX syslog does not exist on this platform; daemon mode (the only
        // caller that selects Syslog) is unix-only, so this is unreachable in
        // practice but must still be handled for the type to be total.
        #[cfg(not(unix))]
        LogTarget::Syslog => {
            anyhow::bail!(
                "syslog logging is not supported on this platform; \
                 run `extenddb serve --foreground` (logs to stderr)"
            )
        }
    };

    let fmt_layer = match (with_time, app_config.logging.format == "json") {
        (true, true) => fmt::layer().json().with_writer(writer).boxed(),
        (true, false) => fmt::layer().with_writer(writer).boxed(),
        (false, true) => fmt::layer()
            .json()
            .without_time()
            .with_writer(writer)
            .boxed(),
        (false, false) => fmt::layer().without_time().with_writer(writer).boxed(),
    };

    tracing_subscriber::registry()
        .with(filter_layer)
        .with(fmt_layer)
        .try_init()
        .map_err(|e| anyhow::anyhow!("Failed to initialize tracing: {e}"))?;

    if let Some(other) = held_by_other {
        tracing::warn!(
            "PID file {other} belongs to another running server; serving without a PID file, \
             so `extenddb status` and `extenddb stop` find that server, not this one"
        );
    }

    for warning in app_config.storage.startup_warnings() {
        tracing::warn!("{}", warning.log_message());
    }

    // The key the factory loads (RFC-0000 section 7). With `[auth.encryption]
    // key_file` set it is the KEK, read through the file rule; the factory's
    // loader unwraps the ring's DEK with it and drops it, which wipes it.
    let key_file = app_config.auth.encryption.key_file_path();
    let key_source =
        crate::key_file::key_source(&app_config.auth.encryption).map_err(anyhow::Error::msg)?;
    // Before the factory, which puts the key in the store.
    let workers = tokio::runtime::Handle::current().metrics().num_workers();
    let protection = crate::key_file::init_key_store(
        key_file.is_some(),
        app_config.auth.encryption.require_locked_memory,
        crate::key_file::serve_slots(app_config.auth.cache.max_entries, workers),
    )
    .map_err(anyhow::Error::msg)?;

    // Create server components via factory pattern. Dev mode asks the backend
    // to bootstrap an uninitialized catalog at serve time (zero-config use).
    let mut component_options =
        extenddb_storage::server_components::ServerComponentsOptions::default();

    component_options.bootstrap_if_uninitialized = dev_mode;
    component_options.max_item_size_bytes = app_config.limits.max_item_size_bytes;
    component_options.release = build.version;
    component_options.max_concurrent_jobs = app_config.backup.max_concurrent_jobs;
    component_options.key_source = key_source;

    // Wire the node's own bind address as the instance ID so each ExtendDB node
    // has a distinct node ID (to support logical clocks for sequences, etc.).
    app_config
        .storage
        .set_instance_id(&format!("{}:{}", app_config.server.bind_addr, port));

    let components = match extenddb_storage::create_server_components(
        app_config.storage.as_trait(),
        &app_config.server.region,
        component_options,
    )
    .await
    {
        Ok(components) => components,
        Err(extenddb_storage::server_components::BackendError::Catalog(error)) => {
            return Err(catalog_refusal(
                &error,
                build.version,
                &app_config,
                config_path.as_deref(),
                true,
            )
            .await
            .into());
        }
        Err(other) => return Err(other.into()),
    };
    // The options and the KEK they carried are dropped: the KEK is wiped.
    // The catalog key warning is serve's alone, so the commands that open the
    // catalog through the same factory print nothing new.
    match key_file.as_deref() {
        None => tracing::warn!(
            "The stored secrets are encrypted under the catalog key, which the catalog holds, \
             so a copy of the catalog decrypts every stored secret. `extenddb encryption-key \
             switch --key-file <path>` moves the key to a KEK file outside the catalog."
        ),
        Some(path) => {
            if let Some(database) = app_config.storage.database_file()
                && crate::key_file::same_file_system(std::path::Path::new(path), &database)
            {
                tracing::warn!(
                    "The KEK file {path} and the database file {} are on the same file \
                     system, so one snapshot of it holds the key ring and the KEK that opens \
                     it. Keep the KEK file on another file system.",
                    database.display()
                );
            }
        }
    }

    let storage = components.engine;
    let catalog_store = components.catalog_store;
    let cred_store = components.credential_store;
    // The bulk store's startup check looks its own key up past the cache.
    let bulk_cred_store = Arc::clone(&cred_store);
    let runtime_hooks = components.runtime_hooks;
    let registrar = runtime_hooks
        .as_ref()
        .and_then(|hooks| hooks.serving_registrar());
    // Released after the drain, once no worker writes to the catalog.
    let held = registrar.clone();
    let admission = crate::registration::Admission::default();

    // Dev mode: seed the credentials the SDK may sign with and verify against
    // them (see `dev_credentials` for the vending contract). Seeded here so it
    // works for both file-backed and bootstrap-on-serve (in-memory)
    // deployments. SigV4 verification is unchanged; only the IAM policy
    // decision is opened.
    if dev_mode {
        let dev_creds = crate::dev_credentials::resolve()?;
        crate::dev_credentials::seed(catalog_store.as_ref(), cred_store.as_ref(), &dev_creds)
            .await?;
        tracing::warn!(
            "DEVELOPER MODE active — plain HTTP, authorization open (SigV4 still \
             enforced). Storage: {}. Signing credentials: {}",
            config::redact_password(app_config.storage.connection_config()),
            crate::dev_credentials::describe(&dev_creds),
        );
        if ignore_clock_skew {
            tracing::warn!(
                "{} is set: the 15-minute X-Amz-Date window is off, so a captured \
                 signed request can be replayed at any time.",
                crate::dev_credentials::ENV_IGNORE_CLOCK_SKEW,
            );
        }
        if let Some(ignored) = crate::dev_credentials::ignored_aws_env_key(&dev_creds) {
            let alternative = if crate::dev_credentials::example_pair_active(&dev_creds) {
                "or sign with the built-in example pair"
            } else {
                "or sign with the configured EXTENDDB_DEV_ACCESS_KEY_ID pair"
            };
            let switch_note = crate::dev_credentials::ignored_key_switch_note(&ignored, &dev_creds)
                .map(|note| format!(" {note}"))
                .unwrap_or_default();
            tracing::warn!(
                "AWS_ACCESS_KEY_ID is set in the environment but dev mode does not adopt \
                 it; requests signed with '{ignored}' will get UnrecognizedClientException.\
                 {switch_note} Set EXTENDDB_DEV_ACCESS_KEY_ID and EXTENDDB_DEV_SECRET_ACCESS_KEY \
                 to seed an additional credential, {alternative}."
            );
        }
    }

    // Build SwrCacheConfig values from the [auth.cache] TOML section.
    let cache_cfg = &app_config.auth.cache;
    let cache_enabled = cache_cfg.enabled;
    let make_cache_cfg = |name: &'static str| -> extenddb_cache::SwrCacheConfig {
        extenddb_cache::SwrCacheConfig {
            ttl: std::time::Duration::from_secs(cache_cfg.ttl_seconds),
            soft_ttl: std::time::Duration::from_secs(cache_cfg.soft_ttl_seconds),
            negative_ttl: std::time::Duration::from_secs(cache_cfg.negative_ttl_seconds),
            max_entries: cache_cfg.max_entries,
            name,
        }
    };
    // Validate config eagerly so misconfiguration fails fast at startup.
    // Today every named subcache shares the same TTL/max_entries shape (only
    // `name` differs), so a single `validate()` check suffices. If per-cache
    // tuning is ever added, validate every constructed config here.
    if let Err(e) = make_cache_cfg("__validate__").validate() {
        anyhow::bail!(
            "Invalid [auth.cache] configuration: {e}. Check ttl_seconds, \
             soft_ttl_seconds, negative_ttl_seconds, max_entries."
        );
    }
    if let Err(e) = check_request_timeout_secs(app_config.server.request_timeout_secs) {
        anyhow::bail!("{e}");
    }
    if !cache_enabled {
        tracing::warn!(
            "auth.cache.enabled = false — auth/authz caches are in pass-through mode \
             (every lookup hits the catalog directly)"
        );
    }

    // Phase 2: Wrap the raw credential store. In pass-through mode the
    // wrapper bypasses the cache and forwards every lookup to the inner
    // store; otherwise it caches per the TOML config. The cache derives
    // signing keys for the server's region and reserves one temporary
    // buffer per runtime worker thread (RFC-0000 section 6.1).
    let region = app_config.server.region.as_str();
    let cached_cred_store = Arc::new(if cache_enabled {
        extenddb_auth::CachedCredentialStore::with_arc(
            cred_store,
            make_cache_cfg("credential"),
            region,
            workers,
        )
    } else {
        extenddb_auth::CachedCredentialStore::pass_through_arc(
            cred_store,
            make_cache_cfg("credential"),
            region,
            workers,
        )
    });
    let auth: Arc<dyn extenddb_auth::AuthProvider> = Arc::new(
        extenddb_auth::BuiltinAuthProvider::new((*cached_cred_store).clone())
            .with_ignore_clock_skew(skips_clock_skew_check(ignore_clock_skew, dev_mode)),
    );

    // Phase 3: Build the authorization cache.
    let authz_cache: Arc<crate::CachedAuthzStore> = {
        let store: Arc<dyn extenddb_storage::authorization_store::AuthorizationStore> =
            catalog_store.clone();
        let cfg = crate::AuthzCacheConfig {
            identity_policies: make_cache_cfg("identity_policies"),
            group_policies: make_cache_cfg("group_policies"),
            boundary: make_cache_cfg("boundary"),
            principal_tags: make_cache_cfg("principal_tags"),
            resource_tags: make_cache_cfg("resource_tags"),
            session_data: make_cache_cfg("session_data"),
            max_policy_document_bytes: app_config.limits.max_policy_document_bytes,
        };
        Arc::new(if cache_enabled {
            crate::CachedAuthzStore::new(store, cfg)
        } else {
            crate::CachedAuthzStore::pass_through(store, cfg)
        })
    };

    // Phase 4: Build the TableKeyInfo cache.
    let table_key_info_cache: Arc<crate::CachedTableKeyInfoStore> = Arc::new(if cache_enabled {
        crate::CachedTableKeyInfoStore::new(storage.clone(), make_cache_cfg("table_key_info"))
    } else {
        crate::CachedTableKeyInfoStore::pass_through(
            storage.clone(),
            make_cache_cfg("table_key_info"),
        )
    });

    // Assemble the cache registry threaded into AppState for write-through
    // invalidations from the management API.
    let auth_cache =
        extenddb_auth::AuthCacheRegistry::empty()
            .with_credential(cached_cred_store)
            .with_authz_invalidator(
                authz_cache.clone() as Arc<dyn extenddb_auth::AuthzCacheInvalidator>
            )
            .with_table_key_info_invalidator(table_key_info_cache.clone()
                as Arc<dyn extenddb_auth::TableKeyInfoCacheInvalidator>);

    let data_db_info = runtime_hooks
        .as_ref()
        .and_then(|h| h.backend_info())
        .unwrap_or_else(|| "(unknown)".to_owned());

    // REQ-LOG-001: Startup banner with effective configuration, and the
    // protection of the locked key store (RFC-0000 section 6.2).
    // REQ-LOG-002: Connection strings redact passwords.
    tracing::info!(
        "extenddb {} (catalog {}) starting — bind={}:{}, region={}, auth={}, catalog_db={}, data_db={}, log_output={}, log_level={}, key_store={}",
        build.version,
        catalog_version,
        app_config.server.bind_addr,
        port,
        app_config.server.region,
        app_config.auth.provider,
        config::redact_password(app_config.storage.connection_config()),
        data_db_info,
        log_target.label(),
        app_config.logging.level,
        protection,
    );

    // Convert pre-bound std listener to tokio (D-4: bind before fork).
    let listener = tokio::net::TcpListener::from_std(std_listener)?;

    // P120e: Create metrics collector early so workers can record health.
    let metrics = Arc::new(extenddb_core::metrics::MetricsCollector::new());

    // Dev mode serves plain HTTP regardless of the configured TLS state; the
    // app crate's `config::is_tls_enabled` applies the same rule for clients.
    let tls_enabled = app_config.server.tls.enabled && !dev_mode;

    // Dev-mode host guard names, parsed and logged by `dev_host_guard`.
    let raw_hosts = app_config.server.dev_allowed_hosts.as_deref();
    let dev_allowed_hosts = crate::dev_host_guard::allowed_hosts(dev_mode, raw_hosts);

    // P53: Resolve import and export path lists. Supports both the new
    // [import]/[export] sections and the deprecated import_export_root.
    //
    // Build effective path lists: a populated section wins, and the deprecated
    // import_export_root fills only a list a section left empty. Which surface
    // won decides what the diagnostics should say, so it is recorded.
    let effective = crate::import_export_paths::EffectivePaths::resolve(
        &app_config.import_config.paths,
        &app_config.export_config.paths,
        app_config.import_export_root.as_deref(),
    );
    for notice in effective.legacy_notices() {
        tracing::warn!("{notice}");
    }

    let import_paths: Arc<[Arc<std::path::PathBuf>]> = Arc::from(
        crate::import_export_roots::resolve_roots(&effective.import, "import")?,
    );
    let export_paths: Arc<[Arc<std::path::PathBuf>]> = Arc::from(
        crate::import_export_roots::resolve_roots(&effective.export, "export")?,
    );

    for notice in crate::import_export_paths::overlap_notices(
        &import_paths,
        &export_paths,
        effective.overlap_is_inherent(),
    ) {
        tracing::warn!("{notice}");
    }

    if import_paths.is_empty() {
        tracing::info!("Import disabled (no [import] paths configured)");
    } else {
        for p in import_paths.iter() {
            tracing::info!("Import enabled, path: {}", p.display());
        }
    }
    if export_paths.is_empty() {
        tracing::info!("Export disabled (no [export] paths configured)");
    } else {
        for p in export_paths.iter() {
            tracing::info!("Export enabled, path: {}", p.display());
        }
    }

    let bulk_store = crate::bulk_store::resolve_bulk_store(
        &app_config,
        dev_mode,
        &catalog_store,
        &storage,
        &bulk_cred_store,
    )
    .await?;

    // D9: Build static config entries for the console settings page.
    // Must be called before `app_config.limits` is moved.
    let config_entries = config::build_config_entries(&app_config);

    // AI-1: Load runtime documentation from docs_dir if configured.
    let docs_store = app_config.docs_dir.as_ref().and_then(|raw| {
        let expanded = config::expand_tilde(raw);
        let path = std::path::PathBuf::from(&expanded);
        match crate::console::docs_embed::DocsStore::load(&path) {
            Ok(store) => {
                tracing::info!("Documentation loaded from {}", path.display());
                Some(store)
            }
            Err(e) => {
                tracing::warn!("Documentation unavailable: {e}");
                None
            }
        }
    });

    let limits = Arc::new({
        let mut limits = app_config.limits;
        if let Some(max_bytes) = app_config.max_import_bytes {
            limits.max_import_file_bytes = max_bytes;
        }
        limits
    });

    let config_throttling = app_config.server.throttling_enabled.unwrap_or(false);
    let initial_throttling = catalog_store
        .get_setting("throttling_enabled")
        .await
        .ok()
        .flatten()
        .map_or(config_throttling, |v| v == "true");

    // SearchVectors reads the `search_inequality_filters` setting from this
    // store, so a change applies without a restart.
    #[cfg(feature = "search-inequality-filters")]
    extenddb_engine::install_search_filter_settings(&storage, catalog_store.clone());

    let throttle = Arc::new(extenddb_core::throttle::ThrottleManager::new(
        limits.per_account_max_rcu,
        limits.per_account_max_wcu,
        initial_throttling,
    ));

    // The backup store: resolved per backend, opened, validated, its identity
    // checked. A configuration error stops startup here; a transport or
    // identity failure starts the server with the store unhealthy
    // (`backup_store` module doc). The spool lock lives until shutdown.
    // Workers and backup jobs run until `shutdown` is cancelled, which
    // happens after the HTTP server stops accepting; the jobs are cancelled
    // on a child token first, so their failure paths run and record their
    // metrics before the workers (the metrics flush among them) are drained.
    let shutdown = CancellationToken::new();
    let backend_name = app_config.storage.backend.clone();
    let (backup_runtime, _spool_lock) = crate::backup_store::configure(
        &app_config.backup,
        app_config.storage.database_file().as_deref(),
        &backend_name,
        &storage,
        crate::backup_store::Caller::Server,
    )
    .await?;
    let backup_runtime = Arc::new(
        backup_runtime
            .with_metrics(metrics.clone())
            .with_shutdown(shutdown.child_token())
            .with_source(&backend_name, build.version)
            .with_limits(Arc::clone(&limits))
            .with_region(&app_config.server.region),
    );
    // An in-memory catalog is new at every start: the server syncs it with
    // the store before it serves, when the store's check passed here (a
    // filesystem store), so the backups of the previous starts are served
    // from the first request. The sync is bounded
    // (`extenddb_engine::sync::STARTUP_SYNC_TIMEOUT`, 60 s); one that does
    // not finish, or that met a store or catalog error on a prefix, is left
    // to the reconciler's next cycle and logged (`backup_store` module doc).
    if backup_runtime
        .configured_store()
        .is_some_and(extenddb_engine::ConfiguredStore::startup_sync_pending)
    {
        extenddb_engine::sync::startup_sync(&*storage, &backup_runtime).await;
    }
    let backup_runtime_for_reconciler = Arc::clone(&backup_runtime);
    let state = AppState {
        storage: storage.clone(),
        backup_runtime,
        auth,
        limits,
        region: Arc::from(app_config.server.region.as_str()),
        server_addr: format!("localhost:{port}"),
        catalog_store: Some(catalog_store.clone()),
        version_info: Arc::from(
            format!(
                "{} · catalog {} · {}",
                build.version, catalog_version, build.git_hash,
            )
            .as_str(),
        ),
        metrics: metrics.clone(),
        tls_enabled,
        request_timeout: Duration::from_secs(app_config.server.request_timeout_secs),
        dev_mode,
        dev_allowed_hosts,
        import_paths,
        export_paths,
        bulk: bulk_store,
        throttle: throttle.clone(),
        auth_cache,
        authz_cache,
        table_key_info_cache,
        config_entries,
        docs_store,
        admission: admission.clone(),
    };

    // The server's own workers and the backend's run as one set, each set on
    // a child token of `shutdown`. The registration supervisor stops the set
    // while the server holds no registration and starts a new one once it
    // holds one. Handles are kept so a stop can drain them (the metrics flush
    // worker persists its final bucket on the way out) instead of leaving the
    // work to a runtime drop.
    let hooks: Option<Arc<dyn extenddb_storage::ServerRuntimeHooks>> = runtime_hooks.map(Arc::from);
    let reconciler_settings = extenddb_engine::reconciler::ReconcilerSettings {
        interval: std::time::Duration::from_secs(app_config.backup.reconcile_interval_secs),
        stale_job_after: std::time::Duration::from_secs(app_config.backup.stale_job_after_secs),
    };
    // The reconciler's once-per-record log set lives here, outside the
    // workers, so a worker restart (each time the serving registration is
    // taken again) does not log the same dead manifest record again.
    let reconciler_state = Arc::new(tokio::sync::Mutex::new(
        extenddb_engine::reconciler::ReconcilerState::default(),
    ));
    let spawn: SpawnWorkers = {
        let catalog_store = catalog_store.clone();
        let reload_handle = reload_handle.clone();
        let config_log_level = app_config.logging.level.clone();
        let metrics = metrics.clone();
        // The bulk put workers' dependencies, taken from the state once.
        let bulk_storage = state.storage.clone();
        let bulk_limits = state.limits.clone();
        let bulk_region = state.region.clone();
        let bulk_store = state.bulk.clone();
        let bulk_authorizer = crate::bulk_authorizer::ServerBulkAuthorizer::for_state(&state);
        let storage = storage.clone();
        let backup_runtime = Arc::clone(&backup_runtime_for_reconciler);
        Box::new(move |token: CancellationToken| {
            let catalog_store = catalog_store.clone();
            let reload_handle = reload_handle.clone();
            let config_log_level = config_log_level.clone();
            let throttle = throttle.clone();
            let metrics = metrics.clone();
            let hooks = hooks.clone();
            let bulk_storage = bulk_storage.clone();
            let bulk_limits = bulk_limits.clone();
            let bulk_region = bulk_region.clone();
            let bulk_store = bulk_store.clone();
            let bulk_authorizer = bulk_authorizer.clone();
            let storage = storage.clone();
            let reconciler_state = reconciler_state.clone();
            let backup_runtime = Arc::clone(&backup_runtime);
            let backend_name = backend_name.clone();
            futures::FutureExt::boxed(async move {
                let mut handles = vec![
                    // D-22: Poll log_level from the settings table.
                    tokio::spawn(workers::poll_log_level(
                        catalog_store.clone(),
                        reload_handle.clone(),
                        config_log_level.clone(),
                        token.clone(),
                    )),
                    // Poll the throttling_enabled runtime setting.
                    tokio::spawn(workers::poll_throttling_enabled(
                        catalog_store.clone(),
                        throttle,
                        config_throttling,
                        token.clone(),
                    )),
                    // Metrics pruning and flushing.
                    tokio::spawn(workers::metrics_prune_worker(
                        metrics.clone(),
                        token.clone(),
                    )),
                    tokio::spawn(workers::metrics_flush_worker(
                        metrics.clone(),
                        catalog_store.clone(),
                        token.clone(),
                    )),
                    // Clean up old login attempt records.
                    tokio::spawn(workers::login_attempt_cleanup_worker(
                        catalog_store.clone(),
                        token.clone(),
                    )),
                    // Phase 11a: Warn about approximate consumed capacity.
                    tokio::spawn(workers::capacity_warning_worker(token.clone())),
                    // Claim and run bulk put operations, and purge terminal
                    // records past the retention window. The loops live in the
                    // engine crate because the runner they drive is private
                    // to it.
                    tokio::spawn(extenddb_engine::bulk_operation_worker(
                        bulk_storage.clone(),
                        bulk_limits.clone(),
                        bulk_region,
                        bulk_store,
                        bulk_authorizer,
                        metrics.clone(),
                        token.clone(),
                    )),
                    tokio::spawn(extenddb_engine::bulk_operation_retention_worker(
                        bulk_storage,
                        bulk_limits,
                        metrics.clone(),
                        token.clone(),
                    )),
                    // The backup reconciler: backend-agnostic, so it runs
                    // here beside the backends' workers rather than in each
                    // backend's `spawn_workers`, and stops and starts with
                    // them.
                    tokio::spawn(extenddb_engine::reconciler::run(
                        storage,
                        backup_runtime,
                        reconciler_settings,
                        backend_name,
                        metrics.clone(),
                        reconciler_state,
                        token.clone(),
                    )),
                ];
                // Backend-specific workers via runtime hooks.
                if let Some(hooks) = hooks {
                    let worker_ctx = extenddb_storage::WorkerContext {
                        metrics,
                        catalog_store,
                        reload_handle,
                        config_log_level,
                        shutdown: token,
                    };
                    handles.extend(hooks.spawn_workers(&worker_ctx).await);
                }
                handles
            })
        })
    };
    let background = Arc::new(
        BackgroundWorkers::new(spawn, &shutdown)
            .with_jobs(Arc::clone(&backup_runtime_for_reconciler)),
    );
    background.start().await;
    // A backend whose registration the database can end: the supervisor
    // refuses requests and stops the workers while it is lost, and asks for
    // a stop when it cannot be taken again.
    let supervisor = registrar.map(|registrar| {
        tokio::spawn(crate::registration::supervise(
            registrar,
            admission.clone(),
            shutdown.clone(),
            Arc::clone(&background) as Arc<dyn WorkerControl>,
        ))
    });

    let tls_config = if tls_enabled {
        let cert_path = config::expand_tilde(&app_config.server.tls.cert_path);
        let key_path = config::expand_tilde(&app_config.server.tls.key_path);
        Some(crate::ServerTlsConfig {
            cert_path: std::path::PathBuf::from(cert_path),
            key_path: std::path::PathBuf::from(key_path),
        })
    } else {
        None
    };

    let server_result = crate::start_server(listener, state, pid_file, tls_config).await;

    // The HTTP server has stopped accepting.
    drain_then_release(
        &backup_runtime_for_reconciler,
        &server_result,
        JOB_DRAIN_TIMEOUT,
        &shutdown,
        supervisor,
        &background,
        held.as_deref(),
    )
    .await;

    server_result?;

    // The listener stopped because the registration could not be taken
    // again, not on a signal: end with exit status 1.
    if let Some(reason) = admission.stopped_for() {
        return Err(RegistrationLost {
            message: reason.to_owned(),
        }
        .into());
    }

    Ok(())
}

/// The shutdown sequence once the listener has stopped. The backup jobs are
/// cancelled and awaited first, within `job_drain` (a cancelled job's
/// failure path deletes its prefix, which on S3 is what sweeps an upload
/// still in flight), so their failure paths record their metrics before the
/// workers, the metrics flush among them, stop. Then the supervisor returns
/// once the token fires, the workers stop, so in-flight cycles finish and
/// the metrics flush worker writes its final bucket, and the serving
/// registration is given up once every job and worker has ended: a job
/// still running at the drain's bound keeps the registration, which expires
/// by itself ([`stop_then_release`]). A request still running when the
/// listener's wait ended (`server_result` is `Ok(false)`) keeps it as well.
async fn drain_then_release(
    jobs: &extenddb_engine::BackupRuntime,
    server_result: &anyhow::Result<bool>,
    job_drain: Duration,
    shutdown: &CancellationToken,
    supervisor: Option<tokio::task::JoinHandle<()>>,
    workers: &BackgroundWorkers,
    registrar: Option<&dyn extenddb_storage::hooks::ServingRegistrar>,
) {
    let jobs_left = jobs.drain_jobs(job_drain).await;
    shutdown.cancel();
    if let Some(supervisor) = supervisor
        && tokio::time::timeout(SUPERVISOR_TIMEOUT, supervisor)
            .await
            .is_err()
    {
        tracing::warn!(
            "The registration supervisor did not return within {}s",
            SUPERVISOR_TIMEOUT.as_secs()
        );
    }
    let requests_ended = requests_ended(server_result);
    stop_then_release(workers, registrar, jobs_left == 0 && requests_ended).await;
}

/// Whether the requests ended, from what `start_server` returned. Only
/// `Ok(false)`, a request still running when the wait ended, keeps the
/// registration. An `Err` comes from before the server served (the
/// listener's setup or the TLS PEM load; the accept loop retries its
/// errors), so no request ran.
fn requests_ended(server_result: &anyhow::Result<bool>) -> bool {
    !matches!(server_result, Ok(false))
}

/// How long shutdown waits for the backup jobs' failure paths, before the
/// supervisor and the workers: a `delete_prefix` of a large S3 prefix takes
/// longer than the workers' drain allows.
pub const JOB_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// How long `serve` waits for the registration supervisor once the shutdown
/// token fires: longer than a stop of the workers, which the supervisor may
/// be running then.
const SUPERVISOR_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a stop waits for the workers after their token fires before it
/// aborts the ones still running.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a stop waits for the aborted workers to end.
const ABORT_TIMEOUT: Duration = Duration::from_secs(1);

/// How long shutdown's stop of the workers waits: the drain and the abort,
/// plus a supervisor's own stop it may queue behind (one that did not
/// return within [`SUPERVISOR_TIMEOUT`]).
const STOP_TIMEOUT: Duration = Duration::from_secs(
    DRAIN_TIMEOUT.as_secs() + ABORT_TIMEOUT.as_secs() + SUPERVISOR_TIMEOUT.as_secs(),
);

/// How long shutdown waits for the serving registration's release.
const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest shutdown takes after the job drain: the supervisor's return,
/// the workers' stop and the registration's release, each under its own
/// bound. `extenddb stop` waits for the sum of the shutdown bounds.
pub const WORKER_STOP_TIMEOUT: Duration = Duration::from_secs(
    SUPERVISOR_TIMEOUT.as_secs() + STOP_TIMEOUT.as_secs() + RELEASE_TIMEOUT.as_secs(),
);

/// Starts one set of background workers on the token it is given, and
/// returns their handles.
type SpawnWorkers = Box<
    dyn Fn(
            CancellationToken,
        ) -> futures::future::BoxFuture<'static, Vec<tokio::task::JoinHandle<()>>>
        + Send
        + Sync,
>;

/// The set of workers that runs now, with its token.
struct WorkerSet {
    token: CancellationToken,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

/// The server's background workers, its own and the backend's, which start
/// and stop as one set. `serve` starts the first set and stops the one that
/// runs at shutdown; the registration supervisor stops the set while the
/// server holds no registration and starts a new one once it holds one.
/// Each set runs on a child token of the server's shutdown token. A stop
/// also cancels the backup jobs running then ([`Self::with_jobs`]): a
/// migration can take the catalog once a lost registration expires, and a
/// job's heartbeats and status writes would otherwise go on beside it; the
/// jobs started under a new registration run on a fresh token.
struct BackgroundWorkers {
    spawn: SpawnWorkers,
    shutdown: CancellationToken,
    running: tokio::sync::Mutex<Option<WorkerSet>>,
    /// A stop could not end every worker of its set.
    left_running: AtomicBool,
    drain: Duration,
    abort: Duration,
    /// The runtime whose jobs a stop cancels, when the server has one.
    jobs: Option<Arc<extenddb_engine::BackupRuntime>>,
}

impl BackgroundWorkers {
    fn new(spawn: SpawnWorkers, shutdown: &CancellationToken) -> Self {
        Self::with_bounds(spawn, shutdown, DRAIN_TIMEOUT, ABORT_TIMEOUT)
    }

    fn with_bounds(
        spawn: SpawnWorkers,
        shutdown: &CancellationToken,
        drain: Duration,
        abort: Duration,
    ) -> Self {
        Self {
            spawn,
            shutdown: shutdown.clone(),
            running: tokio::sync::Mutex::new(None),
            left_running: AtomicBool::new(false),
            drain,
            abort,
            jobs: None,
        }
    }

    /// The same workers with the backup jobs a stop cancels (type doc).
    fn with_jobs(mut self, jobs: Arc<extenddb_engine::BackupRuntime>) -> Self {
        self.jobs = Some(jobs);
        self
    }
}

#[async_trait::async_trait]
impl WorkerControl for BackgroundWorkers {
    /// Cancel the running set's token and wait for its workers, abort those
    /// still running after the drain bound, and wait for them to end.
    /// Reports whether every worker of every set has ended; a worker that
    /// outlives its abort (one that blocks its thread) is reported once and
    /// for the rest of the process.
    async fn stop(&self) -> bool {
        if let Some(jobs) = &self.jobs {
            let cancelled = jobs.cancel_jobs();
            if cancelled > 0 {
                tracing::warn!(
                    "{cancelled} backup job(s) cancelled with the workers' stop; each fails its \
                     row with reason shutdown and deletes its objects"
                );
            }
        }
        let mut running = self.running.lock().await;
        if let Some(set) = running.take()
            && !stop_set(set, self.drain, self.abort).await
        {
            self.left_running.store(true, Ordering::Release);
        }
        !self.left_running.load(Ordering::Acquire)
    }

    async fn start(&self) {
        let mut running = self.running.lock().await;
        if running.is_some() {
            return;
        }
        let token = self.shutdown.child_token();
        let handles = (self.spawn)(token.clone()).await;
        *running = Some(WorkerSet { token, handles });
    }
}

/// Stop one set of workers; whether every one of them ended.
async fn stop_set(set: WorkerSet, drain: Duration, abort: Duration) -> bool {
    set.token.cancel();
    let count = set.handles.len();
    let aborts: Vec<_> = set
        .handles
        .iter()
        .map(tokio::task::JoinHandle::abort_handle)
        .collect();
    let mut joined = futures::future::join_all(set.handles);
    if let Ok(results) = tokio::time::timeout(drain, &mut joined).await {
        let panicked = results.iter().filter(|r| r.is_err()).count();
        if panicked > 0 {
            tracing::warn!("{panicked} of {count} background worker(s) ended abnormally");
        } else {
            tracing::info!("{count} background worker(s) drained");
        }
        return true;
    }
    let left = aborts.iter().filter(|handle| !handle.is_finished()).count();
    for handle in &aborts {
        handle.abort();
    }
    if tokio::time::timeout(abort, joined).await.is_ok() {
        tracing::warn!(
            "{left} of {count} background worker(s) did not stop within {}s and were aborted",
            drain.as_secs()
        );
        true
    } else {
        tracing::error!(
            "{left} of {count} background worker(s) did not stop within {}s, and some still ran \
             {}s after they were aborted",
            drain.as_secs(),
            abort.as_secs()
        );
        false
    }
}

/// Stop the workers, then release the serving registration: a migration
/// that waits for the servers starts once the registration is gone, so
/// releasing it while a worker or a backup job runs would let the migration
/// run beside work that still writes to the catalog. When a worker could
/// not be stopped, or `jobs_ended` is false (a backup job or a request
/// outlived its drain), the registration is not released and expires by
/// itself. The
/// stop and the release are bounded.
async fn stop_then_release(
    workers: &BackgroundWorkers,
    registrar: Option<&dyn extenddb_storage::hooks::ServingRegistrar>,
    jobs_ended: bool,
) {
    let bound = workers.drain + workers.abort + SUPERVISOR_TIMEOUT;
    let ended = tokio::time::timeout(bound, workers.stop())
        .await
        .unwrap_or(false);
    let Some(registrar) = registrar else {
        return;
    };
    if !ended {
        tracing::warn!(
            "A background worker may still run, so the serving registration is not released; it \
             expires by itself"
        );
        return;
    }
    if !jobs_ended {
        tracing::warn!(
            "A backup job or a request may still run, so the serving registration is not \
             released; it expires by itself"
        );
        return;
    }
    if tokio::time::timeout(RELEASE_TIMEOUT, registrar.release())
        .await
        .is_err()
    {
        tracing::warn!(
            "The serving registration was not released within {}s; it expires by itself",
            RELEASE_TIMEOUT.as_secs()
        );
    }
}

/// P57 Bug 7: Best-effort raw syslog write for fatal errors and panics.
///
/// Used when the tracing subscriber may not be initialized — during early
/// startup before syslog tracing is configured, and from the caller's panic
/// hook after daemonizing (stderr is `/dev/null` there, so a panic would
/// otherwise be invisible).
#[cfg(unix)]
pub fn log_to_syslog_raw(msg: &str) {
    // SAFETY: openlog/syslog are POSIX-standard C functions. The ident
    // string is a static C string literal with 'static lifetime.
    unsafe {
        libc::openlog(
            c"extenddb".as_ptr(),
            libc::LOG_PID | libc::LOG_NDELAY,
            libc::LOG_DAEMON,
        );
        if let Ok(cmsg) = std::ffi::CString::new(msg.to_owned()) {
            libc::syslog(libc::LOG_CRIT, c"%s".as_ptr(), cmsg.as_ptr());
        }
    }
}

/// Non-unix fallback: there is no POSIX syslog and no daemonized deployment
/// (daemon mode is unix-only), so stderr is always attached — write there.
#[cfg(not(unix))]
pub fn log_to_syslog_raw(msg: &str) {
    eprintln!("{msg}");
}

#[cfg(test)]
mod request_timeout_tests;

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use extenddb_storage::CancellationToken;
    use extenddb_storage::hooks::{Reregistration, ServingRegistrar};

    use super::{
        BackgroundWorkers, SpawnWorkers, WorkerControl, remove_own_pid_file, skips_clock_skew_check,
    };

    type Events = Arc<Mutex<Vec<&'static str>>>;

    /// A registrar that records when it is released.
    struct Recorder(Events);

    #[async_trait::async_trait]
    impl ServingRegistrar for Recorder {
        async fn lost(&self) -> String {
            std::future::pending().await
        }

        async fn register_again(&self) -> Reregistration {
            Reregistration::Unavailable(String::new())
        }

        async fn release(&self) {
            self.0.lock().unwrap().push("released");
        }
    }

    /// Workers whose sets each run `worker` once, with short stop bounds.
    fn workers<F, Fut>(shutdown: &CancellationToken, worker: F) -> BackgroundWorkers
    where
        F: Fn(CancellationToken) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let spawn: SpawnWorkers = Box::new(move |token| {
            let handle = tokio::spawn(worker(token));
            futures::FutureExt::boxed(async move { vec![handle] })
        });
        BackgroundWorkers::with_bounds(
            spawn,
            shutdown,
            Duration::from_millis(200),
            Duration::from_millis(300),
        )
    }

    /// The registration is released after every worker has returned, so a
    /// migration that waits for the servers cannot start while a worker
    /// still writes to the catalog.
    #[tokio::test]
    async fn the_registration_is_released_after_the_workers_stop() {
        let events: Events = Arc::new(Mutex::new(Vec::new()));
        let shutdown = CancellationToken::new();
        let workers = {
            let events = events.clone();
            workers(&shutdown, move |token| {
                let events = events.clone();
                async move {
                    token.cancelled().await;
                    // A last write after the token fired.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    events.lock().unwrap().push("worker stopped");
                }
            })
        };
        workers.start().await;
        let registrar = Recorder(events.clone());
        shutdown.cancel();
        super::stop_then_release(&workers, Some(&registrar), true).await;
        assert_eq!(*events.lock().unwrap(), ["worker stopped", "released"]);
    }

    /// A worker that does not return when its token fires is aborted at the
    /// drain bound, and the registration is released only after that.
    #[tokio::test]
    async fn a_worker_that_ignores_its_token_is_aborted_before_the_release() {
        let events: Events = Arc::new(Mutex::new(Vec::new()));
        let ticks = Arc::new(AtomicU32::new(0));
        let shutdown = CancellationToken::new();
        let workers = {
            let ticks = ticks.clone();
            workers(&shutdown, move |_token| {
                let ticks = ticks.clone();
                async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        ticks.fetch_add(1, Ordering::SeqCst);
                    }
                }
            })
        };
        workers.start().await;
        let registrar = Recorder(events.clone());
        shutdown.cancel();
        super::stop_then_release(&workers, Some(&registrar), true).await;
        assert_eq!(*events.lock().unwrap(), ["released"]);
        let at_release = ticks.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ticks.load(Ordering::SeqCst),
            at_release,
            "the worker ran on after the release"
        );
    }

    /// A worker that an abort cannot end, one that blocks its thread, keeps
    /// the registration: it is left to expire, and every later stop reports
    /// that a worker may still run.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_worker_that_blocks_its_thread_keeps_the_registration() {
        let events: Events = Arc::new(Mutex::new(Vec::new()));
        let shutdown = CancellationToken::new();
        let workers = workers(&shutdown, |_token| async {
            std::thread::sleep(Duration::from_millis(1500));
        });
        workers.start().await;
        // Let the worker reach its blocking call before the stop.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let registrar = Recorder(events.clone());
        shutdown.cancel();
        super::stop_then_release(&workers, Some(&registrar), true).await;
        assert!(events.lock().unwrap().is_empty(), "released");
        assert!(!workers.stop().await, "a later stop forgot the worker");
    }

    /// A backup job still running after its drain keeps the registration
    /// as a worker that could not be stopped does: the workers stop, and
    /// the registration is left to expire.
    #[tokio::test]
    async fn a_job_left_running_keeps_the_registration() {
        let events: Events = Arc::new(Mutex::new(Vec::new()));
        let shutdown = CancellationToken::new();
        let workers = {
            let events = events.clone();
            workers(&shutdown, move |token| {
                let events = events.clone();
                async move {
                    token.cancelled().await;
                    events.lock().unwrap().push("worker stopped");
                }
            })
        };
        workers.start().await;
        let registrar = Recorder(events.clone());
        shutdown.cancel();
        super::stop_then_release(&workers, Some(&registrar), false).await;
        assert_eq!(*events.lock().unwrap(), ["worker stopped"]);
    }

    /// What one row of the shutdown sequence test runs as its backup job.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Job {
        /// No job.
        None,
        /// A job in a store call that does not return.
        Stuck,
        /// A job that ends at its cancellation.
        EndsOnCancel,
    }

    /// The shutdown sequence `serve` runs after its listener stops, with a
    /// job that outlives a short drain bound: the job's token is cancelled,
    /// the drain gives up at its bound, the server's token fires, the
    /// workers stop, and the registration is not released. The same
    /// sequence with the job ending at its cancellation releases it, after
    /// the worker stopped. With no job, a request still running when the
    /// listener's wait ended keeps the registration as well, and a start
    /// that failed before the server served, which ran no request, releases
    /// it.
    #[tokio::test]
    async fn the_shutdown_sequence_keeps_the_registration_while_a_job_outlives_the_drain() {
        for (job, served, expected) in [
            (Job::Stuck, Ok(true), vec!["worker stopped"]),
            (
                Job::EndsOnCancel,
                Ok(true),
                vec!["job ended", "worker stopped", "released"],
            ),
            (Job::None, Ok(false), vec!["worker stopped"]),
            (Job::None, Ok(true), vec!["worker stopped", "released"]),
            (
                Job::None,
                Err("TLS PEM load failed"),
                vec!["worker stopped", "released"],
            ),
        ] {
            let server_result: anyhow::Result<bool> = served.map_err(anyhow::Error::msg);
            let events: Events = Arc::new(Mutex::new(Vec::new()));
            let shutdown = CancellationToken::new();
            let runtime =
                extenddb_engine::BackupRuntime::new(4).with_shutdown(shutdown.child_token());
            let token = runtime.shutdown();
            if job != Job::None {
                runtime.spawn_job({
                    let events = events.clone();
                    async move {
                        if job == Job::EndsOnCancel {
                            token.cancelled().await;
                            events.lock().unwrap().push("job ended");
                        } else {
                            std::future::pending::<()>().await;
                        }
                    }
                });
            }
            let workers = {
                let events = events.clone();
                workers(&shutdown, move |token| {
                    let events = events.clone();
                    async move {
                        token.cancelled().await;
                        events.lock().unwrap().push("worker stopped");
                    }
                })
            };
            workers.start().await;
            let registrar = Recorder(events.clone());
            super::drain_then_release(
                &runtime,
                &server_result,
                Duration::from_millis(100),
                &shutdown,
                None,
                &workers,
                Some(&registrar),
            )
            .await;
            assert!(shutdown.is_cancelled());
            assert_eq!(
                *events.lock().unwrap(),
                expected,
                "{job:?}, start_server returned {served:?}"
            );
            assert_eq!(runtime.running_jobs(), usize::from(job == Job::Stuck));
        }
    }

    /// A stop of the workers (the supervisor's, at a registration loss)
    /// cancels the jobs running then and leaves a fresh token for the jobs
    /// that start under the new registration.
    #[tokio::test]
    async fn a_stop_of_the_workers_cancels_the_jobs_and_renews_their_token() {
        let shutdown = CancellationToken::new();
        let runtime =
            Arc::new(extenddb_engine::BackupRuntime::new(4).with_shutdown(shutdown.child_token()));
        let before = runtime.shutdown();
        let workers = workers(&shutdown, |token| async move { token.cancelled().await })
            .with_jobs(Arc::clone(&runtime));
        workers.start().await;
        assert!(workers.stop().await);
        assert!(before.is_cancelled(), "the jobs' token is cancelled");
        let after = runtime.shutdown();
        assert!(!after.is_cancelled(), "a fresh token for the next jobs");
        assert!(!shutdown.is_cancelled(), "the server's token is untouched");
        shutdown.cancel();
        assert!(
            after.is_cancelled(),
            "the fresh token is the server's child"
        );
    }

    /// A stopped set starts again on a new token: the supervisor stops the
    /// workers at a loss and starts them after a new registration.
    #[tokio::test]
    async fn the_workers_start_again_after_a_stop() {
        let started = Arc::new(AtomicU32::new(0));
        let stopped = Arc::new(AtomicU32::new(0));
        let shutdown = CancellationToken::new();
        let workers = {
            let (started, stopped) = (started.clone(), stopped.clone());
            workers(&shutdown, move |token| {
                let (started, stopped) = (started.clone(), stopped.clone());
                async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    token.cancelled().await;
                    stopped.fetch_add(1, Ordering::SeqCst);
                }
            })
        };
        workers.start().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(workers.stop().await);
        assert_eq!(
            (
                started.load(Ordering::SeqCst),
                stopped.load(Ordering::SeqCst)
            ),
            (1, 1)
        );
        assert!(!shutdown.is_cancelled(), "a stop cancelled the server");
        workers.start().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(started.load(Ordering::SeqCst), 2, "no new set started");
        shutdown.cancel();
        assert!(workers.stop().await);
        assert_eq!(stopped.load(Ordering::SeqCst), 2);
    }

    /// A server that fails at startup removes its own PID file, and keeps the
    /// file of another server that shares its port number.
    #[test]
    fn a_failed_start_removes_only_its_own_pid_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("extenddb-18443.pid");
        std::fs::write(&path, "424242\n").unwrap();
        remove_own_pid_file(&path);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "424242\n");
        std::fs::write(&path, format!("{}\n", std::process::id())).unwrap();
        remove_own_pid_file(&path);
        assert!(!path.exists());
    }

    #[test]
    fn ignore_clock_skew_needs_dev_mode() {
        assert!(!skips_clock_skew_check(true, false));
        assert!(skips_clock_skew_check(true, true));
    }
}
