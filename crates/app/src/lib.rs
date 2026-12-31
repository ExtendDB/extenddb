// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! ExtendDB application/CLI library.
//!
//! Owns the command-line interface (`serve`, `init`, `destroy`, `backup`,
//! `verify`, `migrate`, `status`, `stop`, `settings`, `manage`,
//! `catalog-check`, `encryption-key`, `healthcheck`) and the
//! subcommand dispatch. It is backend-agnostic: a backend's thin `main`
//! installs its backend with
//! [`set_backend`](extenddb_storage::set_backend) and then calls [`run`]:
//!
//! ```ignore
//! fn main() -> anyhow::Result<()> {
//!     extenddb_storage::set_backend(my_backend::backend())?;
//!     extenddb_app::run(extenddb_app::BuildInfo {
//!         version: env!("CARGO_PKG_VERSION"),
//!         git_hash: env!("MY_GIT_HASH"),
//!         build_time: env!("MY_BUILD_TIME"),
//!         test_hooks_enabled: false,
//!     })
//! }
//! ```
//!
//! A backend that adds HTTP routes or a per-request observer calls
//! [`run_with`] with an [`Extensions`] value; [`run`] is the same call with the
//! empty default:
//!
//! ```ignore
//! extenddb_app::run_with(
//!     build,
//!     extenddb_app::Extensions::default()
//!         .with_router("/_mybackend/status", status_router())
//!         .with_request_observer(my_observer)
//!         .with_console_tab("My backend", "mybackend", page_router()),
//! )
//! ```

mod cmd_backup;
mod cmd_catalog_check;
mod cmd_destroy;
mod cmd_encryption_key;
mod cmd_healthcheck;
mod cmd_init;
mod cmd_manage;
mod cmd_migrate;
mod cmd_migrate_runner;
mod cmd_serve;
mod cmd_settings;
mod cmd_status;
mod cmd_stop;
mod cmd_verify;
mod init_helpers;
mod manage_http;
mod manage_types;
mod serve_catalog;
mod serve_helpers;
mod util;

use clap::{Parser, Subcommand};

/// Build provenance supplied by the deployed binary.
///
/// Defined by `extenddb-server` (which consumes it for the startup banner and
/// console version string) and re-exported here so a thin `main` only needs the
/// `extenddb-app` dependency.
pub use extenddb_server::BuildInfo;

/// A thin binary's extension points, re-exported from `extenddb-server` so a
/// thin `main` needs only the `extenddb-app` dependency to use them. Pass an
/// [`Extensions`] to [`run_with`]; [`run`] uses the empty default.
pub use extenddb_server::{
    ConsoleIdentity, ConsoleTab, Extensions, RequestObserver, RequestRecord,
};

/// The console's HTML helpers (`nav_bar`, `layout_with_version_csrf`, `escape`),
/// so a console tab's page renders the console's layout from its
/// [`ConsoleIdentity`] with the one `extenddb-app` dependency.
pub mod console_html {
    pub use extenddb_server::console::html::*;
}

/// The `axum` the server is built with, so a thin binary builds its
/// [`Extensions::http`] routers against the same `Router` type without naming
/// the version itself.
pub use extenddb_server::axum;

#[derive(Parser)]
#[command(name = "extenddb", about = "ExtendDB — DynamoDB-compatible API server")]
struct Cli {
    /// Print version and exit
    #[arg(short = 'V', long)]
    version: bool,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Start the extenddb server
    Serve(cmd_serve::ServeArgs),
    /// Initialize a new extenddb deployment
    Init(cmd_init::InitArgs),
    /// Tear down a extenddb deployment (the databases; the backup store is left untouched)
    Destroy(cmd_destroy::DestroyArgs),
    /// List, purge or sync the backups of the configured backup store, migrate in-catalog
    /// backups into it, or remove a restore target
    Backup(cmd_backup::BackupArgs),
    /// Validate a extenddb deployment
    Verify(cmd_verify::VerifyArgs),
    /// Apply catalog migrations (exit 0 up to date or applied, 1 error, 3 pending without --yes,
    /// 4 the catalog has a breaking migration this binary lacks, 5 a person must act, 6 the
    /// catalog stayed locked)
    Migrate(cmd_migrate::MigrateArgs),
    /// Check if the extenddb server is running
    Status(cmd_status::StatusArgs),
    /// Stop the running extenddb server
    Stop(cmd_stop::StopArgs),
    /// Read or write runtime settings
    Settings(cmd_settings::SettingsArgs),
    /// Manage admin users and accounts via the management API
    Manage(cmd_manage::ManageArgs),
    /// Check catalog and data database integrity
    CatalogCheck(cmd_catalog_check::CatalogCheckArgs),
    /// Show or change the key that encrypts stored secrets: status, switch, rewrap, rotate,
    /// reset, set-data-connection (exit 0 done or previewed, 1 refused, 3 to 5 the catalog's
    /// migrations are not current, 6 the catalog stayed locked)
    EncryptionKey(cmd_encryption_key::EncryptionKeyArgs),
    /// Probe the local /health endpoint over HTTPS (exit 0 healthy, 1 not)
    Healthcheck(cmd_healthcheck::HealthcheckArgs),
    /// Print version, catalog version, git commit, and build timestamp
    Version,
}

/// Parse the command line and dispatch the selected subcommand.
///
/// The backend must already be installed via
/// [`extenddb_storage::set_backend`] before this is called. The same as
/// [`run_with`] with the empty [`Extensions::default`].
///
/// # Errors
///
/// Returns any error produced by the selected subcommand.
pub fn run(build: BuildInfo) -> anyhow::Result<()> {
    run_with(build, Extensions::default())
}

/// Parse the command line and dispatch the selected subcommand, handing a thin
/// binary's [`Extensions`] to the `serve` subcommand.
///
/// The backend must already be installed via
/// [`extenddb_storage::set_backend`] before this is called. Every subcommand
/// other than `serve` ignores the extensions, so a binary that passes routers
/// or an observer keeps the full command line.
///
/// # Errors
///
/// Returns any error produced by the selected subcommand.
pub fn run_with(build: BuildInfo, extensions: Extensions) -> anyhow::Result<()> {
    let cli = Cli::parse();

    if cli.version {
        print_version(build);
        return Ok(());
    }

    match cli.command.unwrap_or(Command::Version) {
        Command::Serve(args) => cmd_serve::run(&args, build, extensions),
        Command::Init(args) => {
            let code = run_interactive(cmd_init::run(args, build.version))?;
            if code != 0 {
                std::process::exit(i32::from(code));
            }
            Ok(())
        }
        Command::Destroy(args) => run_interactive(cmd_destroy::run(args)),
        Command::Backup(args) => {
            let result = run_interactive(cmd_backup::run(args, build.version));
            // A catalog the backend refused: the message `serve` prints for
            // the status, and its exit code (3 behind, 6 while a migration
            // runs).
            if let Err(e) = &result
                && let Some(refusal) = e.downcast_ref::<extenddb_server::CatalogRefusal>()
            {
                eprintln!("Error: cannot open the catalog: {refusal}");
                std::process::exit(i32::from(refusal.exit_code));
            }
            result
        }
        Command::Verify(args) => {
            let code = run_interactive(cmd_verify::run(args, build.version))?;
            if code != 0 {
                std::process::exit(i32::from(code));
            }
            Ok(())
        }
        Command::Migrate(args) => {
            // 0 up to date or applied, else the catalog status's code (3 for
            // a preview that found work); errors exit 1 through main.
            let code = run_interactive(cmd_migrate::run(args, build.version))?;
            if code != 0 {
                std::process::exit(i32::from(code));
            }
            Ok(())
        }
        Command::Status(args) => {
            cmd_status::run(&args);
            Ok(())
        }
        Command::Stop(args) => {
            cmd_stop::run(&args);
            Ok(())
        }
        Command::Settings(args) => run_interactive(cmd_settings::run(args)),
        Command::Manage(args) => run_interactive(cmd_manage::run(args)),
        Command::CatalogCheck(args) => run_interactive(cmd_catalog_check::run(args, build.version)),
        Command::EncryptionKey(args) => {
            let code = run_interactive(cmd_encryption_key::run(args))?;
            if code != 0 {
                std::process::exit(i32::from(code));
            }
            Ok(())
        }
        Command::Healthcheck(args) => match cmd_healthcheck::run(&args) {
            Ok(()) => Ok(()),
            Err(e) => {
                eprintln!("healthcheck failed: {e}");
                std::process::exit(1);
            }
        },
        Command::Version => {
            print_version(build);
            Ok(())
        }
    }
}

/// Print version, catalog version, git commit hash, and build timestamp.
fn print_version(build: BuildInfo) {
    println!("extenddb {}", build.version);

    // One backend is compiled into this binary; report the catalog it needs:
    // the highest migration it carries, or a backend's catalog version.
    match extenddb_storage::backend_name() {
        Some(backend) => println!(
            "catalog {} ({backend})",
            extenddb_storage::migrations::binary_catalog_label()
        ),
        None => println!("catalog unknown (no backend installed)"),
    }

    println!("commit {}", build.git_hash);
    println!("built {}", build.build_time);
    println!(
        "test-hooks {}",
        if build.test_hooks_enabled {
            "enabled"
        } else {
            "disabled"
        }
    );
    // The backup jobs' pause points (`EXTENDDB_BACKUP_PAUSE`) are this
    // crate's feature, not the binary's, so they are read here. The line is
    // printed only on such a build; `test-hooks` above stays the MongoDB
    // hooks' line that `devtools/run-mongodb-tests` reads.
    if cfg!(feature = "backup-test-hooks") {
        println!("backup-test-hooks enabled");
    }
}

/// The warning for a failed logging install, or none when a subscriber is already
/// set: a thin bin may install its own before the command runs, and logging then
/// works as it chose.
fn logging_init_warning(err: impl std::fmt::Display, subscriber_set: bool) -> Option<String> {
    (!subscriber_set).then(|| format!("Warning: logging init failed: {err}"))
}

/// Run an async subcommand with a single-threaded tokio runtime and stderr logging.
/// All non-serve subcommands are interactive (D-24).
fn run_interactive<T>(
    future: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    use tracing_subscriber::fmt::writer::MakeWriterExt;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    // The warning about unread connection string parameters is logged when
    // the configuration loads, so it goes to stderr: `manage` connects to no
    // database and its stdout is JSON. Other events stay on stdout.
    let writer = std::io::stderr
        .with_filter(extenddb_server::log_filter::is_unread_parameter_warning)
        .or_else(std::io::stdout);
    tracing_subscriber::fmt()
        .with_writer(writer)
        .finish()
        .with(extenddb_server::log_filter::driver_parameter_filter())
        .try_init()
        .unwrap_or_else(|e| {
            if let Some(w) = logging_init_warning(e, tracing::dispatcher::has_been_set()) {
                eprintln!("{w}");
            }
        });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    run_then_shut_down(runtime, future)
}

/// How long the process waits at exit for the runtime's blocking threads
/// after the command's future returns. A thread parked in a filesystem call
/// on a mount that has stopped answering (a backup store check the engine
/// abandoned at its bound) returns only when the mount does; past this bound
/// the thread is detached and the process exits without it.
pub(crate) const RUNTIME_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Run `future` to completion on `runtime`, then end the runtime within
/// [`RUNTIME_SHUTDOWN_TIMEOUT`]. Dropping the runtime instead joins every
/// blocking thread, so one parked syscall held the process open past its
/// shutdown until SIGKILL.
pub(crate) fn run_then_shut_down<T>(
    runtime: tokio::runtime::Runtime,
    future: impl std::future::Future<Output = T>,
) -> T {
    let output = runtime.block_on(future);
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    output
}

#[cfg(test)]
mod tests {
    use super::{RUNTIME_SHUTDOWN_TIMEOUT, logging_init_warning, run_then_shut_down};

    /// A thin bin that installed its own subscriber before the command ran (the
    /// Couchbase binary does, to log to stderr) has logging: the failed second
    /// install is not worth a warning. With no subscriber set it still is.
    #[test]
    fn a_failed_logging_install_warns_only_when_no_subscriber_is_set() {
        assert_eq!(logging_init_warning("boom", true), None);
        assert_eq!(
            logging_init_warning("boom", false).as_deref(),
            Some("Warning: logging init failed: boom")
        );
    }

    /// A blocking task that never returns (a filesystem call on a mount that
    /// has stopped answering) whose handle the caller dropped does not hold
    /// the runtime's end past the bound, on both runtimes the binary builds
    /// (`serve`'s multi-thread one and the commands' current-thread one).
    #[test]
    fn a_parked_blocking_thread_does_not_hold_the_runtime_past_its_bound() {
        let builders = [
            tokio::runtime::Builder::new_multi_thread(),
            tokio::runtime::Builder::new_current_thread(),
        ];
        for mut builder in builders {
            let runtime = builder.enable_all().build().unwrap();
            let (done, finished) = std::sync::mpsc::channel();
            let started = std::time::Instant::now();
            std::thread::spawn(move || {
                run_then_shut_down(runtime, async {
                    // Parked for good; the thread is leaked on purpose and
                    // dies with the test process.
                    drop(tokio::task::spawn_blocking(|| {
                        loop {
                            std::thread::park();
                        }
                    }));
                    // Let the blocking pool pick the task up before the
                    // runtime ends, so a thread is parked when it does.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                });
                let _ = done.send(());
            });
            // The test's own guard, well past the bound: a shutdown that
            // joins the parked thread fails here instead of hanging.
            finished
                .recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT * 6)
                .expect("the runtime ends within its shutdown bound");
            let elapsed = started.elapsed();
            assert!(
                elapsed < RUNTIME_SHUTDOWN_TIMEOUT * 3,
                "the runtime's end took {elapsed:?}"
            );
        }
    }
}
