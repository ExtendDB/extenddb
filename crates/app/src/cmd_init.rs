// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb init` — initialize a new extenddb deployment (REQ-CAT-011).
//!
//! Creates the catalog and data databases, runs schema migrations,
//! records the data database connection, and generates `extenddb.toml`.

use std::path::Path;

use clap::Args;

use crate::init_helpers::{generate_config, generate_tls_cert_if_needed};
use extenddb_config as config;

#[derive(Args)]
#[allow(clippy::doc_markdown)] // Clap help text, not rustdoc
pub struct InitArgs {
    /// Storage backend. Optional: the binary's compiled-in backend is used;
    /// when given, it is validated against that backend.
    #[arg(long)]
    backend: Option<String>,

    /// Data database name (default: the catalog's name without its
    /// `_catalog` suffix). PostgreSQL backend only.
    #[arg(long)]
    data_db: Option<String>,

    /// Catalog database name (default: extenddb_catalog, or the config
    /// file's). PostgreSQL backend only.
    #[arg(long)]
    catalog_db: Option<String>,

    /// SQLite database file path (default: extenddb.sqlite). The chosen path
    /// is written to the generated config file, so `serve` finds it without
    /// further flags. SQLite backend only.
    #[arg(long)]
    sqlite_path: Option<String>,

    /// PostgreSQL host (hostname, IP address, or absolute Unix socket directory path)
    #[arg(long)]
    pg_host: Option<String>,

    /// PostgreSQL port
    #[arg(long)]
    pg_port: Option<u16>,

    /// PostgreSQL admin user (for CREATE DATABASE)
    #[arg(long)]
    pg_user: Option<String>,

    /// PostgreSQL admin password (required for remote/Aurora connections).
    /// Prefer `EXTENDDB_PG_PASSWORD` to keep the value out of process arguments.
    #[arg(long)]
    pg_pass: Option<String>,

    /// Cassandra contact points (comma-separated host:port)
    #[arg(long)]
    cassandra_contact_points: Option<String>,

    /// Cassandra admin user (for CREATE ROLE)
    #[arg(long)]
    cassandra_user: Option<String>,

    /// Cassandra admin password.
    /// Prefer `EXTENDDB_CASSANDRA_PASSWORD` to keep the value out of process arguments.
    #[arg(long)]
    cassandra_pass: Option<String>,

    /// Cassandra keyspace prefix
    #[arg(long)]
    keyspace_prefix: Option<String>,

    /// Cassandra replication factor for the keyspaces init creates, written
    /// to the config file for later ones (default: 1, for a single node)
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    replication_factor: Option<u32>,

    /// Cassandra datacenter the keyspaces replicate in, written to the
    /// config file (default: datacenter1)
    #[arg(long)]
    datacenter: Option<String>,

    /// extenddb application user
    #[arg(long)]
    extenddb_user: Option<String>,

    /// extenddb application password.
    /// Prefer `EXTENDDB_APP_PASSWORD` to keep the value out of process arguments.
    #[arg(long)]
    extenddb_pass: Option<String>,

    /// Output config file path
    #[arg(long, default_value = "extenddb.toml")]
    config: String,

    /// Server bind address (included as a SAN in the self-signed certificate)
    #[arg(long)]
    bind_addr: Option<String>,

    /// Additional Subject Alternative Name for the self-signed certificate,
    /// repeatable. Added to the default localhost/127.0.0.1/bind-addr list so
    /// the cert is also valid for names like an in-cluster service DNS name.
    #[arg(long = "tls-san")]
    tls_san: Vec<String>,

    /// Overwrite existing config file (default: --no-overwrite, exit 255 if exists)
    #[arg(long, overrides_with = "no_overwrite")]
    overwrite: bool,

    /// Do not overwrite existing config file (exit 255 if exists). This is the default.
    #[arg(long, overrides_with = "overwrite")]
    no_overwrite: bool,
}

/// Search for the rendered docs directory in well-known locations.
///
/// Checks (in order):
/// 1. `docs/rendered/` relative to the current executable
/// 2. `docs/rendered/` relative to the current working directory
/// 3. `~/.extenddb/docs/rendered/`
///
/// Returns the first path that contains a `manifest.json` file.
fn discover_docs_dir() -> Option<String> {
    let candidates: Vec<std::path::PathBuf> = {
        let mut v = Vec::new();
        // Relative to the binary.
        if let Ok(exe) = std::env::current_exe()
            && let Some(dir) = exe.parent()
        {
            v.push(dir.join("docs/rendered"));
            // Also check one level up (binary in target/release/).
            if let Some(parent) = dir.parent() {
                v.push(parent.join("docs/rendered"));
            }
        }
        // Relative to cwd.
        v.push(std::path::PathBuf::from("docs/rendered"));
        // Well-known install path.
        if let Ok(home) = std::env::var("HOME") {
            v.push(std::path::PathBuf::from(format!(
                "{home}/.extenddb/docs/rendered"
            )));
        }
        v
    };

    for candidate in candidates {
        if candidate.join("manifest.json").is_file() {
            // Canonicalize to get an absolute path for the config file.
            if let Ok(abs) = candidate.canonicalize() {
                return Some(abs.to_string_lossy().into_owned());
            }
        }
    }
    None
}

/// How long `init` waits for the catalog's migration lock, which another
/// `init` or a `migrate` may hold.
const INIT_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// The first admin's name and password from `EXTENDDB_ADMIN_USER` and
/// `EXTENDDB_ADMIN_PASSWORD`. An unset or empty variable is no value, so
/// `init` generates it. A value that is set must be valid UTF-8 and must pass
/// the checks the management API applies to a new admin
/// ([`extenddb_server::management::validate_admin_name`] and
/// [`extenddb_server::management::validate_admin_password`]). The error
/// names the variable and the rule, never the value.
fn admin_from_env(
    user: Option<std::ffi::OsString>,
    password: Option<std::ffi::OsString>,
) -> anyhow::Result<(Option<String>, Option<String>)> {
    fn utf8(value: Option<std::ffi::OsString>, name: &str) -> anyhow::Result<Option<String>> {
        value
            .filter(|v| !v.is_empty())
            .map(|v| {
                v.into_string()
                    .map_err(|_| anyhow::anyhow!("{name} must contain valid UTF-8"))
            })
            .transpose()
    }
    let user = utf8(user, "EXTENDDB_ADMIN_USER")?;
    let password = utf8(password, "EXTENDDB_ADMIN_PASSWORD")?;
    if let Some(name) = &user {
        extenddb_server::management::validate_admin_name(name)
            .map_err(|rule| anyhow::anyhow!("EXTENDDB_ADMIN_USER is not valid: {rule}"))?;
    }
    if let Some(password) = &password {
        extenddb_server::management::validate_admin_password(password)
            .map_err(|rule| anyhow::anyhow!("EXTENDDB_ADMIN_PASSWORD is not valid: {rule}"))?;
    }
    Ok((user, password))
}

/// Returns exit code: 0 = success, 255 = existing config preserved.
pub async fn run(args: InitArgs, release: &str) -> anyhow::Result<u8> {
    // The installed backend is authoritative — there is exactly one compiled
    // into this binary. An explicit --backend (or a config file's backend key)
    // is validated against it rather than driving dispatch, so a mismatch is a
    // clear startup error instead of a mis-generated config.
    let backend = extenddb_storage::backend_name()
        .ok_or_else(|| anyhow::anyhow!("no storage backend installed"))?
        .to_owned();
    if let Some(ref requested) = args.backend
        && *requested != backend
    {
        anyhow::bail!(
            "this binary is built with the '{backend}' backend; \
             --backend {requested} requires rebuilding with \
             `cargo build --release --no-default-features --features {requested}`"
        );
    }
    if args.backend.is_none() && Path::new(&args.config).exists() {
        let app_config = config::load(&args.config)?;
        if app_config.storage.backend != backend {
            anyhow::bail!(
                "config file '{}' selects backend '{}', but this binary is built \
                 with the '{backend}' backend",
                args.config,
                app_config.storage.backend,
            );
        }
    }

    println!("=== extenddb init (backend: {backend}) ===");

    // Refuse an admin name or password the management API would refuse before
    // any database work, so a refused value leaves nothing behind.
    admin_from_env(
        std::env::var_os("EXTENDDB_ADMIN_USER"),
        std::env::var_os("EXTENDDB_ADMIN_PASSWORD"),
    )?;

    // Check config file conflict early, before any database work
    if Path::new(&args.config).exists() && !args.overwrite {
        eprintln!(
            "Error: Config file \"{}\" already exists. \
             Use --overwrite to delete and regenerate it.",
            args.config
        );
        return Ok(255);
    }

    // Collect CLI args for backend-specific parsing. Environment-sourced
    // secrets are appended only to this in-process copy, not OS-visible argv.
    let mut cli_args: Vec<String> = std::env::args().collect();
    crate::util::append_secret_arg(
        &mut cli_args,
        "--pg-pass",
        std::env::var_os("EXTENDDB_PG_PASSWORD"),
        "EXTENDDB_PG_PASSWORD",
    )?;
    crate::util::append_secret_arg(
        &mut cli_args,
        "--extenddb-pass",
        std::env::var_os("EXTENDDB_APP_PASSWORD"),
        "EXTENDDB_APP_PASSWORD",
    )?;
    crate::util::append_secret_arg(
        &mut cli_args,
        "--cassandra-pass",
        std::env::var_os("EXTENDDB_CASSANDRA_PASSWORD"),
        "EXTENDDB_CASSANDRA_PASSWORD",
    )?;

    // Extract bind_addr from CLI args
    let bind_addr = extenddb_storage::bootstrapper::helpers::extract_arg(&cli_args, "--bind-addr")
        .unwrap_or_else(|| "127.0.0.1".to_string());

    // Generate the self-signed TLS certificate if it isn't already present,
    // covering the bind address plus any --tls-san values so it matches the URLs
    // clients use. This runs before any database work so that an unusable
    // --tls-san fails before we create users or databases.
    generate_tls_cert_if_needed(&bind_addr, &args.tls_san)?;

    // Create bootstrapper via registry (no hardcoded match!)
    let bootstrapper = extenddb_storage::bootstrapper::create_bootstrapper(&args.config, &cli_args)
        .await
        .map_err(crate::cmd_migrate::storage_err)?;

    // Ensure application user exists.
    bootstrapper
        .ensure_app_user()
        .await
        .map_err(crate::cmd_migrate::op_err)?;

    // Grant the application role to the admin user so CREATE DATABASE ... OWNER
    // succeeds on RDS/Aurora where the admin is not a true superuser.
    bootstrapper
        .grant_app_role_to_admin()
        .await
        .map_err(crate::cmd_migrate::op_err)?;

    // Create the catalog database. PostgreSQL and SQLite abort if it already
    // exists. Cassandra and MongoDB take an existing one, and
    // `init_on_runner` refuses it when it is already initialized.
    bootstrapper
        .create_catalog_db()
        .await
        .map_err(crate::cmd_migrate::op_err)?;

    // Create the data database. PostgreSQL aborts if it already exists. The
    // other backends create nothing here.
    bootstrapper
        .create_data_db()
        .await
        .map_err(crate::cmd_migrate::op_err)?;

    let migrations = extenddb_storage::migrations::installed()
        .ok_or_else(|| anyhow::anyhow!("no storage backend is installed"))?;
    let admin_result = init_on_runner(bootstrapper.as_ref(), migrations, release, &mut |line| {
        println!("{line}");
    })
    .await?;

    if admin_result.already_existed {
        // Already printed by the bootstrap store.
    } else if admin_result.from_env {
        println!(
            "    Admin user '{}' created (credentials from environment).",
            admin_result.username
        );
    } else if let Some(ref password) = admin_result.generated_password {
        println!(
            "\n  ┌─────────────────────────────────────────────────┐\
             \n  │  Admin credentials (shown once, save them now)  │\
             \n  │                                                 │\
             \n  │  Username: {:<36} │\
             \n  │  Password: {:<36} │\
             \n  └─────────────────────────────────────────────────┘\n",
            admin_result.username, password,
        );
    }

    // AI-1: Discover rendered docs directory for the config file.
    let docs_dir = discover_docs_dir();
    if let Some(ref d) = docs_dir {
        println!("--- Documentation found: {d}");
    } else {
        println!(
            "--- Documentation not found. Set docs_dir in the config file \
             to enable /console/docs. Run `python3 docs/build-docs.py` to \
             render documentation."
        );
    }

    // Generate or update extenddb.toml.
    let config_path = &args.config;

    if Path::new(config_path).exists() {
        std::fs::remove_file(config_path)?;
    }
    generate_config(
        config_path,
        &backend,
        bootstrapper.as_ref(),
        &bind_addr,
        docs_dir.as_deref(),
    )?;

    println!(
        "\n=== extenddb init complete ===\nStart the server with: extenddb serve --config {config_path}"
    );

    Ok(0)
}

/// `init` on a backend on the migration runner, all under the migration
/// lock: the catalog's status, then every migration on a store that is not
/// a catalog (`Uninitialized`), then the rows a server needs before it can
/// start, then the data connection rows. A catalog whose migrations are all
/// applied (`Current`) and that has no admin user, which an `init` that
/// stopped after its migrations leaves, gets no migration and the rows it
/// lacks; any other catalog is refused (another `init` may have created it
/// while this one waited). Holding the lock through the rows keeps a server
/// from starting on a catalog that has no encryption key yet. The target
/// carries what the bootstrapper resolved from the command line, so the
/// backend reads no flag itself. `say` prints this function's own lines:
/// the one before the migrations, their notes, and the one that says a
/// stopped `init` is being finished, before its rows.
pub(crate) async fn init_on_runner(
    bootstrapper: &dyn extenddb_storage::bootstrapper::Bootstrapper,
    migrations: &dyn extenddb_storage::migrations::CatalogMigrations,
    release: &str,
    say: &mut dyn FnMut(&str),
) -> anyhow::Result<extenddb_storage::bootstrapper::AdminBootstrapResult> {
    use extenddb_storage::bootstrapper::{finishes_a_stopped_init, write_bootstrap_rows};
    use extenddb_storage::migrations::{RunKind, run_with_status};

    let target = bootstrapper.init_target();
    let lock = migrations
        .lock(&target, INIT_LOCK_TIMEOUT)
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let result = async {
        let status = migrations
            .status_under_lock(&lock, &target)
            .await
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        if finishes_a_stopped_init(bootstrapper, &status)
            .await
            .map_err(crate::cmd_migrate::op_err)?
        {
            say(&format!(
                "--- Finishing a stopped init: {status} and has no admin user."
            ));
        } else {
            say("--- Creating the catalog through its migrations...");
            let report = run_with_status(migrations, &status, &lock, release, RunKind::Create)
                .await
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            for note in &report.notes {
                say(&format!("    {note}"));
            }
            crate::util::print_applied(&report, "    ", "Applied", "migration");
        }
        bootstrapper.hold(&lock);
        let (env_user, env_pass) = admin_from_env(
            std::env::var_os("EXTENDDB_ADMIN_USER"),
            std::env::var_os("EXTENDDB_ADMIN_PASSWORD"),
        )?;
        let admin = write_bootstrap_rows(bootstrapper, env_user.as_deref(), env_pass.as_deref())
            .await
            .map_err(crate::cmd_migrate::op_err)?;
        bootstrapper
            .record_data_connection()
            .await
            .map_err(crate::cmd_migrate::op_err)?;
        Ok(admin)
    }
    .await;
    migrations.release(lock).await;
    result
}

#[cfg(test)]
#[path = "cmd_init_tests.rs"]
mod runner_tests;

#[cfg(test)]
mod tests {
    use super::InitArgs;
    use clap::Args as _;
    use clap::FromArgMatches as _;

    fn parse(args: &[&str]) -> Result<InitArgs, clap::Error> {
        let cmd = InitArgs::augment_args(clap::Command::new("init"));
        let matches =
            cmd.try_get_matches_from(std::iter::once("init").chain(args.iter().copied()))?;
        InitArgs::from_arg_matches(&matches)
    }

    /// Regression test for issue #267: `--sqlite-path` was documented and read
    /// by the SQLite bootstrapper via `extract_arg`, but never declared to
    /// clap, so every invocation was rejected with "unexpected argument"
    /// before the bootstrapper could run.
    #[test]
    fn init_accepts_sqlite_path() {
        let args =
            parse(&["--backend", "sqlite", "--sqlite-path", "/data/x.sqlite"]).expect("parse");
        assert_eq!(args.sqlite_path.as_deref(), Some("/data/x.sqlite"));
    }

    /// `--replication-factor` and `--datacenter` are declared to clap, so
    /// `init` accepts them, in both the spaced and the `=` form. Without the
    /// declarations clap returns "unexpected argument", as it did for
    /// `--sqlite-path` (#267).
    #[test]
    fn init_accepts_replication_factor_and_datacenter() {
        let args = parse(&[
            "--backend",
            "cassandra",
            "--replication-factor",
            "3",
            "--datacenter",
            "dc1",
        ])
        .expect("parse");
        assert_eq!(args.replication_factor, Some(3));
        assert_eq!(args.datacenter.as_deref(), Some("dc1"));

        let args = parse(&["--replication-factor=2", "--datacenter=dc-east.1"]).expect("parse");
        assert_eq!(args.replication_factor, Some(2));
        assert_eq!(args.datacenter.as_deref(), Some("dc-east.1"));
    }

    /// clap refuses an RF that is not a positive integer, before the
    /// bootstrapper reads the arguments.
    #[test]
    fn init_refuses_a_replication_factor_that_is_not_a_positive_integer() {
        for rf in ["0", "-1", "three"] {
            assert!(
                parse(&["--replication-factor", rf]).is_err(),
                "--replication-factor {rf} accepted"
            );
        }
    }

    /// The control: an actually-unknown flag must still be rejected, proving
    /// the test above discriminates on the declaration rather than on clap
    /// somehow accepting arbitrary arguments.
    #[test]
    fn init_rejects_unknown_flags() {
        assert!(parse(&["--sqlite-pathological", "/data/x.sqlite"]).is_err());
    }
}
