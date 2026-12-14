// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A malformed line of the PostgreSQL password file (`.pgpass`) as the
//! commands print it: never with its content, which holds a password, and
//! with ExtendDB's own warning naming the file and the line number. The
//! driver's warning that the file's permissions are not strict enough is
//! still printed.
//!
//! The cases on a host that does not resolve need no server: each command
//! reads the password file before it connects. The deployment cases build a
//! deployment with `extenddb init` on the server that
//! `EXTENDDB_TEST_PG_CONNECTION_STRING` names, and connect with a password
//! from the file; without it they report a skip and pass, and
//! `EXTENDDB_TEST_PG_REQUIRED` turns the skip into a failure.
//! `EXTENDDB_TEST_SERVE_PORT` sets the port `serve` binds (default 0).

#![cfg(all(feature = "postgres", target_os = "linux"))]

use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use sqlx::Connection;

/// The password on the malformed line.
const SECRET: &str = "SENTINEL2098PGPASS";

/// The start of ExtendDB's warning for line 1.
const WARNING: &str = "Line 1 of the PostgreSQL password file ";

/// The driver's own event for a malformed line, which shows it whole.
const DRIVER_LINE: &str = "Malformed line in pgpass file";

/// A directory removed when the test ends, a failed test included.
struct Dir(PathBuf);

impl Dir {
    fn new(prefix: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).expect("a directory for the config");
        Self(dir)
    }

    /// Write `.pgpass` in the directory, which is the home of every
    /// command, with `mode`.
    fn pgpass(&self, body: &str, mode: u32) -> PathBuf {
        let path = self.0.join(".pgpass");
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
        path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn extenddb(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_extenddb"));
    command
        .current_dir(dir)
        .env("HOME", dir)
        .env_remove("PGPASSFILE")
        .env_remove("PGPASSWORD")
        .env_remove("EXTENDDB__STORAGE__POSTGRES__CONNECTION_STRING")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Everything `command` printed, asserted to hold no part of [`SECRET`]
/// and no driver line for a malformed line.
fn printed(command: &mut Command) -> String {
    let output = command.output().expect("run extenddb");
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_clean(&all);
    all
}

fn assert_clean(all: &str) {
    assert!(!all.contains(SECRET), "the password was printed:\n{all}");
    assert!(
        !all.contains(DRIVER_LINE),
        "the driver's line was printed:\n{all}"
    );
}

/// The lines of `all` that hold ExtendDB's warning for line 1 of `pgpass`.
fn warnings<'a>(all: &'a str, pgpass: &Path) -> Vec<&'a str> {
    let named = format!("{WARNING}{} has fewer than five fields", pgpass.display());
    all.lines().filter(|l| l.contains(&named)).collect()
}

fn migrate(dir: &Dir, connection_string: &str) -> String {
    migrate_with(dir, connection_string, &[])
}

/// [`migrate`] with the environment variables `env` set.
fn migrate_with(dir: &Dir, connection_string: &str, env: &[(&str, &OsStr)]) -> String {
    run_with(dir, &["migrate"], &[], connection_string, env)
}

/// `extenddb <before> --config <config> <after>`, the config naming
/// `connection_string`, with the environment variables `env` set.
fn run_with(
    dir: &Dir,
    before: &[&str],
    after: &[&str],
    connection_string: &str,
    env: &[(&str, &OsStr)],
) -> String {
    let config = dir.0.join("extenddb.toml");
    std::fs::write(
        &config,
        format!("[storage.postgres]\nconnection_string = {connection_string:?}\n"),
    )
    .unwrap();
    let mut command = extenddb(&dir.0);
    command
        .args(before)
        .arg("--config")
        .arg(&config)
        .args(after);
    for (key, value) in env {
        command.env(key, value);
    }
    printed(&mut command)
}

/// The other commands that connect with the configured connection string
/// warn once before they connect; the host does not resolve, so each then
/// fails to connect. `catalog-check` connects through a pool of its own,
/// `settings` through the settings store, `encryption-key status` through
/// the management store, `backup list` through the server components.
#[test]
fn the_other_commands_warn_about_a_malformed_pgpass_line() {
    let dir = Dir::new("pgpass-commands");
    let pgpass = dir.pgpass(&format!("h.invalid:5432:d:{SECRET}\n"), 0o600);
    let commands: [(&[&str], &[&str]); 4] = [
        (&["catalog-check"], &[]),
        (&["settings"], &["list"]),
        (&["encryption-key", "status"], &[]),
        (&["backup", "list"], &[]),
    ];
    for (before, after) in commands {
        let all = run_with(&dir, before, after, "postgresql://u@h.invalid/d", &[]);
        assert_eq!(warnings(&all, &pgpass).len(), 1, "{before:?}:\n{all}");
        assert!(
            all.contains("failed to lookup address information"),
            "{before:?} reached a server:\n{all}"
        );
    }
}

/// A short line for the configured server is the line the driver logs; a
/// short line for another server it skips before the line ends, so it gets
/// no warning either.
#[test]
fn migrate_does_not_print_a_malformed_pgpass_line() {
    let dir = Dir::new("pgpass-migrate");
    let pgpass = dir.pgpass(
        &format!("h.invalid:5432:d:{SECRET}\nother.invalid:5432:{SECRET}\n"),
        0o600,
    );
    let all = migrate(&dir, "postgresql://u@h.invalid/d");
    assert_eq!(warnings(&all, &pgpass).len(), 1, "one warning:\n{all}");
    assert!(!all.contains("Line 2 of"), "{all}");
}

/// A connection string with a password does not read the file, so it gets
/// no warning.
#[test]
fn migrate_with_a_password_does_not_warn_about_the_pgpass_file() {
    let dir = Dir::new("pgpass-migrate-password");
    let pgpass = dir.pgpass(&format!("h.invalid:5432:d:{SECRET}\n"), 0o600);
    for conn in [
        "postgresql://u:pw@h.invalid/d",
        "postgresql://u@h.invalid/d?password=pw",
    ] {
        let all = migrate(&dir, conn);
        assert!(warnings(&all, &pgpass).is_empty(), "{conn}:\n{all}");
    }
}

/// The driver skips a file that group or others can read and says so; that
/// warning is kept, as often as the command printed it before the scan
/// existed (3 lines for this `migrate`), since the scan's own parse of the
/// string does not log the driver's events. The line in the file is not
/// malformed for anyone.
#[test]
fn migrate_keeps_the_driver_warning_about_the_pgpass_permissions() {
    let dir = Dir::new("pgpass-migrate-mode");
    let pgpass = dir.pgpass(&format!("h.invalid:5432:d:{SECRET}\n"), 0o644);
    let all = migrate(&dir, "postgresql://u@h.invalid/d");
    let permissions = all
        .lines()
        .filter(|l| l.contains("Permissions are not strict enough"))
        .count();
    assert_eq!(permissions, 3, "permissions warnings:\n{all}");
    assert!(warnings(&all, &pgpass).is_empty(), "{all}");
}

/// The scan reads `PGPASSFILE` first and names it in the warning.
#[test]
fn migrate_warns_about_a_malformed_line_of_pgpassfile() {
    let dir = Dir::new("pgpass-migrate-pgpassfile");
    let custom = dir.0.join("custom.pgpass");
    std::fs::write(&custom, format!("h.invalid:5432:d:{SECRET}\n")).unwrap();
    std::fs::set_permissions(&custom, std::fs::Permissions::from_mode(0o600)).unwrap();
    let all = migrate_with(
        &dir,
        "postgresql://u@h.invalid/d",
        &[("PGPASSFILE", custom.as_os_str())],
    );
    assert_eq!(warnings(&all, &custom).len(), 1, "one warning:\n{all}");
}

/// When `PGPASSFILE` gives the password the driver reads no other file, so
/// a malformed line of `~/.pgpass` gets no warning.
#[test]
fn migrate_stops_at_the_password_pgpassfile_gives() {
    let dir = Dir::new("pgpass-migrate-pgpassfile-found");
    let custom = dir.0.join("custom.pgpass");
    std::fs::write(&custom, "h.invalid:5432:d:u:pw\n").unwrap();
    std::fs::set_permissions(&custom, std::fs::Permissions::from_mode(0o600)).unwrap();
    let pgpass = dir.pgpass(&format!("h.invalid:5432:d:{SECRET}\n"), 0o600);
    let all = migrate_with(
        &dir,
        "postgresql://u@h.invalid/d",
        &[("PGPASSFILE", custom.as_os_str())],
    );
    assert!(warnings(&all, &pgpass).is_empty(), "{all}");
    assert!(!all.contains(WARNING), "{all}");
}

/// With `PGPASSWORD` set the driver reads no password file, so a malformed
/// line gets no warning.
#[test]
fn migrate_with_pgpassword_does_not_warn_about_the_pgpass_file() {
    let dir = Dir::new("pgpass-migrate-pgpassword");
    let pgpass = dir.pgpass(&format!("h.invalid:5432:d:{SECRET}\n"), 0o600);
    let all = migrate_with(
        &dir,
        "postgresql://u@h.invalid/d",
        &[("PGPASSWORD", OsStr::new("pw"))],
    );
    assert!(warnings(&all, &pgpass).is_empty(), "{all}");
}

/// `serve`, `migrate` and `verify` on a deployment whose connection string
/// has no password: the password comes from the second line of the file,
/// after a malformed first line for the same server.
#[test]
fn serve_migrate_and_verify_do_not_print_a_malformed_pgpass_line() {
    let Some(base) = pg_base() else {
        return;
    };
    // `init` reads the file too, for its admin connection, before it sets
    // the password it is given; the line is malformed for that lookup.
    let d = Deployment::new(&base, Some(&format!("*:*:*:{SECRET}\n")));
    let pgpass = d.dir.pgpass(
        &format!(
            "{host}:{port}:{catalog}:{SECRET}\n{host}:{port}:*:{app}:{APP_PASSWORD}\n",
            host = d.host,
            port = d.port,
            catalog = d.catalog,
            app = d.app,
        ),
        0o600,
    );
    let config = d.config_without_password();
    for command in ["migrate", "verify", "catalog-check"] {
        let all = printed(extenddb(&d.dir.0).arg(command).arg("--config").arg(&config));
        assert_eq!(warnings(&all, &pgpass).len(), 1, "{command}:\n{all}");
        assert!(!all.contains("Cannot connect"), "{command}:\n{all}");
    }
    // `manage` talks to the server over HTTPS and opens no PostgreSQL
    // connection: its standard output stays the JSON it prints.
    // `PGPASSFILE` names `~/.pgpass`, so the driver reads the file twice; the
    // banner still holds its warning once.
    let (all, manage) = d.serve(&config, &[("PGPASSFILE", pgpass.as_os_str())], |port| {
        let output = extenddb(&d.dir.0)
            .arg("manage")
            .arg("--config")
            .arg(&config)
            .args(["--endpoint", &format!("https://127.0.0.1:{port}")])
            .args(["--user", "admin", "list-accounts"])
            .env("EXTENDDB_PASSWORD", &d.admin_password)
            .output()
            .expect("run manage");
        assert!(output.status.success(), "manage: {output:?}");
        String::from_utf8(output.stdout).expect("UTF-8")
    });
    assert!(all.contains(" catalog_db="), "serve did not start:\n{all}");
    assert_clean(&manage);
    assert!(
        manage.trim_start().starts_with(['[', '{']) && !manage.contains(WARNING),
        "manage printed more than its JSON:\n{manage}"
    );
    // The catalog check logs the warning; the server prints it in its
    // banner and logs it again once its subscriber is set.
    assert_eq!(warnings(&all, &pgpass).len(), 3, "serve:\n{all}");
}

/// The server `EXTENDDB_TEST_PG_CONNECTION_STRING` names, or `None` (a
/// skip) when it is not set and `EXTENDDB_TEST_PG_REQUIRED` allows that.
fn pg_base() -> Option<String> {
    let base = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").unwrap_or_default();
    if base.trim().is_empty() {
        let required =
            std::env::var("EXTENDDB_TEST_PG_REQUIRED").is_ok_and(|v| !v.is_empty() && v != "0");
        assert!(
            !required,
            "EXTENDDB_TEST_PG_CONNECTION_STRING is not set, and EXTENDDB_TEST_PG_REQUIRED \
             says this job must reach a PostgreSQL server"
        );
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set.");
        return None;
    }
    Some(base.trim().trim_end_matches('/').to_owned())
}

/// `encryption-key set-data-connection` given a data database connection
/// string with no password, and the commands that read it back from the
/// catalog: each warns about the line for the data database, which differs
/// from the line for the catalog database.
#[test]
fn a_stored_data_connection_string_warns_about_a_malformed_pgpass_line() {
    let Some(base) = pg_base() else {
        return;
    };
    let d = Deployment::new(&base, None);
    let pgpass = d.dir.pgpass(
        &format!(
            "{host}:{port}:{catalog}:{SECRET}\n{host}:{port}:{data}:{SECRET}\n\
             {host}:{port}:*:{app}:{APP_PASSWORD}\n",
            host = d.host,
            port = d.port,
            catalog = d.catalog,
            data = d.data,
            app = d.app,
        ),
        0o600,
    );
    let config = d.config_without_password();
    let kek = d.dir.0.join("kek.b64");
    // 32 bytes of 'A', in base64.
    std::fs::write(&kek, "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=\n").unwrap();
    std::fs::set_permissions(&kek, std::fs::Permissions::from_mode(0o600)).unwrap();
    let all = printed(
        extenddb(&d.dir.0)
            .args(["encryption-key", "switch", "--yes", "--key-file"])
            .arg(&kek)
            .arg("--config")
            .arg(&config),
    );
    assert_eq!(warnings(&all, &pgpass).len(), 1, "switch:\n{all}");
    let mut body = std::fs::read_to_string(&config).unwrap();
    body.push_str(&format!(
        "\n[auth.encryption]\nkey_file = {:?}\n",
        kek.display().to_string()
    ));
    std::fs::write(&config, body).unwrap();
    let data = format!("postgresql://{}@{}:{}/{}", d.app, d.host, d.port, d.data);
    let mut set = extenddb(&d.dir.0);
    set.args(["encryption-key", "set-data-connection", "--yes", "--config"])
        .arg(&config)
        .stdin(Stdio::piped());
    let mut child = set.spawn().unwrap();
    std::io::Write::write_all(&mut child.stdin.take().unwrap(), data.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_clean(&all);
    assert!(all.contains("was written"), "set-data-connection:\n{all}");
    let line_2 = format!(
        "Line 2 of the PostgreSQL password file {} has fewer than five fields",
        pgpass.display()
    );
    let count = |all: &str, what: &str| all.lines().filter(|l| l.contains(what)).count();
    assert_eq!(count(&all, &line_2), 1, "set-data-connection:\n{all}");
    for command in ["migrate", "verify", "catalog-check"] {
        let all = printed(extenddb(&d.dir.0).arg(command).arg("--config").arg(&config));
        assert_eq!(warnings(&all, &pgpass).len(), 1, "{command}:\n{all}");
        assert_eq!(count(&all, &line_2), 1, "{command}:\n{all}");
    }
}

/// A child process killed and reaped when dropped, so a failed assertion
/// does not leave a server running.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The application user's password, which the second line of the file
/// gives.
const APP_PASSWORD: &str = "app2098pw";

struct Deployment {
    dir: Dir,
    admin: String,
    admin_password: String,
    host: String,
    port: String,
    app: String,
    catalog: String,
    data: String,
    config: PathBuf,
}

impl Deployment {
    /// A deployment on `base`, with `.pgpass` holding `pgpass` while `init`
    /// runs (no file when `None`).
    fn new(base: &str, pgpass: Option<&str>) -> Self {
        let (_, authority) = base.split_once("://").expect("a URL");
        let (userinfo, host_port) = authority.rsplit_once('@').expect("an admin user");
        let (admin_user, admin_password) = userinfo.split_once(':').unwrap_or((userinfo, ""));
        let (host, port) = host_port.rsplit_once(':').unwrap_or((host_port, "5432"));
        let stem = format!("p2098_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let dir = Dir::new("pgpass-serve");
        let config = dir.0.join("init.toml");
        let mut d = Self {
            dir,
            admin: base.to_owned(),
            admin_password: String::new(),
            host: host.to_owned(),
            port: port.to_owned(),
            app: format!("{stem}_app"),
            catalog: format!("{stem}_catalog"),
            data: format!("{stem}_data"),
            config,
        };
        if let Some(body) = pgpass {
            d.dir.pgpass(body, 0o600);
        }
        let all = printed(
            extenddb(&d.dir.0)
                .args(["init", "--pg-host", host, "--pg-port", port])
                .args(["--pg-user", admin_user, "--catalog-db", &d.catalog])
                .args(["--data-db", &d.data, "--extenddb-user", &d.app])
                .arg("--config")
                .arg(&d.config)
                .env("EXTENDDB_PG_PASSWORD", admin_password)
                .env("EXTENDDB_APP_PASSWORD", APP_PASSWORD),
        );
        assert!(all.contains("extenddb init complete"), "init:\n{all}");
        d.admin_password = all
            .lines()
            .find_map(|l| l.split_once("Password: "))
            .and_then(|(_, rest)| rest.split_whitespace().next())
            .expect("init prints the admin password")
            .to_owned();
        d
    }

    /// Init's config with a catalog connection string that has no password.
    fn config_without_password(&self) -> PathBuf {
        let conn = format!(
            "postgresql://{}@{}:{}/{}",
            self.app, self.host, self.port, self.catalog
        );
        let body: String = std::fs::read_to_string(&self.config)
            .expect("the config init wrote")
            .lines()
            .map(|line| {
                if line.starts_with("connection_string = ") {
                    format!("connection_string = {conn:?}\n")
                } else {
                    format!("{line}\n")
                }
            })
            .collect();
        assert!(body.contains(&conn), "no connection string:\n{body}");
        let path = self.dir.0.join("extenddb.toml");
        std::fs::write(&path, body).unwrap();
        path
    }

    /// Run `serve` until it listens, or exits, then `while_up` with its
    /// port; return everything it printed and what `while_up` returned.
    fn serve<T>(
        &self,
        config: &Path,
        env: &[(&str, &OsStr)],
        while_up: impl FnOnce(&str) -> T,
    ) -> (String, T) {
        let port = std::env::var("EXTENDDB_TEST_SERVE_PORT").unwrap_or_else(|_| "0".to_owned());
        let mut command = extenddb(&self.dir.0);
        command
            .args(["serve", "--foreground", "-p", &port, "--config"])
            .arg(config);
        for (key, value) in env {
            command.env(key, value);
        }
        let mut child = Running(command.spawn().unwrap());
        let (tx, rx) = mpsc::channel::<String>();
        for stream in [
            Box::new(child.0.stdout.take().unwrap()) as Box<dyn std::io::Read + Send>,
            Box::new(child.0.stderr.take().unwrap()),
        ] {
            let tx = tx.clone();
            std::thread::spawn(move || {
                for line in BufReader::new(stream).lines().map_while(Result::ok) {
                    let _ = tx.send(line);
                }
            });
        }
        drop(tx);
        let mut lines = Vec::new();
        let mut port = None;
        while let Ok(line) = rx.recv_timeout(Duration::from_secs(60)) {
            port = line
                .split_once("extenddb listening on 127.0.0.1:")
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .map(str::to_owned);
            lines.push(line);
            if port.is_some() {
                break;
            }
        }
        let up = while_up(
            port.as_deref()
                .unwrap_or_else(|| panic!("serve did not listen:\n{}", lines.join("\n"))),
        );
        drop(child);
        while let Ok(line) = rx.recv_timeout(Duration::from_millis(500)) {
            lines.push(line);
        }
        let all = lines.join("\n");
        assert_clean(&all);
        (all, up)
    }

    fn sql(&self, statement: &str) {
        let url = format!("{}/postgres", self.admin);
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            let mut conn = sqlx::PgConnection::connect(&url).await.expect("admin");
            sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()))
                .execute(&mut conn)
                .await
                .unwrap_or_else(|e| panic!("{statement}: {e}"));
        });
    }
}

impl Drop for Deployment {
    fn drop(&mut self) {
        for db in [&self.catalog, &self.data] {
            self.sql(&format!("DROP DATABASE IF EXISTS \"{db}\" WITH (FORCE)"));
        }
        self.sql(&format!("DROP ROLE IF EXISTS \"{}\"", self.app));
    }
}
