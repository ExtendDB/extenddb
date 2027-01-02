// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The PostgreSQL connection string as the commands print it, with its
//! password hidden: `migrate`'s `Catalog:` line and its errors, and `serve`'s
//! `storage:` line, its startup log line and its refusal.
//!
//! `migrate` prints the `Catalog:` line before it connects, so the cases for
//! each form of the string need no server. `serve` prints its `storage:` line
//! and its startup log line only once the catalog check passes, so those
//! cases build a deployment with `extenddb init` on the server that
//! `EXTENDDB_TEST_PG_CONNECTION_STRING` names, as the `PostgreSQL` storage
//! tests do; without it they report a skip and pass, and
//! `EXTENDDB_TEST_PG_REQUIRED` turns the skip into a failure.
//! `EXTENDDB_TEST_SERVE_PORT` sets the port `serve` binds (default 0). The
//! serve tests run in parallel by default, so a fixed port needs
//! `--test-threads=1`.

#![cfg(feature = "postgres")]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use sqlx::Connection;

const SECRET: &str = "SENTINEL7771441";

/// The password of the first admin `init` creates.
const ADMIN_PASSWORD: &str = "AdminThrowaway1784";

/// A directory removed when the test ends, a failed test included.
struct Dir(PathBuf);

impl Dir {
    fn new(prefix: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).expect("a directory for the config");
        Self(dir)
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
        .env_remove("EXTENDDB__STORAGE__POSTGRES__CONNECTION_STRING")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

/// Everything `command` printed, asserted to hold no part of [`SECRET`].
fn printed(command: &mut Command) -> String {
    let output = command.output().expect("run extenddb");
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!all.contains(SECRET), "the password was printed:\n{all}");
    all
}

/// The first line of `all` that starts with `prefix`, without it.
fn line_after<'a>(all: &'a str, prefix: &str) -> &'a str {
    all.lines()
        .find_map(|line| line.trim_start().strip_prefix(prefix))
        .unwrap_or_else(|| panic!("no {prefix:?} line:\n{all}"))
        .trim()
}

/// What `migrate` prints after `Catalog:` for `connection_string`, written
/// in the config file, or in the environment when `in_env`.
fn catalog_line(connection_string: &str, in_env: bool) -> String {
    let dir = Dir::new("migrate-catalog-line");
    let config = dir.0.join("extenddb.toml");
    let body = if in_env {
        "[storage.postgres]\n".to_owned()
    } else {
        format!("[storage.postgres]\nconnection_string = {connection_string:?}\n")
    };
    std::fs::write(&config, body).unwrap();
    let mut command = extenddb(&dir.0);
    command.arg("migrate").arg("--config").arg(&config);
    if in_env {
        command.env(
            "EXTENDDB__STORAGE__POSTGRES__CONNECTION_STRING",
            connection_string,
        );
    }
    let all = printed(&mut command);
    line_after(&all, "Catalog:")
        .strip_suffix(" (postgres)")
        .unwrap_or_else(|| panic!("no backend after the location:\n{all}"))
        .to_owned()
}

#[test]
fn migrate_shows_each_form_with_its_password_hidden() {
    for (input, shown) in [
        (
            format!("postgresql://u:pa@ss:{SECRET}@h.invalid:5432/d"),
            "postgresql://u:***@h.invalid:5432/d",
        ),
        (
            format!("postgresql://u:SE/{SECRET}@h1.invalid:5432,h2.invalid:5432/d?sslmode=require"),
            "postgresql://u:***@h1.invalid:5432,h2.invalid:5432/d?sslmode=require",
        ),
        (
            format!("postgresql:///d?host=/tmp&password={SECRET}"),
            "postgresql:///d?host=/tmp&password=***",
        ),
        (
            format!("postgresql://u:PW@h.invalid/d?sslmode=require&password={SECRET}"),
            "postgresql://u:***@h.invalid/d?sslmode=require&password=***",
        ),
        (
            format!("postgresql://u@h.invalid/d?password={SECRET}&sslmode=require"),
            "postgresql://u@h.invalid/d?password=***",
        ),
        (
            format!("postgresql://u@h.invalid/d?sslmode=require&pass%77ord={SECRET}"),
            "postgresql://u@h.invalid/d?sslmode=require&pass%77ord=***",
        ),
        // The key starts before the last `@`, and the `?` ends the authority
        // before any `@`: everything from the `:` is hidden.
        (
            format!("postgresql://u:SE?password=C@{SECRET}@h.invalid/d"),
            "postgresql://u:***",
        ),
        (
            format!("post\tgres\nql://u:{SECRET}@h.invalid/d"),
            "postgresql://u:***@h.invalid/d",
        ),
        (
            format!("postgresql://u:{SECRET}@h.invalid:5432/d?application_name=svc@node1"),
            "postgresql://u:***@h.invalid:5432/d?application_name=svc@node1",
        ),
        (
            format!("pg://u:{SECRET}@h.invalid:5432/d"),
            "pg://u:***@h.invalid:5432/d",
        ),
        (format!("host=127.0.0.1 user=edb password={SECRET}"), "***"),
    ] {
        assert_eq!(catalog_line(&input, false), shown, "{input:?}");
    }
}

#[test]
fn migrate_hides_a_secret_key_split_by_a_tab_or_line_break() {
    for (key, shown) in [
        ("pass\tword", "password"),
        ("pass\nword", "password"),
        ("password\r", "password"),
        ("\tpassword", "password"),
    ] {
        assert_eq!(
            catalog_line(
                &format!("postgresql://u@h.invalid/d?sslmode=require&{key}={SECRET}"),
                false
            ),
            format!("postgresql://u@h.invalid/d?sslmode=require&{shown}=***"),
            "{key:?}"
        );
    }
    // sqlx does not read `sslpassword`; its warning about such a parameter
    // is not logged (#1784).
    assert_eq!(
        catalog_line(
            &format!("postgresql://u@h.invalid/d?sslmode=require&ssl\npass\rword={SECRET}"),
            false
        ),
        "postgresql://u@h.invalid/d?sslmode=require&sslpassword=***"
    );
}

/// The warning `migrate` prints for the query parameters of its connection
/// string: a known parameter name is shown, any other key is only counted.
const UNREAD: &str = "query parameters the driver does not read, so they have no effect: ";

/// The PostgreSQL driver logs a query parameter it does not read with its
/// value (#1784). It reads `password` and no other secret key, matches keys
/// case-sensitively, and splits the query at a raw `&`. That line is not
/// logged; ExtendDB's own warning names the parameter, or counts it when it
/// is no known parameter name, and shows no value. `migrate` parses the
/// string before it connects, so no server is needed.
#[test]
fn migrate_does_not_log_a_query_value_the_driver_does_not_read() {
    for (input, shown, unread) in [
        (
            format!("postgresql://u:PW@h.invalid/d?sslpassword={SECRET}"),
            "postgresql://u:***@h.invalid/d?sslpassword=***",
            "sslpassword.",
        ),
        (
            format!("postgresql://u:PW@h.invalid/d?Password={SECRET}"),
            "postgresql://u:***@h.invalid/d?Password=***",
            "Password.",
        ),
        (
            format!("postgresql://u@h.invalid/d?password=SE&{SECRET}"),
            "postgresql://u@h.invalid/d?password=***",
            "1 other parameter(s).",
        ),
        (
            "postgresql://u:PW@h.invalid/d?ssl_mode=require".to_owned(),
            "postgresql://u:***@h.invalid/d?ssl_mode=require",
            "ssl_mode.",
        ),
    ] {
        let dir = Dir::new("migrate-driver-warning");
        let config = dir.0.join("extenddb.toml");
        std::fs::write(
            &config,
            format!("[storage.postgres]\nconnection_string = {input:?}\n"),
        )
        .unwrap();
        let mut command = extenddb(&dir.0);
        command.arg("migrate").arg("--config").arg(&config);
        let all = printed(&mut command);
        assert_eq!(
            line_after(&all, "Catalog:"),
            format!("{shown} (postgres)"),
            "{input:?}"
        );
        assert!(
            !all.contains("unrecognized connect parameter"),
            "{input:?}:\n{all}"
        );
        let warnings: Vec<&str> = all.lines().filter(|l| l.contains(UNREAD)).collect();
        assert_eq!(warnings.len(), 1, "{input:?}: one warning:\n{all}");
        assert!(
            warnings[0].contains(&format!("{UNREAD}{unread}")),
            "{input:?}:\n{all}"
        );
    }
}

/// `manage` loads its configuration for an `https` endpoint and connects
/// to no database. Its stdout is the server's JSON answer, so the warning
/// goes to stderr; with no server listening, stdout is empty.
#[test]
fn manage_logs_the_warning_on_stderr_and_not_on_stdout() {
    let dir = Dir::new("manage-warning");
    let config = dir.0.join("extenddb.toml");
    let cs = "postgresql://u:PW@h.invalid/d?connect_timeout=5";
    std::fs::write(
        &config,
        format!("[storage.postgres]\nconnection_string = {cs:?}\n"),
    )
    .unwrap();
    let output = extenddb(&dir.0)
        .args([
            "manage",
            "--endpoint",
            "https://127.0.0.1:9",
            "--user",
            "admin",
        ])
        .args(["--password", "x", "--config"])
        .arg(&config)
        .arg("list-accounts")
        .output()
        .unwrap();
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert_eq!(stdout, "", "stderr:\n{stderr}");
    let warnings = stderr.lines().filter(|l| l.contains(UNREAD)).count();
    assert_eq!(warnings, 1, "{stderr}");
    assert!(
        stderr.contains(&format!("{UNREAD}connect_timeout.")),
        "{stderr}"
    );
}

/// Only the warning moves to stderr: `destroy` (refused without `--yes`)
/// still logs its other events, such as the backend line, on stdout.
#[test]
fn destroy_logs_its_other_events_on_stdout_and_the_warning_on_stderr() {
    let dir = Dir::new("destroy-warning");
    let config = dir.0.join("extenddb.toml");
    let cs = "postgresql://u:PW@h.invalid/d?connect_timeout=5";
    std::fs::write(
        &config,
        format!("[storage.postgres]\nconnection_string = {cs:?}\n"),
    )
    .unwrap();
    let output = extenddb(&dir.0)
        .args(["destroy", "--pg-user", "postgres", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(!output.status.success(), "destroy ran without --yes");
    let backend = "extenddb_storage::bootstrapper";
    assert_eq!(
        stdout.lines().filter(|l| l.contains(backend)).count(),
        1,
        "{stdout}"
    );
    assert!(!stderr.contains(backend), "{stderr}");
    assert!(!stdout.contains(UNREAD), "{stdout}");
    assert_eq!(
        stderr.lines().filter(|l| l.contains(UNREAD)).count(),
        1,
        "{stderr}"
    );
}

#[test]
fn migrate_does_not_show_a_string_of_neither_form_from_the_environment() {
    assert_eq!(catalog_line(SECRET, true), "***");
}

/// A deployment `extenddb init` built on the test server, with [`SECRET`] as
/// the application role's password, and an empty database the role owns.
/// Its databases and role are dropped when the test ends.
struct Deployment {
    dir: Dir,
    admin: String,
    app: String,
    host_port: String,
    catalog: String,
    data: String,
    empty: String,
    config: String,
}

impl Deployment {
    /// `None` when no server is configured.
    fn new() -> Option<Self> {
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
        let base = base.trim().trim_end_matches('/').to_owned();
        let (_, authority) = base.split_once("://").expect("a URL");
        let (userinfo, host_port) = authority.rsplit_once('@').expect("an admin user");
        let (admin_user, admin_password) = userinfo.split_once(':').unwrap_or((userinfo, ""));
        let (host, port) = host_port.rsplit_once(':').unwrap_or((host_port, "5432"));
        let stem = format!("r1691_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
        let mut d = Self {
            dir: Dir::new("serve-redaction"),
            admin: base.clone(),
            app: format!("{stem}_app"),
            host_port: host_port.to_owned(),
            catalog: format!("{stem}_catalog"),
            data: format!("{stem}_data"),
            empty: format!("{stem}_empty"),
            config: String::new(),
        };
        let config = d.dir.0.join("init.toml");
        let mut init = extenddb(&d.dir.0);
        init.args(["init", "--pg-host", host, "--pg-port", port])
            .args(["--pg-user", admin_user, "--catalog-db", &d.catalog])
            .args(["--data-db", &d.data, "--extenddb-user", &d.app])
            .arg("--config")
            .arg(&config)
            .env("EXTENDDB_PG_PASSWORD", admin_password)
            .env("EXTENDDB_APP_PASSWORD", SECRET)
            .env("EXTENDDB_ADMIN_USER", "admin")
            .env("EXTENDDB_ADMIN_PASSWORD", ADMIN_PASSWORD);
        let all = printed(&mut init);
        assert!(all.contains("extenddb init complete"), "init:\n{all}");
        d.config = std::fs::read_to_string(&config).expect("the config init wrote");
        d.sql(&format!(
            "CREATE DATABASE \"{}\" OWNER \"{}\"",
            d.empty, d.app
        ));
        Some(d)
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

    /// `connection_string` with `APP`, `HOST`, `CATALOG` and `EMPTY` filled
    /// in.
    fn fill(&self, connection_string: &str) -> String {
        connection_string
            .replace("APP", &self.app)
            .replace("HOST", &self.host_port)
            .replace("CATALOG", &self.catalog)
            .replace("EMPTY", &self.empty)
    }

    /// A config file holding init's config with `connection_string`.
    fn config_with(&self, connection_string: &str) -> PathBuf {
        let body: String = self
            .config
            .lines()
            .map(|line| {
                if line.starts_with("connection_string = ") {
                    format!("connection_string = {connection_string:?}\n")
                } else {
                    format!("{line}\n")
                }
            })
            .collect();
        let path = self
            .dir
            .0
            .join(format!("{}.toml", uuid::Uuid::new_v4().simple()));
        std::fs::write(&path, body).unwrap();
        path
    }

    /// Run `serve` with `connection_string` until it logs its startup line,
    /// or exits; return everything it printed.
    fn serve(&self, connection_string: &str) -> String {
        let port = std::env::var("EXTENDDB_TEST_SERVE_PORT").unwrap_or_else(|_| "0".to_owned());
        let mut child = extenddb(&self.dir.0)
            .args(["serve", "--foreground", "-p", &port, "--config"])
            .arg(self.config_with(connection_string))
            .spawn()
            .unwrap();
        let (tx, rx) = mpsc::channel::<String>();
        for stream in [
            Box::new(child.stdout.take().unwrap()) as Box<dyn std::io::Read + Send>,
            Box::new(child.stderr.take().unwrap()),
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
        while let Ok(line) = rx.recv_timeout(Duration::from_secs(60)) {
            let started = line.contains(" catalog_db=");
            lines.push(line);
            if started {
                break;
            }
        }
        let _ = child.kill();
        let _ = child.wait();
        while let Ok(line) = rx.recv_timeout(Duration::from_millis(500)) {
            lines.push(line);
        }
        let all = lines.join("\n");
        assert!(!all.contains(SECRET), "the password was printed:\n{all}");
        all
    }
}

impl Drop for Deployment {
    fn drop(&mut self) {
        for db in [&self.catalog, &self.data, &self.empty] {
            self.sql(&format!("DROP DATABASE IF EXISTS \"{db}\" WITH (FORCE)"));
        }
        self.sql(&format!("DROP ROLE IF EXISTS \"{}\"", self.app));
    }
}

#[test]
fn serve_shows_the_password_hidden_in_its_storage_and_startup_lines() {
    let Some(d) = Deployment::new() else {
        return;
    };
    for (input, shown) in [
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG"),
            "postgresql://APP:***@HOST/CATALOG",
        ),
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG?application_name=svc@node1"),
            "postgresql://APP:***@HOST/CATALOG?application_name=svc@node1",
        ),
        (
            format!("pg://APP:{SECRET}@HOST/CATALOG"),
            "pg://APP:***@HOST/CATALOG",
        ),
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG?sslmode=prefer&password={SECRET}"),
            "postgresql://APP:***@HOST/CATALOG?sslmode=prefer&password=***",
        ),
        (
            format!("postgresql://APP@HOST/CATALOG?pass\tword={SECRET}"),
            "postgresql://APP@HOST/CATALOG?password=***",
        ),
        (
            format!("postgresql://APP@HOST/CATALOG?sslmode=prefer&\tpass\nword\r={SECRET}"),
            "postgresql://APP@HOST/CATALOG?sslmode=prefer&password=***",
        ),
    ] {
        let (input, shown) = (d.fill(&input), d.fill(shown));
        let all = d.serve(&input);
        assert_eq!(
            line_after(&all, "storage:"),
            format!("postgres ({shown})"),
            "{input:?}"
        );
        assert!(
            all.contains(&format!(" catalog_db={shown}, data_db=")),
            "{input:?}: no startup line with catalog_db={shown}:\n{all}"
        );
    }
}

/// `serve` parses the string in its catalog check and again once its own
/// subscriber is set; neither logs the value of a query parameter the
/// driver does not read (#1784); its own warning names a known key and
/// counts any other. The last form gives the driver a wrong password, so
/// `serve` stops at its check.
#[test]
fn serve_does_not_log_a_query_value_the_driver_does_not_read() {
    let Some(d) = Deployment::new() else {
        return;
    };
    for (input, starts, unread) in [
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG?sslpassword={SECRET}"),
            true,
            "sslpassword.",
        ),
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG?Password={SECRET}"),
            true,
            "Password.",
        ),
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG?password={SECRET}&RET{SECRET}"),
            true,
            "1 other parameter(s).",
        ),
        (
            format!("postgresql://APP:{SECRET}@HOST/CATALOG?ssl_mode=require"),
            true,
            "ssl_mode.",
        ),
        (
            format!("postgresql://APP@HOST/CATALOG?password=SE&{SECRET}"),
            false,
            "1 other parameter(s).",
        ),
    ] {
        let input = d.fill(&input);
        let all = d.serve(&input);
        assert_eq!(
            all.contains(" catalog_db="),
            starts,
            "{input:?}: startup line:\n{all}"
        );
        // The check has parsed the string by the time it prints either line.
        let reached = if starts { "storage:" } else { "Error:" };
        assert!(!line_after(&all, reached).is_empty(), "{input:?}:\n{all}");
        assert!(
            !all.contains("unrecognized connect parameter"),
            "{input:?}:\n{all}"
        );
        // The catalog check logs the warning; a server that starts also
        // prints it in its banner and logs it once its subscriber is set.
        let warnings: Vec<&str> = all.lines().filter(|l| l.contains(UNREAD)).collect();
        assert_eq!(
            warnings.len(),
            if starts { 3 } else { 1 },
            "{input:?}:\n{all}"
        );
        assert!(
            warnings
                .iter()
                .all(|l| l.contains(&format!("{UNREAD}{unread}"))),
            "{input:?}:\n{all}"
        );
    }
}

/// The data database connection string the catalog holds is read back by
/// each later command; the warning names its unread keys there too, with
/// no value.
#[test]
fn a_later_command_warns_about_the_stored_data_connection_string() {
    let Some(d) = Deployment::new() else {
        return;
    };
    assert!(!d.config.contains("[auth.encryption]"), "{}", d.config);
    let kek = d.dir.0.join("kek.b64");
    // 32 bytes of 'A', in base64.
    std::fs::write(&kek, "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&kek, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let config = d.config_with(&d.fill(&format!("postgresql://APP:{SECRET}@HOST/CATALOG")));
    let mut switch = extenddb(&d.dir.0);
    switch.args(["encryption-key", "switch", "--yes", "--key-file"]);
    switch.arg(&kek).arg("--config").arg(&config);
    let all = printed(&mut switch);
    let mut body = std::fs::read_to_string(&config).unwrap();
    body.push_str(&format!(
        "\n[auth.encryption]\nkey_file = {:?}\n",
        kek.display().to_string()
    ));
    std::fs::write(&config, body).unwrap();
    let data = format!(
        "postgresql://{}:{SECRET}@{}/{}?ssl_mode=require&sslpassword={SECRET}",
        d.app, d.host_port, d.data
    );
    let mut set = extenddb(&d.dir.0);
    set.args(["encryption-key", "set-data-connection", "--yes", "--config"])
        .arg(&config)
        .stdin(Stdio::piped());
    let mut child = set.spawn().unwrap();
    std::io::Write::write_all(&mut child.stdin.take().unwrap(), data.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let set_all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!set_all.contains(SECRET), "{set_all}");
    assert!(
        set_all.contains("was written"),
        "switch:\n{all}\nset:\n{set_all}"
    );
    let stored = format!("The data database connection string the catalog holds has {UNREAD}");
    for command in ["migrate", "verify"] {
        let mut later = extenddb(&d.dir.0);
        later.arg(command).arg("--config").arg(&config);
        let all = printed(&mut later);
        let lines: Vec<&str> = all.lines().filter(|l| l.contains(&stored)).collect();
        assert_eq!(lines.len(), 1, "{command}:\n{all}");
        assert!(
            lines[0].contains(&format!("{stored}ssl_mode, sslpassword.")),
            "{all}"
        );
        assert!(!all.contains("unrecognized connect parameter"), "{all}");
    }
}

#[test]
fn serve_and_migrate_show_the_password_hidden_when_they_refuse_the_catalog() {
    let Some(d) = Deployment::new() else {
        return;
    };
    let input = d.fill(&format!(
        "postgresql://APP:{SECRET}@HOST/EMPTY?application_name=a@b"
    ));
    let shown = d.fill("postgresql://APP:***@HOST/EMPTY?application_name=a@b");
    let refusal =
        format!("the catalog at {shown} is not initialized; create it with 'extenddb init'");
    let all = d.serve(&input);
    assert_eq!(line_after(&all, "Error:"), refusal, "serve");
    let mut migrate = extenddb(&d.dir.0);
    migrate
        .arg("migrate")
        .arg("--config")
        .arg(d.config_with(&input));
    let all = printed(&mut migrate);
    assert_eq!(
        line_after(&all, "Catalog:"),
        format!("{shown} (postgres)"),
        "migrate"
    );
    assert_eq!(line_after(&all, "Error:"), refusal, "migrate");
}

/// With an unread parameter in the connection string, `manage` prints the
/// server's JSON answer on stdout and nothing else; the warning it logs
/// when it loads its configuration is on stderr.
#[test]
fn manage_stdout_is_json_with_an_unread_parameter() {
    let Some(d) = Deployment::new() else {
        return;
    };
    let config = d.config_with(&d.fill(&format!(
        "postgresql://APP:{SECRET}@HOST/CATALOG?connect_timeout=5"
    )));
    let port = std::env::var("EXTENDDB_TEST_SERVE_PORT").unwrap_or_else(|_| "0".to_owned());
    let mut server = extenddb(&d.dir.0)
        .args(["serve", "--foreground", "-p", &port, "--config"])
        .arg(&config)
        .spawn()
        .unwrap();
    let (tx, rx) = mpsc::channel::<String>();
    for stream in [
        Box::new(server.stdout.take().unwrap()) as Box<dyn std::io::Read + Send>,
        Box::new(server.stderr.take().unwrap()),
    ] {
        let tx = tx.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        });
    }
    drop(tx);
    let mut bound = None;
    while let Ok(line) = rx.recv_timeout(Duration::from_secs(60)) {
        if let Some((_, addr)) = line.split_once(" starting on ") {
            bound = Some(addr.trim().to_owned());
        }
        if line.contains(" catalog_db=") {
            break;
        }
    }
    let endpoint = format!("https://{}", bound.expect("a banner line"));
    let mut answer = None;
    for _ in 0..40 {
        let output = extenddb(&d.dir.0)
            .args([
                "manage",
                "--endpoint",
                &endpoint,
                "--user",
                "admin",
                "--config",
            ])
            .arg(&config)
            .arg("list-accounts")
            .env("EXTENDDB_PASSWORD", ADMIN_PASSWORD)
            .output()
            .unwrap();
        if output.status.success() {
            answer = Some(output);
            break;
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    let _ = server.kill();
    let _ = server.wait();
    let output = answer.expect("manage list-accounts succeeds");
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let accounts: serde_json::Value = serde_json::from_str(&stdout)
        .unwrap_or_else(|e| panic!("stdout is not JSON ({e}):\n{stdout}"));
    assert!(accounts.is_array(), "{stdout}");
    assert_eq!(
        stderr.lines().filter(|l| l.contains(UNREAD)).count(),
        1,
        "{stderr}"
    );
    assert!(
        !format!("{stdout}{stderr}").contains(SECRET),
        "{stdout}{stderr}"
    );
}
