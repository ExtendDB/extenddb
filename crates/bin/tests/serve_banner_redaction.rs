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
//! `EXTENDDB_TEST_SERVE_PORT` sets the port `serve` binds (default 0).

#![cfg(feature = "postgres")]

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use sqlx::Connection;

const SECRET: &str = "SENTINEL7771441";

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
    // sqlx does not read `sslpassword`, and its warning about a parameter it
    // does not read prints the value (#1784), so this value is no sentinel.
    assert_eq!(
        catalog_line(
            "postgresql://u@h.invalid/d?sslmode=require&ssl\npass\rword=KEYPW",
            false
        ),
        "postgresql://u@h.invalid/d?sslmode=require&sslpassword=***"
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
            .env("EXTENDDB_APP_PASSWORD", SECRET);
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
