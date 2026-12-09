// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb catalog-check` run as the binary, on the deployment that the
//! `PostgreSQL` storage tests of the check build (`init`'s layout: a catalog
//! database and a separate data database). What the command prints and its
//! exit code for an orphaned relation and a missing one, with and without
//! `--fix`, and its refusal of a catalog without the data database setting.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, as those tests do; without
//! it the test reports a skip and passes, and `EXTENDDB_TEST_PG_REQUIRED`
//! turns the skip into a failure.
//!
//! On the Cassandra binary: the command opens no PostgreSQL connection, and
//! after `init` it exits 0 and prints each check that did not run. The test
//! of `init` uses the node at `EXTENDDB_TEST_CASSANDRA_CONTACT_POINT` (default
//! 127.0.0.1:9042) as the `cassandra` superuser, as the Cassandra storage
//! tests do; without a node it reports a skip and passes, and
//! `EXTENDDB_TEST_CASSANDRA=required` turns the skip into a failure.
//!
//! On the Cassandra, MongoDB and SQLite binaries: the command refuses a
//! catalog that no `init` created. The MongoDB row uses the replica set at
//! `EXTENDDB_TEST_MONGODB_URI`, a URI without a password, on which no `init`
//! created the catalog database, and skips without it.

#![cfg(any(
    feature = "postgres",
    feature = "cassandra",
    feature = "mongodb",
    feature = "sqlite"
))]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

#[cfg(feature = "postgres")]
use sqlx::Connection;

#[cfg(feature = "postgres")]
#[path = "../../storage-postgres/tests/catalog_check/support.rs"]
#[allow(dead_code)]
mod support;

#[cfg(feature = "postgres")]
use support::{ACCOUNT, Deployment, TABLE, base_conn, hold, skip};

fn catalog_check(config: &Path, fix: bool) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_extenddb"));
    command.arg("catalog-check").arg("--config").arg(config);
    if fix {
        command.arg("--fix");
    }
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

/// The directory of the command's config, removed when the test ends, a
/// failed test included.
struct ConfigDir(PathBuf);

impl ConfigDir {
    fn new() -> Self {
        let dir = Self(
            Path::new(env!("CARGO_TARGET_TMPDIR"))
                .join(format!("catalog-check-{}", uuid::Uuid::new_v4().simple())),
        );
        std::fs::create_dir_all(&dir.0).expect("a directory for the config");
        dir
    }
}

impl Drop for ConfigDir {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.0) {
            eprintln!("remove {}: {e}", self.0.display());
        }
    }
}

fn assert_run(run: &str, output: &Output, stdout: &str, code: i32) {
    let printed = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(printed, stdout, "{run}: stdout (stderr: {stderr})");
    assert_eq!(output.status.code(), Some(code), "{run}: exit status");
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn catalog_check_prints_each_finding_and_exits_with_status_1() {
    let test = "catalog_check_prints_each_finding_and_exits_with_status_1";
    if base_conn().is_none() {
        return skip(test);
    }
    let d = Deployment::new().await;
    d.create_table_with_indexes(TABLE).await;
    let orphan = d.plant_orphan().await;
    let gsi = d.index_relation(TABLE, "gsi1").await;
    d.remove_relation(&gsi).await;

    let dir = ConfigDir::new();
    let config = dir.0.join("extenddb.toml");
    std::fs::write(
        &config,
        format!(
            "[server]\nrun_dir = {:?}\n\n[storage.postgres]\nconnection_string = {:?}\n",
            dir.0.join("run").display().to_string(),
            d.catalog_url()
        ),
    )
    .expect("write the config");

    let head = "=== extenddb catalog-check ===\nConnected to catalog.\n";
    let missing = format!(
        "--- Checking for missing data tables...\n  FOUND: 1 missing data table(s):\n    - \
         {gsi} (index gsi1 of table {ACCOUNT}/{TABLE})\n"
    );
    let catalog_checks = "--- Checking for orphaned index catalog entries...\n  OK: No orphaned \
                          index catalog entries.\n--- Checking for stuck transitions...\n  OK: No \
                          stuck transitions.\n";

    let fixed = catalog_check(&config, true)
        .output()
        .expect("run catalog-check --fix");
    assert_run(
        "--fix",
        &fixed,
        &format!(
            "{head}Compared data relations with the catalog.\n\n--- Checking for orphaned data \
             tables...\n  FOUND: 1 orphaned table(s):\n    - {orphan}\n  Cleaning up orphaned \
             tables...\n    Dropped: {orphan}\n{missing}{catalog_checks}\n=== 2 issue(s) found \
             ===\n"
        ),
        1,
    );
    assert!(
        !d.relation_exists(&orphan).await,
        "--fix dropped the orphan"
    );

    // The report while a session holds a lock on a catalog table that the
    // check reads, for longer than a statement takes to count as slow.
    let holder = hold(
        &d.catalog_url(),
        "LOCK TABLE vector_indexes IN ACCESS EXCLUSIVE MODE",
    )
    .await;
    let report = catalog_check(&config, false)
        .spawn()
        .expect("run catalog-check");
    Deployment::wait_for_lock_request(&d.catalog, "vector_indexes", "AccessShareLock").await;
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    holder.close().await.expect("release the lock");
    let report = report.wait_with_output().expect("catalog-check ended");
    assert_run(
        "report",
        &report,
        &format!(
            "{head}Compared data relations with the catalog.\n\n--- Checking for orphaned data \
             tables...\n  OK: No orphaned tables.\n{missing}{catalog_checks}\n=== 1 issue(s) \
             found ===\nRun with --fix to clean up orphaned data tables.\n"
        ),
        1,
    );

    sqlx::query("DELETE FROM settings WHERE key = 'data_database_connection_string'")
        .execute(&d.catalog)
        .await
        .expect("remove the setting");
    let refused = catalog_check(&config, false)
        .output()
        .expect("run catalog-check");
    assert_run("without the setting", &refused, head, 1);
    assert_eq!(
        String::from_utf8_lossy(&refused.stderr).lines().last(),
        Some("Error: No data database connection string in settings. Run `extenddb init`."),
        "without the setting: stderr"
    );
}

/// The Cassandra role's password, which no PostgreSQL endpoint may receive.
#[cfg(feature = "cassandra")]
const CASSANDRA_PASSWORD: &str = "catalog-check-role-password";

/// With `PGHOST` and `PGPORT` naming a listener, the command connects to it
/// zero times. The config names a contact point where no node listens, so
/// the test needs no node. The role name is a valid URL scheme, as the
/// default role name `extenddb` is.
#[cfg(feature = "cassandra")]
#[test]
fn catalog_check_on_cassandra_opens_no_postgresql_connection() {
    let postgres = std::net::TcpListener::bind("127.0.0.1:0").expect("a PostgreSQL endpoint");
    postgres
        .set_nonblocking(true)
        .expect("a nonblocking listener");
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port");
    let dir = ConfigDir::new();
    let config = dir.0.join("extenddb.toml");
    std::fs::write(
        &config,
        format!(
            "[server]\nrun_dir = {:?}\n\n[storage.cassandra]\ncontact_points = [\"{closed}\"]\n\
             username = \"catalogcheck\"\npassword = \"{CASSANDRA_PASSWORD}\"\n",
            dir.0.join("run").display().to_string(),
        ),
    )
    .expect("write the config");

    let output = catalog_check(&config, false)
        .env("PGHOST", "127.0.0.1")
        .env(
            "PGPORT",
            postgres.local_addr().expect("its port").port().to_string(),
        )
        .env_remove("PGHOSTADDR")
        .output()
        .expect("run catalog-check");
    let printed = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    match postgres.accept() {
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
        Ok((_, peer)) => panic!("catalog-check connected to PGHOST from {peer}: {printed}"),
        Err(e) => panic!("accept on the PostgreSQL endpoint: {e}"),
    }
    assert!(!printed.contains(CASSANDRA_PASSWORD), "{printed}");
}

/// The contact point of the test node, or `None` after a skip message when
/// no node answers there and `EXTENDDB_TEST_CASSANDRA` is not `required`.
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "sqlite"))]
fn cassandra_node() -> Option<String> {
    let contact_point = std::env::var("EXTENDDB_TEST_CASSANDRA_CONTACT_POINT")
        .unwrap_or_else(|_| "127.0.0.1:9042".to_owned());
    if std::env::var("EXTENDDB_TEST_CASSANDRA").as_deref() != Ok("required")
        && contact_point
            .parse::<std::net::SocketAddr>()
            .map_or(true, |node| {
                std::net::TcpStream::connect_timeout(&node, std::time::Duration::from_secs(2))
                    .is_err()
            })
    {
        eprintln!(
            "skipping: no Cassandra at {contact_point} (set EXTENDDB_TEST_CASSANDRA=required to \
             fail instead)"
        );
        return None;
    }
    Some(contact_point)
}

/// After `init` on a node, the command exits 0 and prints each check with
/// the reason it did not run.
#[cfg(feature = "cassandra")]
#[test]
fn catalog_check_on_cassandra_prints_the_checks_that_did_not_run() {
    let Some(contact_point) = cassandra_node() else {
        return;
    };
    let dir = ConfigDir::new();
    let config = dir.0.join("extenddb.toml");
    let prefix = format!("cc{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
    let init = Command::new(env!("CARGO_BIN_EXE_extenddb"))
        .args(["init", "--backend", "cassandra", "--config"])
        .arg(&config)
        .args(["--cassandra-contact-points", &contact_point])
        .args([
            "--cassandra-user",
            "cassandra",
            "--keyspace-prefix",
            &prefix,
        ])
        .args(["--extenddb-user", &prefix, "--bind-addr", "127.0.0.1"])
        .env("EXTENDDB_CASSANDRA_PASSWORD", "cassandra")
        .env("EXTENDDB_APP_PASSWORD", CASSANDRA_PASSWORD)
        .env("HOME", &dir.0)
        .stdin(Stdio::null())
        .output()
        .expect("run init");
    assert!(
        init.status.success(),
        "init: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    let checked = catalog_check(&config, false)
        .env("HOME", &dir.0)
        .output()
        .expect("run catalog-check");
    let store = "checking data relations against the catalog is not implemented for this \
                 storage backend";
    let postgres = "this check runs on PostgreSQL only";
    assert_run(
        "after init",
        &checked,
        &format!(
            "=== extenddb catalog-check ===\nConnected to catalog.\n\n--- Checking for orphaned \
             data tables...\n  NOT RUN: {store}\n--- Checking for missing data tables...\n  NOT \
             RUN: {store}\n--- Checking for orphaned index catalog entries...\n  NOT RUN: \
             {postgres}\n--- Checking for stuck transitions...\n  NOT RUN: {postgres}\n\n=== 0 \
             issue(s) found; 4 check(s) did not run ===\n"
        ),
        0,
    );
}

/// The `[storage]` section of a catalog that no `init` created, and the
/// location the refusal names; `None` skips the row.
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "sqlite"))]
type Uninitialized = fn(&Path) -> Option<(String, String)>;

/// A catalog that no `init` created: the command refuses it with the
/// message `verify` prints and exits 1, and creates no SQLite file. One row
/// for each backend other than PostgreSQL; the row of this binary's backend
/// runs.
#[cfg(any(feature = "cassandra", feature = "mongodb", feature = "sqlite"))]
#[test]
fn catalog_check_refuses_a_catalog_that_no_init_created() {
    let rows: [(bool, &str, Uninitialized); 3] = [
        (
            cfg!(all(feature = "sqlite", not(feature = "sqlite-memory"))),
            "sqlite",
            |dir| {
                let file = dir.join("missing.sqlite").display().to_string();
                Some((format!("[storage.sqlite]\npath = {file:?}\n"), file))
            },
        ),
        (cfg!(feature = "cassandra"), "cassandra", |_| {
            let node = cassandra_node()?;
            let prefix = format!("cc{}", &uuid::Uuid::new_v4().simple().to_string()[..10]);
            Some((
                format!(
                    "[storage.cassandra]\ncontact_points = [\"{node}\"]\nusername = \
                     \"cassandra\"\npassword = \"cassandra\"\nkeyspace_prefix = \"{prefix}\"\n"
                ),
                format!("cassandra:***@{node}/{prefix}"),
            ))
        }),
        (cfg!(feature = "mongodb"), "mongodb", |_| {
            let Ok(uri) = std::env::var("EXTENDDB_TEST_MONGODB_URI") else {
                eprintln!("skipping: EXTENDDB_TEST_MONGODB_URI is not set");
                return None;
            };
            Some((
                format!("[storage.mongodb]\nconnection_string = {uri:?}\n"),
                uri,
            ))
        }),
    ];
    for (_, backend, catalog) in rows.into_iter().filter(|row| row.0) {
        let dir = ConfigDir::new();
        let Some((section, location)) = catalog(&dir.0) else {
            continue;
        };
        let config = dir.0.join("extenddb.toml");
        std::fs::write(
            &config,
            format!(
                "[server]\nrun_dir = {:?}\n\n{section}",
                dir.0.join("run").display().to_string()
            ),
        )
        .expect("write the config");
        let output = catalog_check(&config, false)
            .output()
            .expect("run catalog-check");
        assert_run(backend, &output, "=== extenddb catalog-check ===\n", 1);
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).lines().last(),
            Some(
                format!(
                    "Error: the catalog at {location} is not initialized; create it with \
                     'extenddb init'"
                )
                .as_str()
            ),
            "{backend}: stderr"
        );
        assert!(
            !dir.0.join("missing.sqlite").exists(),
            "{backend}: catalog-check created the database file"
        );
    }
}
