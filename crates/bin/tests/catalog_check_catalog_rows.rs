// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb catalog-check` run as the binary on a `PostgreSQL` catalog
//! that holds an index row without its table row and a table stuck in
//! `CREATING`, and on one whose catalog role cannot run the query of one of
//! those checks: the lines the command prints for the two catalog
//! consistency checks, the error, and its exit code, on the deployment that
//! the `PostgreSQL` storage tests of the check build.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, as those tests do; without
//! it the test reports a skip and passes, and `EXTENDDB_TEST_PG_REQUIRED`
//! turns the skip into a failure.

#![cfg(feature = "postgres")]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

#[path = "../../storage-postgres/tests/catalog_check/support.rs"]
#[allow(dead_code)]
mod support;

use support::{Deployment, TABLE, base_conn, skip, without_server_line};

/// The directory of the command's config, removed when the test ends, a
/// failed test included.
struct ConfigDir(PathBuf);

impl ConfigDir {
    fn new() -> Self {
        let dir = Self(
            Path::new(env!("CARGO_TARGET_TMPDIR"))
                .join(format!("catalog-rows-{}", uuid::Uuid::new_v4().simple())),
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

/// Runs the command on the catalog at `url`.
fn catalog_check(url: &str) -> Output {
    let dir = ConfigDir::new();
    let config = dir.0.join("extenddb.toml");
    std::fs::write(
        &config,
        format!(
            "[server]\nrun_dir = {:?}\n\n[storage.postgres]\nconnection_string = {:?}\n",
            dir.0.join("run").display().to_string(),
            url
        ),
    )
    .expect("write the config");
    Command::new(env!("CARGO_BIN_EXE_extenddb"))
        .arg("catalog-check")
        .arg("--config")
        .arg(&config)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("run catalog-check")
}

/// Runs the command on the deployment's catalog and asserts what it prints
/// and its exit code.
fn assert_catalog_check(d: &Deployment, run: &str, stdout: &str, code: i32) {
    let output = catalog_check(&d.catalog_url());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        stdout,
        "{run}: stdout (stderr: {stderr})"
    );
    assert_eq!(output.status.code(), Some(code), "{run}: exit status");
}

const HEAD: &str = "=== extenddb catalog-check ===\nConnected to catalog.\nCompared data \
                    relations with the catalog.\n\n--- Checking for orphaned data tables...\n  \
                    OK: No orphaned tables.\n--- Checking for missing data tables...\n  OK: All \
                    catalog tables have backing data tables.\n";

/// A healthy catalog passes every check and exits 0. After an index row
/// loses its table row and a table stays in `CREATING` for 11 minutes, the
/// command prints both findings and exits 1.
#[tokio::test]
async fn catalog_check_prints_orphaned_index_rows_and_stuck_tables() {
    let test = "catalog_check_prints_orphaned_index_rows_and_stuck_tables";
    if base_conn().is_none() {
        return skip(test);
    }
    let d = Deployment::new().await;
    d.create_table_with_indexes(TABLE).await;
    assert_catalog_check(
        &d,
        "healthy",
        &format!(
            "{HEAD}--- Checking for orphaned index catalog entries...\n  OK: No orphaned index \
             catalog entries.\n--- Checking for stuck transitions...\n  OK: No stuck \
             transitions.\n\n=== HEALTHY: All catalog checks passed ===\n"
        ),
        0,
    );

    for statement in [
        "ALTER TABLE indexes DROP CONSTRAINT indexes_table_id_fkey",
        "INSERT INTO indexes (table_id, index_name, index_type, key_schema, projection) VALUES \
         ('no-such-table', 'orphan_gsi', 'GSI', '[]', '{}')",
        "UPDATE tables SET table_status = 'CREATING', status_transition_at = NOW() - INTERVAL \
         '11 minutes'",
    ] {
        sqlx::query(statement)
            .execute(&d.catalog)
            .await
            .expect(statement);
    }
    assert_catalog_check(
        &d,
        "with findings",
        &format!(
            "{HEAD}--- Checking for orphaned index catalog entries...\n  FOUND: 1 orphaned index \
             catalog entries:\n    - orphan_gsi\n--- Checking for stuck transitions...\n  FOUND: \
             1 stuck table(s):\n    - {TABLE} (CREATING)\n\n=== 2 issue(s) found ===\nRun with \
             --fix to clean up orphaned data tables.\n"
        ),
        1,
    );
}

/// A login role on the test server, dropped when the test ends, a failed
/// test included. Declared before the deployment, so it is dropped after the
/// deployment's databases, which hold its privileges.
struct Role {
    base: String,
    name: String,
}

const ROLE_PASSWORD: &str = "catalog-rows-role";

impl Role {
    fn new(base: String) -> Self {
        let name = format!("cc_{}", uuid::Uuid::new_v4().simple());
        Self { base, name }
    }

    /// The URL of `d`'s catalog as this role.
    fn catalog_url(&self, d: &Deployment) -> String {
        let (_, address) = self.base.split_once('@').expect("user:pass@host:port");
        let catalog = d.catalog_url();
        let (_, database) = catalog.rsplit_once('/').expect("a database name");
        format!(
            "postgres://{}:{ROLE_PASSWORD}@{address}/{database}",
            self.name
        )
    }

    /// Creates the role with every privilege on the catalog's tables, then
    /// takes from it the columns of `tables` that `without` names.
    async fn create(&self, d: &Deployment, without: &[&str]) {
        let name = &self.name;
        let mut statements = vec![
            format!("CREATE ROLE {name} LOGIN PASSWORD '{ROLE_PASSWORD}'"),
            format!("GRANT USAGE ON SCHEMA public TO {name}"),
            format!("GRANT ALL ON ALL TABLES IN SCHEMA public TO {name}"),
            format!("GRANT ALL ON ALL SEQUENCES IN SCHEMA public TO {name}"),
        ];
        if !without.is_empty() {
            let columns: Vec<(String,)> = sqlx::query_as(
                "SELECT column_name::text FROM information_schema.columns \
                 WHERE table_schema = 'public' AND table_name = 'tables' \
                 AND NOT (column_name = ANY($1)) ORDER BY ordinal_position",
            )
            .bind(without)
            .fetch_all(&d.catalog)
            .await
            .expect("the columns of tables");
            let columns: Vec<String> = columns
                .into_iter()
                .map(|(column,)| format!("\"{column}\""))
                .collect();
            statements.push(format!("REVOKE ALL ON tables FROM {name}"));
            statements.push(format!(
                "GRANT SELECT ({}) ON tables TO {name}",
                columns.join(", ")
            ));
        }
        for statement in statements {
            sqlx::query(sqlx::AssertSqlSafe(statement.clone()))
                .execute(&d.catalog)
                .await
                .expect(&statement);
        }
    }
}

impl Drop for Role {
    fn drop(&mut self) {
        // Runs on a panic too, so it cannot await on the test's runtime.
        let base = self.base.clone();
        let name = self.name.clone();
        let dropped = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            rt.block_on(async {
                use sqlx::Connection;
                let Ok(mut admin) = sqlx::PgConnection::connect(&format!("{base}/postgres")).await
                else {
                    return;
                };
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE IF EXISTS {name}")))
                    .execute(&mut admin)
                    .await;
                let _ = admin.close().await;
            });
        })
        .join();
        if dropped.is_err() {
            eprintln!("cleanup of the test role failed");
        }
    }
}

/// Asserts the command's stdout, its one line of stderr (without the server
/// source line that sqlx adds to a database error) and exit status 1.
fn assert_refused(run: &str, output: &Output, stdout: &str, stderr: &str) {
    let printed = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        stdout,
        "{run}: stdout (stderr: {printed})"
    );
    assert_eq!(
        without_server_line(printed.trim_end_matches('\n')),
        stderr,
        "{run}: stderr"
    );
    assert_eq!(output.status.code(), Some(1), "{run}: exit status");
}

/// A query error in a catalog consistency check stops the command with the
/// check's name and the database error, after the checks before it ran.
/// For check 4, the catalog role cannot read `tables.status_transition_at`,
/// which only that check reads. For check 3, a row security policy on
/// `indexes` raises on that check's query only.
#[tokio::test]
async fn a_query_error_in_a_catalog_consistency_check_stops_the_command() {
    let test = "a_query_error_in_a_catalog_consistency_check_stops_the_command";
    let Some(base) = base_conn() else {
        return skip(test);
    };
    let role = Role::new(base);
    let d = Deployment::new().await;
    d.create_table_with_indexes(TABLE).await;

    role.create(&d, &["status_transition_at"]).await;
    assert_refused(
        "check 4",
        &catalog_check(&role.catalog_url(&d)),
        &format!(
            "{HEAD}--- Checking for orphaned index catalog entries...\n  OK: No orphaned index \
             catalog entries.\n--- Checking for stuck transitions...\n"
        ),
        "Error: Cannot check for stuck transitions: Query failed: error returned from database: \
         permission denied for table tables",
    );

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "GRANT SELECT ON tables TO {}",
        role.name
    )))
    .execute(&d.catalog)
    .await
    .expect("give back the column");
    for statement in [
        "CREATE FUNCTION refuse_check_3() RETURNS boolean LANGUAGE plpgsql AS $$ BEGIN IF \
         current_query() LIKE '%LEFT JOIN tables t ON i.table_id = t.table_id%' THEN RAISE \
         EXCEPTION 'check 3 refused'; END IF; RETURN true; END $$",
        "CREATE POLICY refuse_check_3 ON indexes USING (refuse_check_3())",
        "ALTER TABLE indexes ENABLE ROW LEVEL SECURITY",
    ] {
        sqlx::query(statement)
            .execute(&d.catalog)
            .await
            .expect(statement);
    }
    assert_refused(
        "check 3",
        &catalog_check(&role.catalog_url(&d)),
        &format!("{HEAD}--- Checking for orphaned index catalog entries...\n"),
        "Error: Cannot check for orphaned index catalog entries: Query failed: error returned \
         from database: check 3 refused",
    );
}
