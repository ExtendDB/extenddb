// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog migrations against a live node: migration 1's definitions,
//! the status of keyspaces that are not catalogs, the ledger, the migration
//! lock's lease, the serving registration, CreateAccount's account
//! migrations, the startup policy `serve` runs before it opens the catalog,
//! and CreateTable's schema changes on more than one node. Each test uses
//! keyspaces of its own prefix and drops them.
//! Skipped without a node unless `EXTENDDB_TEST_CASSANDRA=required`.
//!
//! With `EXTENDDB_BLESS_EXPECTED=1`,
//! `migration_1_creates_the_expected_definitions` writes
//! `migrations/{catalog,account}/0001_baseline.expected.json` instead of
//! comparing.

#[path = "common/mod.rs"]
mod helpers;
#[path = "migrations/index_table.rs"]
mod index_table;
#[path = "migrations/lock.rs"]
mod lock;
mod migrations_support;
#[path = "migrations/startup.rs"]
mod startup;

#[path = "migrations/create_table.rs"]
mod create_table;

use std::sync::Arc;

use extenddb_storage::management_store::{ManagementStore, SettingsStore};
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, MigrationError, MigrationId, RunKind, StoreKind, Target,
    run_locked,
};
use extenddb_storage_cassandra::CassandraCatalogStore;
use extenddb_storage_cassandra::cassandra_util::CassandraSession;
use extenddb_storage_cassandra::migrations::{
    CassandraCatalogMigrations, catalog_status, foreign_contents, migrate_catalog_keyspace,
    postcheck, run_baseline_unrecorded,
};
use migrations_support::{TIMEOUT, cql, keyspace, new_prefix, pinned_session, session};

/// Taken for reading by each test that runs an account migration, and for
/// writing by the test that runs `init`'s default account under the
/// migration lock. A process runs its account migrations one at a time
/// (#453) and the tests of this binary run at once, so a run under the
/// lock's lease would otherwise wait for other tests' account runs, and the
/// wait records no progress on the lease: on two nodes it outlasted the
/// lease's 30 s stall. `init`'s own process runs no other account migration.
static ACCOUNT_RUNS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// A catalog keyspace at the latest migration and one account keyspace.
async fn deployment(session: &Arc<CassandraSession>, prefix: &str) -> String {
    keyspace(session, &format!("{prefix}_catalog")).await;
    helpers::migrate_catalog(session.clone(), prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    let account = format!("{prefix}_account_111111111111");
    keyspace(session, &account).await;
    cql(
        session,
        &format!(
            "INSERT INTO {prefix}_catalog.accounts (account_id, account_name, created_at) VALUES \
             ('111111111111', 'one', toTimestamp(now()))"
        ),
    )
    .await;
    let runs = ACCOUNT_RUNS.read().await;
    helpers::migrate_account(session.clone(), prefix, &account)
        .await
        .expect("migrate the account");
    drop(runs);
    account
}

fn target_of(prefix: &str) -> Target {
    let config = helpers::test_config();
    Target::at(format!(
        "{}:{}@{}/{prefix}",
        config.username.unwrap_or_default(),
        config.password.unwrap_or_default(),
        config.contact_points.join(",")
    ))
}

/// Two sessions for two migrators, each with query plans that hold one
/// node: the test node, and the node `EXTENDDB_TEST_CASSANDRA_SECOND_CONTACT_POINT`
/// names, the second node of a two-node cluster, so the two migrators reach
/// the catalog through different coordinators. Both hold the test node when
/// it is not set.
async fn migrator_sessions() -> (Arc<CassandraSession>, Arc<CassandraSession>) {
    let first = helpers::test_contact_point();
    let second = std::env::var("EXTENDDB_TEST_CASSANDRA_SECOND_CONTACT_POINT")
        .unwrap_or_else(|_| first.clone());
    (pinned_session(&first).await, pinned_session(&second).await)
}

#[tokio::test]
async fn two_migrators_started_together_apply_a_legacy_catalog_once() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (first_node, second_node) = migrator_sessions().await;
    let (prefix, _drops) = new_prefix("race");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    run_baseline_unrecorded(&session, &catalog, StoreKind::Catalog)
        .await
        .expect("the legacy tables");
    cql(
        &session,
        &format!("INSERT INTO {catalog}.settings (key, value) VALUES ('catalog_version', '0.0.4')"),
    )
    .await;
    // The second migrator waits for the first's whole run, every schema
    // statement of migrations 1 to 6, 9 and 10 with an agreement wait after
    // each: about 16 s on an idle node, and past 60 s beside the rest of this
    // binary's tests on one node.
    let wait = 4 * TIMEOUT;
    let (first, other) = tokio::join!(
        migrate_catalog_keyspace(first_node.clone(), &prefix, "test", wait),
        migrate_catalog_keyspace(second_node.clone(), &prefix, "test", wait),
    );
    let applied = [
        first.expect("the first migrator").applied.len(),
        other.expect("the second migrator").applied.len(),
    ];
    assert!(
        applied.iter().filter(|n| **n == 0).count() == 1 && applied.iter().any(|n| *n > 0),
        "one migrator applies and the other finds nothing to do: {applied:?}"
    );
    assert_eq!(
        catalog_status(second_node.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
}

#[tokio::test]
async fn migration_1_creates_the_expected_definitions() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("expected");
    let bless = std::env::var("EXTENDDB_BLESS_EXPECTED").as_deref() == Ok("1");
    let account = format!("{prefix}_account_111111111111");
    if bless {
        // Migration 1's bodies on empty keyspaces, without the runner, whose
        // post-check reads the file being written.
        for (keyspace_name, kind) in [
            (format!("{prefix}_catalog"), StoreKind::Catalog),
            (account.clone(), StoreKind::Account),
        ] {
            keyspace(&session, &keyspace_name).await;
            run_baseline_unrecorded(&session, &keyspace_name, kind)
                .await
                .expect("migration 1's body");
        }
    } else {
        deployment(&session, &prefix).await;
        assert_eq!(
            catalog_status(session.clone(), &prefix)
                .await
                .expect("status"),
            CatalogStatus::Current {
                version: MigrationId::LATEST.number()
            }
        );
    }
    for (dir, keyspace) in [
        ("catalog", format!("{prefix}_catalog")),
        ("account", account.clone()),
    ] {
        let actual = postcheck::describe(&session, &keyspace)
            .await
            .expect("describe");
        let path = format!(
            "{}/migrations/{dir}/0001_baseline.expected.json",
            env!("CARGO_MANIFEST_DIR")
        );
        if bless {
            let text = serde_json::to_string_pretty(&actual).expect("json") + "\n";
            std::fs::write(&path, text).expect("write the expected file");
            continue;
        }
        let expected = migrations_support::expected_definitions(dir);
        assert_eq!(
            postcheck::compare(&expected, &actual),
            Vec::<String>::new(),
            "{dir}"
        );
        assert_eq!(
            expected, actual,
            "{dir}: a fresh install names other objects"
        );
    }
}

#[tokio::test]
async fn a_keyspace_that_is_not_a_catalog_is_uninitialized_and_migrate_refuses_it() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("uninit");
    let catalog = format!("{prefix}_catalog");
    let status = || catalog_status(session.clone(), &prefix);
    // No keyspace at all.
    assert_eq!(
        status().await.expect("status"),
        CatalogStatus::Uninitialized
    );
    // An empty keyspace.
    keyspace(&session, &catalog).await;
    assert_eq!(
        status().await.expect("status"),
        CatalogStatus::Uninitialized
    );
    // A keyspace whose settings table holds only the lock row.
    cql(
        &session,
        &format!("CREATE TABLE {catalog}.settings (key text PRIMARY KEY, value text)"),
    )
    .await;
    cql(
        &session,
        &format!("INSERT INTO {catalog}.settings (key, value) VALUES ('migration_lock', 'x')"),
    )
    .await;
    assert_eq!(
        status().await.expect("status"),
        CatalogStatus::Uninitialized
    );
    // migrate --yes refuses it under the lock, naming init (exit 1).
    cql(
        &session,
        &format!("DELETE FROM {catalog}.settings WHERE key = 'migration_lock'"),
    )
    .await;
    let migrations = CassandraCatalogMigrations;
    let target = target_of(&prefix);
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let refused = run_locked(&migrations, &target, &lock, "test", RunKind::Migrate).await;
    migrations.release(lock).await;
    assert_eq!(
        refused,
        Err(MigrationError::Status(CatalogStatus::Uninitialized))
    );
    assert_eq!(
        MigrationError::Status(CatalogStatus::Uninitialized).exit_code(),
        1
    );
    // Another program's keyspace of the same name.
    let (other, _other_drops) = new_prefix("foreign");
    let other_catalog = format!("{other}_catalog");
    keyspace(&session, &other_catalog).await;
    cql(
        &session,
        &format!("CREATE TABLE {other_catalog}.settings (name text PRIMARY KEY, val int)"),
    )
    .await;
    cql(
        &session,
        &format!("CREATE TABLE {other_catalog}.accounts (id int PRIMARY KEY)"),
    )
    .await;
    assert_eq!(
        catalog_status(session.clone(), &other)
            .await
            .expect("status"),
        CatalogStatus::Uninitialized
    );
    // migrate --yes, the preview and verify refuse it and name what it
    // holds, as init does; nothing is written to it. The advice for an
    // uninitialized catalog, running init, would fail on this keyspace.
    for refused in [
        migrations.lock(&target_of(&other), TIMEOUT).await.map(drop),
        migrations.status(&target_of(&other)).await.map(drop),
    ] {
        match refused {
            Err(MigrationError::Refused(message)) => assert!(
                message.contains("is not an ExtendDB catalog")
                    && message
                        .contains("the table settings without the catalog's key and value columns")
                    && message.contains(
                        "the table accounts, whose column(s) id migration 1 does not create"
                    ),
                "{message}"
            ),
            other => panic!("{:?}", other.err()),
        }
    }
    assert_eq!(
        MigrationError::Refused(String::new()).exit_code(),
        1,
        "the script asserts exit 1"
    );
    // Another program's keyspace whose settings table has the catalog's two
    // columns and rows of its own: refused before the lock row is written.
    let (shaped, _shaped_drops) = new_prefix("shaped");
    let shaped_catalog = format!("{shaped}_catalog");
    keyspace(&session, &shaped_catalog).await;
    cql(
        &session,
        &format!("CREATE TABLE {shaped_catalog}.settings (key text PRIMARY KEY, value text)"),
    )
    .await;
    cql(
        &session,
        &format!("INSERT INTO {shaped_catalog}.settings (key, value) VALUES ('theme', 'dark')"),
    )
    .await;
    assert_eq!(
        catalog_status(session.clone(), &shaped)
            .await
            .expect("status"),
        CatalogStatus::Uninitialized
    );
    match migrations.lock(&target_of(&shaped), TIMEOUT).await {
        Err(MigrationError::Refused(message)) => assert!(
            message.contains("is not an ExtendDB catalog")
                && message.contains("the settings row 'theme'"),
            "{message}"
        ),
        other => panic!("{:?}", other.err()),
    }
    let keys: Vec<String> = session
        .query(format!("SELECT key FROM {shaped_catalog}.settings"))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .iter()
        .map(|row| {
            use cdrs_tokio::types::IntoRustByName;
            row.get_r_by_name("key").expect("key")
        })
        .collect();
    assert_eq!(keys, ["theme"], "no lock row was written");
}

/// A table is not a catalog's for its name alone: another program's
/// `metrics` and `tags`, with columns migration 1 does not create and a
/// row each, are refused, and so is a `schema_history` with the catalog's
/// columns and a row migration 1 does not insert. A keyspace an `init`
/// left before migration 1 recorded anything, with migration 1's own
/// `schema_history` rows, is still a catalog to finish.
#[tokio::test]
async fn tables_with_catalog_names_and_other_columns_or_rows_are_refused() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let migrations = CassandraCatalogMigrations;
    let (named, _named_drops) = new_prefix("named");
    let catalog = format!("{named}_catalog");
    keyspace(&session, &catalog).await;
    for statement in [
        format!("CREATE TABLE {catalog}.metrics (id int PRIMARY KEY, reading double)"),
        format!("CREATE TABLE {catalog}.tags (name text PRIMARY KEY, color text)"),
        format!("INSERT INTO {catalog}.metrics (id, reading) VALUES (1, 2.5)"),
        format!("INSERT INTO {catalog}.tags (name, color) VALUES ('urgent', 'red')"),
    ] {
        cql(&session, &statement).await;
    }
    match migrations.lock(&target_of(&named), TIMEOUT).await {
        Err(MigrationError::Refused(message)) => assert!(
            message.contains("is not an ExtendDB catalog")
                && message.contains("the table metrics, whose column(s) id, reading")
                && message.contains("the table tags, whose column(s) color, name"),
            "{message}"
        ),
        other => panic!("{:?}", other.err()),
    }
    assert_eq!(
        helpers_tables(&session, &catalog).await,
        ["metrics", "tags"],
        "nothing was created"
    );

    // Empty tables whose columns are a part of a catalog table's, with the
    // same names and types: migration 1 creates each of these tables with
    // the columns they lack, so another program made them.
    let (subset, _subset_drops) = new_prefix("subset");
    let catalog = format!("{subset}_catalog");
    keyspace(&session, &catalog).await;
    for statement in [
        format!("CREATE TABLE {catalog}.accounts (account_id text PRIMARY KEY)"),
        format!(
            "CREATE TABLE {catalog}.tables (account_id text, table_name text, PRIMARY KEY \
             ((account_id), table_name))"
        ),
    ] {
        cql(&session, &statement).await;
    }
    match migrations.lock(&target_of(&subset), TIMEOUT).await {
        Err(MigrationError::Refused(message)) => assert!(
            message.contains("is not an ExtendDB catalog")
                && message.contains("the table accounts, which lacks the column(s) account_name")
                && message.contains("the table tables, which lacks the column(s)")
                && !message.contains("ttl_backfill_cursor"),
            "{message}"
        ),
        other => panic!("{:?}", other.err()),
    }
    assert_eq!(
        helpers_tables(&session, &catalog).await,
        ["accounts", "tables"],
        "nothing was created"
    );

    let (history, _history_drops) = new_prefix("history");
    let catalog = format!("{history}_catalog");
    keyspace(&session, &catalog).await;
    cql(
        &session,
        &format!(
            "CREATE TABLE {catalog}.schema_history (version int PRIMARY KEY, description text, \
             applied_at timestamp)"
        ),
    )
    .await;
    cql(
        &session,
        &format!(
            "INSERT INTO {catalog}.schema_history (version, description) VALUES (1, \
             'initial_schema')"
        ),
    )
    .await;
    assert_eq!(
        foreign_contents(&session, &catalog).await.expect("read"),
        Vec::<String>::new(),
        "migration 1's own row"
    );
    cql(
        &session,
        &format!(
            "INSERT INTO {catalog}.schema_history (version, description) VALUES (9, 'theirs')"
        ),
    )
    .await;
    match migrations.lock(&target_of(&history), TIMEOUT).await {
        Err(MigrationError::Refused(message)) => assert!(
            message.contains("the schema_history row of version 9")
                && !message.contains("version 1"),
            "{message}"
        ),
        other => panic!("{:?}", other.err()),
    }
}

/// `init` refuses another program's keyspace in its first step, before it
/// creates the application role, so a refused `init` leaves no role behind:
/// the keyspace of `metrics` and `tags` with a row each, as in
/// `tables_with_catalog_names_and_other_columns_or_rows_are_refused`.
#[tokio::test]
async fn init_refuses_a_foreign_keyspace_before_it_creates_its_role() {
    use extenddb_storage::bootstrapper::Bootstrapper;
    use extenddb_storage::management_store::OpError;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("norole");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    for statement in [
        format!("CREATE TABLE {catalog}.metrics (id int PRIMARY KEY, reading double)"),
        format!("CREATE TABLE {catalog}.tags (name text PRIMARY KEY, color text)"),
        format!("INSERT INTO {catalog}.metrics (id, reading) VALUES (1, 2.5)"),
        format!("INSERT INTO {catalog}.tags (name, color) VALUES ('urgent', 'red')"),
    ] {
        cql(&session, &statement).await;
    }
    let role = format!("{prefix}_app");
    let bootstrapper = bootstrapper_as(&prefix, &role, "a-new-password").await;
    let refused = bootstrapper.ensure_app_user().await;
    let roles = role_rows(&session, &role).await;
    if roles > 0 {
        cql(&session, &format!("DROP ROLE IF EXISTS {role}")).await;
    }
    match refused {
        Err(OpError::AlreadyExists(message)) => assert!(
            message.contains("is not an ExtendDB catalog") && message.contains("the table metrics"),
            "{message}"
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(roles, 0, "the refused init created the role {role}");
    assert_eq!(
        helpers_tables(&session, &catalog).await,
        ["metrics", "tags"],
        "nothing was created"
    );
}

/// A keyspace prefix of 28 characters is too long for an account keyspace:
/// Cassandra 4.1 refuses a keyspace name of more than 48 characters.
/// `ensure_app_user`, `init`'s first step, refuses it and names the config
/// file, before the role or the catalog exists. `destroy`, which reads the
/// prefix from the config file, still drops the catalog that an older
/// `init` left with such a prefix.
#[tokio::test]
async fn a_prefix_too_long_for_an_account_is_refused_by_init_and_dropped_by_destroy() {
    use extenddb_storage::bootstrapper::Bootstrapper;
    use extenddb_storage::management_store::OpError;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (short, _drops) = new_prefix("long");
    let prefix = format!("{short:x<28}");
    assert_eq!(prefix.len(), 28);
    let catalog = format!("{prefix}_catalog");
    let _cleanup = helpers::DropKeyspacesOnDrop(vec![catalog.clone()]);
    let role = format!("{short}_app");

    let refused = bootstrapper_as(&prefix, &role, "a-new-password")
        .await
        .ensure_app_user()
        .await;
    let roles = role_rows(&session, &role).await;
    if roles > 0 {
        cql(&session, &format!("DROP ROLE IF EXISTS {role}")).await;
    }
    match refused {
        // The message alone, with no `Internal error: ` in front, as the
        // flag's error prints.
        Err(OpError::Validation(message)) => assert!(
            message.starts_with("the keyspace prefix (keyspace_prefix in the config file)")
                && message.contains("has 28 characters"),
            "{message}"
        ),
        other => panic!("{other:?}"),
    }
    assert_eq!(roles, 0, "the refused init created the role {role}");
    assert!(
        keyspaces_starting_with(&session, &format!("{prefix}_"))
            .await
            .is_empty(),
        "the refused init created a keyspace"
    );

    // `destroy` builds its bootstrapper with `from_config` from the config
    // file, as `cmd_destroy` does, and drops the catalog.
    keyspace(&session, &catalog).await;
    let config = helpers::test_config();
    let contact_point = helpers::test_contact_point();
    let user = config.username.clone().unwrap_or_default();
    let password = config.password.clone().unwrap_or_default();
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("extenddb.toml");
    std::fs::write(
        &path,
        format!(
            "[storage.cassandra]\n\
             contact_points = [\"{contact_point}\"]\n\
             keyspace_prefix = \"{prefix}\"\n\
             replication_factor = {}\n\
             datacenter = \"{}\"\n",
            config.replication_factor, config.datacenter
        ),
    )
    .expect("write the config file");
    let args: Vec<String> = [
        "--cassandra-user",
        user.as_str(),
        "--cassandra-pass",
        password.as_str(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let destroy = extenddb_storage_cassandra::CassandraBootstrapper::from_config(
        path.to_str().expect("utf-8"),
        &args,
    )
    .await
    .unwrap_or_else(|e| panic!("from_config with a 28-character prefix: {e:?}"));
    destroy.drop_databases("").await.expect("destroy");
    assert!(
        keyspaces_starting_with(&session, &format!("{prefix}_"))
            .await
            .is_empty(),
        "destroy dropped {catalog}"
    );
}

/// `migrate --yes` tells whether the keyspace is a catalog before it takes
/// the lock from the ledgers and settings alone, so the status's reads for
/// the pending migrations, which for migration 2 read every principal's
/// policies, run under the lock and inside `--lock-timeout`: with migration
/// 2 pending and the policy table gone, the lock is taken, and the status
/// under the lock is the read that fails.
#[tokio::test]
async fn the_check_before_the_lock_reads_no_policy() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("prelock");
    deployment(&session, &prefix).await;
    let migrations = CassandraCatalogMigrations;
    let target = target_of(&prefix);
    // Migration 2 pending: its ledger row deleted (the version row is left
    // as it was; the next run rewrites it).
    cql(
        &session,
        &format!("DELETE FROM {prefix}_catalog.extenddb_migrations WHERE id = 2"),
    )
    .await;
    // A user, whose policies migration 2's read looks up.
    cql(
        &session,
        &format!(
            "INSERT INTO {prefix}_catalog.iam_users (account_id, user_name, user_arn, created_at) \
             VALUES ('111111111111', 'reader', 'arn:aws:iam::111111111111:user/reader', \
             toTimestamp(now()))"
        ),
    )
    .await;
    cql(
        &session,
        &format!("DROP TABLE {prefix}_catalog.iam_policies"),
    )
    .await;
    let lock = migrations
        .lock(&target, TIMEOUT)
        .await
        .expect("the lock, taken before any policy is read");
    let status = migrations.status_under_lock(&lock, &target).await;
    migrations.release(lock).await;
    match status {
        Err(e) => assert!(e.to_string().contains("iam_policies"), "{e}"),
        Ok(status) => panic!("the status under the lock read no policy: {status:?}"),
    }
}

/// The rows `system_auth.roles` holds for `role`.
async fn role_rows(session: &CassandraSession, role: &str) -> usize {
    session
        .query_with_values(
            "SELECT role FROM system_auth.roles WHERE role = ?",
            cdrs_tokio::query_values!(role),
        )
        .await
        .expect("read system_auth.roles")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .len()
}

/// The cluster's node count: the coordinator and its peers.
async fn node_count(session: &CassandraSession) -> usize {
    let peers = session
        .query("SELECT peer FROM system.peers_v2")
        .await
        .expect("read system.peers_v2")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .len();
    peers + 1
}

/// The tables of `keyspace`, in name order.
async fn helpers_tables(session: &CassandraSession, keyspace: &str) -> Vec<String> {
    use cdrs_tokio::types::IntoRustByName;
    let mut names: Vec<String> = session
        .query_with_values(
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?",
            cdrs_tokio::query_values!(keyspace),
        )
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .iter()
        .map(|row| row.get_r_by_name("table_name").expect("table_name"))
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn a_ledger_that_cannot_be_read_stops_the_status() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("ledger");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    // A ledger whose id this binary cannot read is an error, never "not
    // applied" (Cassandra item 2).
    cql(
        &session,
        &format!(
            "CREATE TABLE {catalog}.extenddb_migrations (id text PRIMARY KEY, name text, kind \
             text, checksum text, outcome text, notes text, applied_at timestamp, applied_by text)"
        ),
    )
    .await;
    cql(
        &session,
        &format!(
            "INSERT INTO {catalog}.extenddb_migrations (id, name, kind, checksum, outcome, \
             notes, applied_by) VALUES ('1', 'baseline', 'breaking', 'c', 'applied', '', 'x')"
        ),
    )
    .await;
    let error = catalog_status(session.clone(), &prefix)
        .await
        .expect_err("an unreadable ledger");
    assert!(error.to_string().contains(&catalog), "{error}");
}

#[tokio::test]
async fn migration_1_converges_a_legacy_catalog_and_stops_on_a_table_of_another_shape() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("legacy");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    // A catalog with the legacy files' tables and no ledger, as a release
    // before 0.1.15 left it, with the traces in its settings: the version row,
    // the marker, and a setting an operator changed.
    run_baseline_unrecorded(&session, &catalog, StoreKind::Catalog)
        .await
        .expect("the legacy tables");
    for (key, value) in [
        ("catalog_version", "0.0.4"),
        ("resource_tag_migration", "applied"),
        ("control_plane_delay_seconds", "1.5"),
    ] {
        cql(
            &session,
            &format!("INSERT INTO {catalog}.settings (key, value) VALUES ('{key}', '{value}')"),
        )
        .await;
    }
    let status = catalog_status(session.clone(), &prefix)
        .await
        .expect("status");
    assert!(
        matches!(status, CatalogStatus::Behind { version: None, .. }),
        "{status:?}"
    );
    migrate_catalog_keyspace(session.clone(), &prefix, "test", TIMEOUT)
        .await
        .expect("migrate");
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    assert_eq!(
        store.get_setting("catalog_version").await.expect("read"),
        Some(MigrationId::LATEST.number().to_string())
    );
    assert_eq!(
        store
            .get_setting("resource_tag_migration")
            .await
            .expect("read"),
        None,
        "migration 1 deletes the marker"
    );
    assert_eq!(
        store
            .get_setting("control_plane_delay_seconds")
            .await
            .expect("read"),
        Some("1.5".to_owned()),
        "an operator's setting is kept"
    );

    // A table of another shape: migration 1 stops on it and records nothing.
    let (other, _other_drops) = new_prefix("shape");
    let other_catalog = format!("{other}_catalog");
    keyspace(&session, &other_catalog).await;
    cql(
        &session,
        &format!("CREATE TABLE {other_catalog}.settings (key text PRIMARY KEY, value text)"),
    )
    .await;
    cql(
        &session,
        &format!(
            "CREATE TABLE {other_catalog}.accounts (account_id text PRIMARY KEY, account_name int)"
        ),
    )
    .await;
    let error = migrate_catalog_keyspace(session.clone(), &other, "test", TIMEOUT)
        .await
        .expect_err("a column of another type");
    assert!(
        error.to_string().contains("accounts.account_name"),
        "{error}"
    );
    let status = catalog_status(session.clone(), &other)
        .await
        .expect("status");
    assert_eq!(
        status,
        CatalogStatus::Uninitialized,
        "no ledger row was written"
    );
}

#[tokio::test]
async fn create_account_runs_the_account_migrations_through_the_runner() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let _runs = ACCOUNT_RUNS.read().await;
    let session = session().await;
    let (prefix, _drops) = new_prefix("account");
    keyspace(&session, &format!("{prefix}_catalog")).await;
    helpers::migrate_catalog(session.clone(), &prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    let store =
        CassandraCatalogStore::new(session.clone(), prefix.clone(), "datacenter1".to_owned(), 1)
            .recording_release("9.9.9");
    // CreateAccount runs the account migrations over one keyspace and leaves
    // the deployment's version row as it was: a sentinel shows a write.
    cql(
        &session,
        &format!("UPDATE {prefix}_catalog.settings SET value = '7' WHERE key = 'catalog_version'"),
    )
    .await;
    store
        .create_account("111111111111", "one")
        .await
        .expect("create the account");
    assert_eq!(
        store
            .get_setting("catalog_version")
            .await
            .expect("read the version row"),
        Some("7".to_owned()),
        "CreateAccount wrote the deployment's catalog_version"
    );
    cql(
        &session,
        &format!("UPDATE {prefix}_catalog.settings SET value = '4' WHERE key = 'catalog_version'"),
    )
    .await;
    let account = format!("{prefix}_account_111111111111");
    let rows = session
        .query(format!(
            "SELECT id, outcome, applied_by FROM {account}.extenddb_migrations"
        ))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    assert_eq!(rows.len(), 1, "the account keyspace records migration 1");
    use cdrs_tokio::types::IntoRustByName;
    let id: i32 = rows[0].get_r_by_name("id").expect("id");
    let by: String = rows[0].get_r_by_name("applied_by").expect("applied_by");
    assert_eq!((id, by.as_str()), (1, "9.9.9"));
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    // A catalog-only store refuses to create a keyspace with a guessed
    // replication.
    let catalog_only = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    assert!(
        catalog_only
            .create_account("222222222222", "two")
            .await
            .is_err()
    );
}

/// The ids recorded in a keyspace's ledger, sorted.
async fn ledger_ids(session: &CassandraSession, keyspace: &str) -> Vec<i32> {
    use cdrs_tokio::types::IntoRustByName;
    let rows = session
        .query(format!("SELECT id FROM {keyspace}.extenddb_migrations"))
        .await
        .expect("read the ledger")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    let mut ids: Vec<i32> = rows
        .iter()
        .map(|row| row.get_r_by_name("id").expect("id"))
        .collect();
    ids.sort_unstable();
    ids
}

/// CreateAccount creates and migrates the account's keyspace before it
/// writes the `accounts` row, from which the catalog's status reads the
/// account keyspaces. A call stopped before the row, as a server killed
/// there stops, leaves a complete keyspace no status counts, so the catalog
/// is still `Current`; the retried call writes the row. An account keyspace
/// whose ledger lacks migration 1, beside a catalog keyspace at migration 4,
/// is named in the status's message.
#[tokio::test]
async fn a_create_account_stopped_before_its_row_leaves_a_current_catalog_a_retry_completes() {
    use extenddb_storage::management_store::OpError;
    use extenddb_storage::migrations::advice::{Advice, status_message};

    if helpers::skip_without_cassandra() {
        return;
    }
    let _runs = ACCOUNT_RUNS.read().await;
    let session = session().await;
    let (prefix, _drops) = new_prefix("stopacct");
    keyspace(&session, &format!("{prefix}_catalog")).await;
    helpers::migrate_catalog(session.clone(), &prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    let account = format!("{prefix}_account_111111111111");
    let store =
        || CassandraCatalogStore::new(session.clone(), prefix.clone(), "datacenter1".to_owned(), 1);

    let error = store()
        .stopping_after(0)
        .create_account("111111111111", "one")
        .await
        .expect_err("the call stops before the row");
    assert!(
        format!("{error:?}").contains("stopped by the test hook before a write"),
        "{error:?}"
    );
    assert_eq!(
        ledger_ids(&session, &account).await,
        vec![1],
        "the keyspace is created and migrated before the row"
    );
    assert_eq!(
        store().list_all_accounts().await.expect("list"),
        Vec::<(String, String)>::new(),
        "no accounts row was written"
    );
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        },
        "the keyspace without a row is not counted"
    );

    store()
        .create_account("111111111111", "one")
        .await
        .expect("the retried call");
    assert_eq!(
        store().list_all_accounts().await.expect("list"),
        vec![("111111111111".to_owned(), "one".to_owned())]
    );
    assert_eq!(ledger_ids(&session, &account).await, vec![1]);
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    assert!(
        matches!(
            store().create_account("111111111111", "one").await,
            Err(OpError::AlreadyExists(_))
        ),
        "a third call finds the account"
    );

    // A keyspace a run stopped in before migration 1's row.
    cql(&session, &format!("TRUNCATE {account}.extenddb_migrations")).await;
    let status = catalog_status(session.clone(), &prefix)
        .await
        .expect("status");
    assert!(
        matches!(
            status,
            CatalogStatus::Behind {
                version: Some(0),
                ..
            }
        ),
        "{status:?}"
    );
    let advice = Advice {
        release: "1.0.0-test",
        location: "test",
        backup: "back up the keyspaces",
        config: None,
        assignment: None,
        serving: false,
    };
    let message = status_message(&status, &advice);
    assert!(
        message.starts_with(&format!(
            "account store {account} is at migration 0, behind the catalog store at migration \
             {latest}, and ExtendDB 1.0.0-test needs migration {latest}.",
            latest = MigrationId::LATEST.number()
        )),
        "{message}"
    );
    assert!(
        !message.contains("the catalog is at migration 0"),
        "{message}"
    );
}

/// Migration 17 applied as the application role `init` creates, on a
/// catalog the admin role migrated through migration 16, as `migrate --yes`
/// and `serve --migrate` apply it with the config file's role. Under
/// `CassandraAuthorizer` that role has no DROP on the catalog keyspace, so
/// the migration empties `login_attempts` with TRUNCATE and keeps it. A
/// failed login that the role records afterwards counts once in each new
/// table, and `login_attempts` stays empty. A node with
/// `AllowAllAuthenticator` refuses a role with a password, so there the test
/// returns early.
#[tokio::test]
async fn the_application_role_applies_migration_17_to_a_catalog_the_admin_role_made() {
    use cdrs_tokio::types::IntoRustByName;
    use extenddb_storage::bootstrapper::Bootstrapper;
    use extenddb_storage::management_store::RateLimitStore;
    use extenddb_storage_cassandra::engine::CassandraEngine;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let authenticator: String = session
        .query("SELECT value FROM system_views.settings WHERE name = 'authenticator'")
        .await
        .expect("read system_views.settings")
        .response_body()
        .expect("body")
        .into_rows()
        .and_then(|rows| rows.first()?.get_r_by_name("value").ok())
        .expect("the authenticator");
    if authenticator.ends_with("AllowAllAuthenticator") {
        eprintln!("skipping: the node runs {authenticator} and refuses a role with a password");
        return;
    }
    let (prefix, _drops) = new_prefix("approle");
    let catalog = format!("{prefix}_catalog");
    let role = format!("{prefix}_app");
    let bootstrapper = bootstrapper_as(&prefix, &role, "a-new-password").await;
    bootstrapper
        .ensure_app_user()
        .await
        .expect("the application role");
    bootstrapper
        .create_catalog_db()
        .await
        .expect("the catalog keyspace and the role's grants");
    catalog_at_migration_16_with_a_failed_login(&session, &prefix).await;
    assert_eq!(
        login_attempts_rows(&session, &catalog).await,
        Some(1),
        "the failed login before migration 17"
    );

    let mut config = helpers::test_config();
    config.username = Some(role.clone());
    config.password = Some("a-new-password".to_owned());
    let app = Arc::new(
        CassandraEngine::create_session(&config)
            .await
            .expect("connect as the application role"),
    );
    let migrated = migrate_catalog_keyspace(app.clone(), &prefix, "test", TIMEOUT).await;
    let store = CassandraCatalogStore::catalog_only(app, prefix.clone());
    store.record_failed_login("user", Some("192.0.2.1")).await;
    let counts = (
        store
            .count_principal_failures("user", "192.0.2.1", 900)
            .await
            .ok(),
        store.count_ip_failures("192.0.2.1", 900).await.ok(),
    );
    let tables = helpers_tables(&session, &catalog).await;
    let rows = login_attempts_rows(&session, &catalog).await;
    let status = catalog_status(session.clone(), &prefix)
        .await
        .expect("status");
    cql(&session, &format!("DROP ROLE IF EXISTS {role}")).await;

    let report = migrated.expect("migration 17 as the application role");
    let [step] = report.applied.as_slice() else {
        panic!("one step: {:?}", report.applied);
    };
    assert_eq!(step.id, MigrationId::LoginAttemptsBySource.number());
    assert!(
        tables.iter().any(|t| t == "login_attempts"),
        "login_attempts kept: {tables:?}"
    );
    assert_eq!(rows, Some(0), "the rows of login_attempts");
    assert_eq!(
        counts,
        (Some(1), Some(1)),
        "the failure in the two new tables"
    );
    assert_eq!(
        status,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
}

/// Migrations 1 to 16 on the catalog keyspace of `prefix`, which exists, as
/// the role of `session`, and one failed login in its `login_attempts`,
/// where a release before migration 17 records failed logins.
async fn catalog_at_migration_16_with_a_failed_login(
    session: &Arc<CassandraSession>,
    prefix: &str,
) {
    use extenddb_storage_cassandra::migrations::migrate_catalog_keyspace_through;

    helpers::rerun_migration(|| {
        migrate_catalog_keyspace_through(
            session.clone(),
            prefix,
            "test",
            TIMEOUT,
            MigrationId::IdempotencyTokenTtl,
        )
    })
    .await
    .expect("migrations 1 to 16");
    cql(
        session,
        &format!(
            "INSERT INTO {prefix}_catalog.login_attempts (principal, attempted_at, source_ip, \
             success) VALUES ('user', toTimestamp(now()), '192.0.2.1', false)"
        ),
    )
    .await;
}

/// The number of rows in `keyspace.login_attempts`, or `None` when the read
/// fails.
async fn login_attempts_rows(session: &CassandraSession, keyspace: &str) -> Option<usize> {
    session
        .query(format!("SELECT principal FROM {keyspace}.login_attempts"))
        .await
        .ok()
        .map(|frame| {
            frame
                .response_body()
                .expect("body")
                .into_rows()
                .unwrap_or_default()
                .len()
        })
}

/// Whether the node that answers has run a TRUNCATE of `keyspace.table`.
/// Each node records the TRUNCATEs it runs in `system.local`'s
/// `truncated_at`, keyed by the table's id.
async fn truncated(session: &CassandraSession, keyspace: &str, table: &str) -> bool {
    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::blob::Blob;

    let id: uuid::Uuid = session
        .query(format!(
            "SELECT id FROM system_schema.tables WHERE keyspace_name = '{keyspace}' AND \
             table_name = '{table}'"
        ))
        .await
        .expect("read system_schema.tables")
        .response_body()
        .expect("body")
        .into_rows()
        .and_then(|rows| rows.first()?.get_r_by_name("id").ok())
        .expect("the table's id");
    session
        .query(format!("SELECT truncated_at[{id}] AS at FROM system.local"))
        .await
        .expect("read system.local")
        .response_body()
        .expect("body")
        .into_rows()
        .and_then(|rows| IntoRustByName::<Blob>::get_by_name(rows.first()?, "at").ok())
        .flatten()
        .is_some()
}

/// `init` applies migration 17 without its TRUNCATE, which Cassandra runs
/// only while every node of the cluster is up: the `login_attempts` that
/// migration 1 creates in the same run is empty. A `--reconverge` of that
/// catalog sends the TRUNCATE. So does `migrate --yes` of a catalog at
/// migration 16 whose `login_attempts` holds a failed login, and the table
/// is empty after it.
#[tokio::test]
async fn init_sends_no_truncate_and_a_migrate_and_a_reconverge_do() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("inittrunc");
    let catalog = format!("{prefix}_catalog");
    let migrations = CassandraCatalogMigrations;
    let init = bootstrapper(&prefix).await;
    let target = init.init_target();
    init.create_catalog_db()
        .await
        .expect("the catalog keyspace");
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let created = run_locked(&migrations, &target, &lock, "test", RunKind::Create).await;
    migrations.release(lock).await;
    let after_init = truncated(&session, &catalog, "login_attempts").await;
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let reconverged = run_locked(&migrations, &target, &lock, "test", RunKind::Reconverge).await;
    migrations.release(lock).await;
    let after_reconverge = truncated(&session, &catalog, "login_attempts").await;
    let (behind, _behind_drops) = new_prefix("migtrunc");
    let behind_catalog = format!("{behind}_catalog");
    keyspace(&session, &behind_catalog).await;
    catalog_at_migration_16_with_a_failed_login(&session, &behind).await;
    assert_eq!(
        login_attempts_rows(&session, &behind_catalog).await,
        Some(1),
        "the failed login before migration 17"
    );
    let target = target_of(&behind);
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let migrated = run_locked(&migrations, &target, &lock, "test", RunKind::Migrate).await;
    migrations.release(lock).await;
    let after_migrate = truncated(&session, &behind_catalog, "login_attempts").await;
    let rows = login_attempts_rows(&session, &behind_catalog).await;

    let report = created.expect("init's run");
    assert!(
        report
            .applied
            .iter()
            .any(|step| step.id == MigrationId::LoginAttemptsBySource.number()),
        "{:?}",
        report.applied
    );
    assert!(!after_init, "init truncated login_attempts");
    reconverged.expect("the reconverge");
    assert!(after_reconverge, "the reconverge truncated login_attempts");
    migrated.expect("migrate --yes");
    assert!(after_migrate, "migrate --yes truncated login_attempts");
    assert_eq!(rows, Some(0), "the rows of login_attempts");
}

/// `init`'s bootstrapper for the deployment of `prefix`, connected as the
/// test node's superuser, which is also the application role here, so the
/// grants `init` sends name a role that exists.
async fn bootstrapper(prefix: &str) -> extenddb_storage_cassandra::CassandraBootstrapper {
    let config = helpers::test_config();
    let user = config.username.clone().unwrap_or_default();
    let password = config.password.clone().unwrap_or_default();
    bootstrapper_as(prefix, &user, &password).await
}

/// `init`'s bootstrapper for the deployment of `prefix`, connected as the
/// test node's superuser, with `app_user` as the application role.
async fn bootstrapper_as(
    prefix: &str,
    app_user: &str,
    app_password: &str,
) -> extenddb_storage_cassandra::CassandraBootstrapper {
    let config = helpers::test_config();
    bootstrapper_with(
        prefix,
        app_user,
        app_password,
        config.replication_factor,
        &config.datacenter,
    )
    .await
}

/// `init`'s bootstrapper for the deployment of `prefix`, connected as the
/// test node's superuser, that creates its keyspaces with
/// `replication_factor` replicas in `datacenter`, as `init
/// --replication-factor --datacenter` does.
async fn bootstrapper_with(
    prefix: &str,
    app_user: &str,
    app_password: &str,
    replication_factor: u32,
    datacenter: &str,
) -> extenddb_storage_cassandra::CassandraBootstrapper {
    let mut config = helpers::test_config();
    config.keyspace_prefix = prefix.to_owned();
    config.replication_factor = replication_factor;
    config.datacenter = datacenter.to_owned();
    config.rebuild_cached_connection_string();
    let (host, port) = helpers::test_contact_point()
        .split_once(':')
        .map(|(h, p)| (h.to_owned(), p.parse().expect("a port")))
        .expect("host:port");
    let user = config.username.clone().unwrap_or_default();
    let password = config.password.clone().unwrap_or_default();
    let bootstrap = extenddb_storage::bootstrapper::BootstrapConfig {
        host,
        port,
        admin_user: user,
        admin_password: Some(password),
        app_user: app_user.to_owned(),
        app_password: app_password.to_owned(),
        catalog_db: format!("{prefix}_catalog"),
        data_db: String::new(),
    };
    extenddb_storage_cassandra::CassandraBootstrapper::new(&config, bootstrap)
        .await
        .unwrap_or_else(|e| panic!("bootstrapper: {e:?}"))
}

/// `init`'s default account step creates and migrates the account's
/// keyspace before it writes the `accounts` row, and a step run again on a
/// catalog that has an account creates no second account and completes that
/// account's keyspace: an `init` resumed after the step leaves one account
/// whose keyspace holds every account migration.
#[tokio::test]
async fn the_default_account_step_run_again_keeps_one_account_and_completes_its_keyspace() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let _runs = ACCOUNT_RUNS.read().await;
    let session = session().await;
    let (prefix, mut drops) = new_prefix("defacct");
    keyspace(&session, &format!("{prefix}_catalog")).await;
    helpers::migrate_catalog(session.clone(), &prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    let bootstrapper = bootstrapper(&prefix).await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());

    bootstrapper
        .bootstrap_default_account()
        .await
        .expect("the default account");
    let accounts = store.list_all_accounts().await.expect("list");
    assert_eq!(accounts.len(), 1, "{accounts:?}");
    let (id, name) = accounts[0].clone();
    assert_eq!(name, "default");
    let account = format!("{prefix}_account_{id}");
    drops.0.push(account.clone());
    assert_eq!(ledger_ids(&session, &account).await, vec![1]);

    // The step again, as a resumed `init` runs it.
    bootstrapper
        .bootstrap_default_account()
        .await
        .expect("the step again");
    assert_eq!(
        store.list_all_accounts().await.expect("list"),
        vec![(id.clone(), "default".to_owned())],
        "no second account"
    );

    // A keyspace that lost its migrations is completed by the step.
    cql(&session, &format!("DROP KEYSPACE {account}")).await;
    bootstrapper
        .bootstrap_default_account()
        .await
        .expect("the step on a missing keyspace");
    assert_eq!(ledger_ids(&session, &account).await, vec![1]);
    assert_eq!(
        store.list_all_accounts().await.expect("list"),
        vec![(id, "default".to_owned())]
    );
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
}

/// An `init` that finds the catalog keyspace already there, as a resumed
/// `init` does, refuses it when its RF or datacenter differs from the ones
/// this `init` was given. `CREATE KEYSPACE IF NOT EXISTS` keeps the existing
/// keyspace's RF and datacenter, so without the check `init` would write the
/// new values to `extenddb.toml` while the keyspace kept the old ones.
#[tokio::test]
async fn init_refuses_a_catalog_keyspace_with_another_replication_factor_or_datacenter() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let config = helpers::test_config();
    let user = config.username.clone().unwrap_or_default();
    let password = config.password.clone().unwrap_or_default();

    // An earlier `init` created the catalog keyspace: RF 1 in datacenter1.
    let (prefix, _drops) = new_prefix("rfcheck");
    let catalog = format!("{prefix}_catalog");
    cql(
        &session,
        &format!(
            "CREATE KEYSPACE {catalog} WITH replication = \
             {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}}"
        ),
    )
    .await;

    for (replication_factor, datacenter) in [(2, "datacenter1"), (1, "dc2")] {
        let err = bootstrapper_with(&prefix, &user, &password, replication_factor, datacenter)
            .await
            .create_catalog_db()
            .await
            .expect_err("a catalog keyspace with another RF or datacenter is refused");
        let err = format!("{err:?}");
        assert!(
            err.contains(&catalog) && err.contains("'datacenter1': '1'"),
            "RF {replication_factor} in {datacenter}: {err}"
        );

        // `ensure_app_user`, `init`'s first step, refuses the keyspace
        // before it creates the application role.
        let role = format!("{prefix}_app");
        let refused = bootstrapper_with(
            &prefix,
            &role,
            "a-new-password",
            replication_factor,
            datacenter,
        )
        .await
        .ensure_app_user()
        .await;
        let roles = role_rows(&session, &role).await;
        if roles > 0 {
            cql(&session, &format!("DROP ROLE IF EXISTS {role}")).await;
        }
        let err = format!(
            "{:?}",
            refused.expect_err("ensure_app_user refuses the keyspace")
        );
        assert!(
            err.contains(&catalog) && err.contains("'datacenter1': '1'"),
            "ensure_app_user, RF {replication_factor} in {datacenter}: {err}"
        );
        assert_eq!(roles, 0, "the refused init created the role {role}");
    }

    // The same RF and datacenter: the keyspace is taken, as a resumed
    // `init` takes it.
    bootstrapper_with(&prefix, &user, &password, 1, "datacenter1")
        .await
        .create_catalog_db()
        .await
        .expect("a catalog keyspace with the same RF and datacenter is taken");

    // An earlier `init` gave RF 3 on this one-node cluster and stopped: the
    // catalog keyspace has 3 replicas, so a quorum read of it fails. A
    // second `init` with RF 1 gets the RF error, not the failed read.
    let (prefix, _drops) = new_prefix("rfhigh");
    let catalog = format!("{prefix}_catalog");
    // The stopped `init`: its catalog step creates the keyspace and the lock
    // table, then its quorum writes fail.
    bootstrapper_with(&prefix, &user, &password, 3, "datacenter1")
        .await
        .create_catalog_db()
        .await
        .expect("the catalog step of an init at RF 3");
    let second = bootstrapper_with(&prefix, &user, &password, 1, "datacenter1").await;
    // `ensure_app_user` is `init`'s first step that reads the catalog, so it
    // gets the RF error first, before it creates the application role.
    for (step, result) in [
        ("ensure_app_user", second.ensure_app_user().await),
        ("create_catalog_db", second.create_catalog_db().await),
    ] {
        let err = format!(
            "{:?}",
            result.expect_err("a catalog keyspace with RF 3 is refused by an init given RF 1")
        );
        assert!(
            err.contains(&catalog) && err.contains("'datacenter1': '3'"),
            "{step}: {err}"
        );
        // The keyspace holds only the `settings` table, so DROP is offered.
        assert!(
            err.contains(&format!("DROP KEYSPACE {catalog}")),
            "{step}: {err}"
        );
    }

    // A catalog that holds a deployment's tables, at RF 3. The error must
    // not offer DROP KEYSPACE: following it would remove the catalog.
    let (prefix, _drops) = new_prefix("rfdata");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    helpers::migrate_catalog(session.clone(), &prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    cql(
        &session,
        &format!(
            "ALTER KEYSPACE {catalog} WITH replication = \
             {{'class': 'NetworkTopologyStrategy', 'datacenter1': 3}}"
        ),
    )
    .await;
    let unreadable = node_count(&session).await < 2;
    let second = bootstrapper_with(&prefix, &user, &password, 1, "datacenter1").await;
    for (step, result) in [
        ("ensure_app_user", second.ensure_app_user().await),
        ("create_catalog_db", second.create_catalog_db().await),
    ] {
        let err = format!(
            "{:?}",
            result.expect_err("a catalog keyspace with data at RF 3 is refused")
        );
        assert!(
            err.contains(&catalog)
                && err.contains("'datacenter1': '3'")
                && err.contains("a deployment's catalog"),
            "{step}: {err}"
        );
        // RF 3 to 1 lowers the factor: repair before the ALTER, cleanup after.
        let repair = err.find("nodetool repair -full");
        let alter = err.find("ALTER KEYSPACE");
        let cleanup = err.find("nodetool cleanup");
        assert!(
            matches!((repair, alter, cleanup), (Some(r), Some(a), Some(c)) if r < a && a < c),
            "{step}: {err}"
        );
        assert!(!err.contains("DROP KEYSPACE"), "{step}: {err}");
        // At RF 3, a QUORUM read needs 2 replicas. On one node the status
        // read fails, and an init with the keyspace's values would stop
        // again, so the error does not offer it. On 2 or more nodes the
        // read works, and the error offers it.
        let offers_same_values = err.contains("Give init the values");
        if unreadable {
            assert!(
                !offers_same_values && err.contains("To fix it, stop every"),
                "{step}: {err}"
            );
        } else {
            assert!(offers_same_values, "{step}: {err}");
        }
    }
}

/// `serve`'s start-up check names the deployment's keyspaces whose
/// replication differs from the config, and no keyspace of another
/// deployment whose name starts with this deployment's prefix.
#[tokio::test]
async fn the_start_up_warning_names_only_the_deployments_mismatched_keyspaces() {
    use extenddb_storage_cassandra::migrations::replication_mismatches;
    use extenddb_storage_cassandra::startup_replication_warnings;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, mut drops) = new_prefix("rfwarn");
    let at = |replicas: u32| {
        format!("{{'class': 'NetworkTopologyStrategy', 'datacenter1': {replicas}}}")
    };
    // The config asks for 1 replica. The deployment has one keyspace at 1
    // and two at 2. Three keyspaces of other deployments are at 2.
    let keyspaces = [
        (format!("{prefix}_catalog"), 2),
        (format!("{prefix}_account_111111111111"), 1),
        (format!("{prefix}_account_222222222222"), 2),
        (format!("{prefix}_account_catalog"), 2),
        (format!("{prefix}x_catalog"), 2),
        (format!("{prefix}_account_12345"), 2),
    ];
    for (keyspace, replicas) in &keyspaces {
        cql(
            &session,
            &format!(
                "CREATE KEYSPACE {keyspace} WITH replication = {}",
                at(*replicas)
            ),
        )
        .await;
        if !drops.0.contains(keyspace) {
            drops.0.push(keyspace.clone());
        }
    }
    let mismatched = [
        format!("{prefix}_account_222222222222"),
        format!("{prefix}_catalog"),
    ];

    let found = replication_mismatches(&session, &prefix, "datacenter1", 1)
        .await
        .expect("read the keyspaces' replication");
    let names: Vec<&str> = found.iter().map(|(k, _, _)| k.as_str()).collect();
    assert_eq!(names, mismatched, "{found:?}");

    let mut config = helpers::test_config();
    config.keyspace_prefix.clone_from(&prefix);
    config.replication_factor = 1;
    config.datacenter = "datacenter1".to_owned();
    let warnings = startup_replication_warnings(&session, &config).await;
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    for (warning, keyspace) in warnings.iter().zip(&mismatched) {
        assert!(
            warning.contains(&format!("Keyspace {keyspace} has replication")),
            "{warning}"
        );
    }

    // A datacenter the cluster lacks: one warning, naming every keyspace of
    // the deployment and no other keyspace.
    config.datacenter = "dc-missing".to_owned();
    let warnings = startup_replication_warnings(&session, &config).await;
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let warning = &warnings[0];
    assert!(warning.contains("datacenter = \"dc-missing\""), "{warning}");
    for keyspace in [
        format!("{prefix}_catalog"),
        format!("{prefix}_account_111111111111"),
        format!("{prefix}_account_222222222222"),
    ] {
        assert!(warning.contains(&keyspace), "{keyspace}: {warning}");
    }
    for other in ["_account_catalog", "x_catalog", "_account_12345"] {
        assert!(
            !warning.contains(&format!("{prefix}{other}")),
            "{other}: {warning}"
        );
    }
}

/// `from_config` is the only path from `--replication-factor`,
/// `--datacenter` and the config file to `init`. Its values must reach both
/// the config section `init` writes and the `CREATE KEYSPACE` it sends. The
/// test node is in `datacenter1`. Cassandra's `NetworkTopologyStrategy`
/// refuses a `CREATE KEYSPACE` that names a datacenter no node is in, with
/// `Unrecognized strategy option {<name>}`. So that error shows that the
/// test's datacenter reached the statement.
#[tokio::test]
async fn init_takes_the_replication_from_the_flags_and_the_config_file() {
    use extenddb_storage::bootstrapper::Bootstrapper;
    use extenddb_storage_cassandra::CassandraBootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let config = helpers::test_config();
    let contact_point = helpers::test_contact_point();
    let user = config.username.clone().unwrap_or_default();
    let password = config.password.clone().unwrap_or_default();
    let dir = tempfile::tempdir().expect("a temporary directory");

    // The flags, with no config file: `init`.
    let (prefix, _drops) = new_prefix("rfflags");
    let args: Vec<String> = [
        "--cassandra-contact-points",
        contact_point.as_str(),
        "--cassandra-user",
        user.as_str(),
        "--cassandra-pass",
        password.as_str(),
        "--keyspace-prefix",
        prefix.as_str(),
        "--replication-factor",
        "3",
        "--datacenter",
        "dc-x",
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let missing = dir.path().join("no-such-file.toml");
    let from_flags = CassandraBootstrapper::from_config(missing.to_str().expect("utf-8"), &args)
        .await
        .unwrap_or_else(|e| panic!("from_config with the flags: {e:?}"));

    // The config file: `init --overwrite`.
    let (file_prefix, _file_drops) = new_prefix("rffile");
    let path = dir.path().join("extenddb.toml");
    std::fs::write(
        &path,
        format!(
            "[storage.cassandra]\n\
             contact_points = [\"{contact_point}\"]\n\
             keyspace_prefix = \"{file_prefix}\"\n\
             replication_factor = 2\n\
             datacenter = \"dc-y\"\n"
        ),
    )
    .expect("write the config file");
    let args: Vec<String> = [
        "--cassandra-user",
        user.as_str(),
        "--cassandra-pass",
        password.as_str(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let from_file = CassandraBootstrapper::from_config(path.to_str().expect("utf-8"), &args)
        .await
        .unwrap_or_else(|e| panic!("from_config with the file: {e:?}"));

    for (what, bootstrapper, replication_factor, datacenter) in [
        ("the flags", &from_flags, 3, "dc-x"),
        ("the file", &from_file, 2, "dc-y"),
    ] {
        let section = bootstrapper.generate_backend_config_section();
        assert!(
            section.contains(&format!("replication_factor = {replication_factor} "))
                && section.contains(&format!("datacenter = \"{datacenter}\"")),
            "{what}: {section}"
        );
        let err = format!(
            "{:?}",
            bootstrapper
                .create_catalog_db()
                .await
                .expect_err("a keyspace in a datacenter the node lacks is refused")
        );
        assert!(
            err.contains(&format!("Unrecognized strategy option {{{datacenter}}}")),
            "{what}: {err}"
        );
    }
}

/// A resumed `init` refuses the default account's keyspace by name when an
/// operator changed it to `SimpleStrategy`, and finishes once `ALTER
/// KEYSPACE` puts it back. The keyspace holds the account's tables, so the
/// error must not offer `DROP KEYSPACE`.
#[tokio::test]
async fn init_refuses_an_account_keyspace_at_simple_strategy_until_it_is_altered() {
    use extenddb_storage::bootstrapper::{
        Bootstrapper, finishes_a_stopped_init, write_bootstrap_rows,
    };
    use extenddb_storage::migrations::run_with_status;

    if helpers::skip_without_cassandra() {
        return;
    }
    let _runs = ACCOUNT_RUNS.write().await;
    let session = session().await;
    let (prefix, mut drops) = new_prefix("rfsimple");
    let migrations = CassandraCatalogMigrations;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());

    // An `init` that stopped after its default account, before its admin user.
    let first = bootstrapper(&prefix).await;
    let target = first.init_target();
    first
        .create_catalog_db()
        .await
        .expect("the catalog keyspace");
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let status = migrations
        .status_under_lock(&lock, &target)
        .await
        .expect("status");
    run_with_status(&migrations, &status, &lock, "test", RunKind::Create)
        .await
        .expect("create");
    first.hold(&lock);
    first.bootstrap_encryption_key().await.expect("key");
    first.bootstrap_default_account().await.expect("account");
    migrations.release(lock).await;
    let accounts = store.list_all_accounts().await.expect("list");
    assert_eq!(accounts.len(), 1, "{accounts:?}");
    let account = format!("{prefix}_account_{}", accounts[0].0);
    drops.0.push(account.clone());

    cql(
        &session,
        &format!(
            "ALTER KEYSPACE {account} WITH replication = \
             {{'class': 'SimpleStrategy', 'replication_factor': 1}}"
        ),
    )
    .await;

    // A resumed `init` refuses the keyspace and writes no admin user.
    let resume = || async {
        let next = bootstrapper(&prefix).await;
        next.create_catalog_db()
            .await
            .expect("the catalog keyspace is taken");
        let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
        let status = migrations
            .status_under_lock(&lock, &target)
            .await
            .expect("status");
        assert!(
            finishes_a_stopped_init(&next, &status)
                .await
                .expect("decided")
        );
        next.hold(&lock);
        let result = write_bootstrap_rows(&next, None, None).await;
        migrations.release(lock).await;
        result
    };
    let err = format!(
        "{:?}",
        resume()
            .await
            .expect_err("an account keyspace at SimpleStrategy is refused")
    );
    assert!(
        err.contains(&format!("Keyspace {account} already exists"))
            && err.contains("SimpleStrategy")
            && err.contains("an account's tables")
            && err.contains("as the Cassandra documentation describes"),
        "{err}"
    );
    // A change of strategy moves the replicas: no ALTER-then-repair steps.
    assert!(!err.contains("nodetool repair"), "{err}");
    assert!(!err.contains("DROP KEYSPACE"), "{err}");
    assert!(
        !bootstrapper(&prefix)
            .await
            .has_admin_user()
            .await
            .expect("read"),
        "the refused init wrote the admin user"
    );

    // After ALTER KEYSPACE, the next `init` finishes.
    cql(
        &session,
        &format!(
            "ALTER KEYSPACE {account} WITH replication = \
             {{'class': 'NetworkTopologyStrategy', 'datacenter1': 1}}"
        ),
    )
    .await;
    let admin = resume().await.expect("init finishes after ALTER KEYSPACE");
    assert_eq!(admin.username, "admin");
    assert!(!admin.already_existed && !admin.from_env && admin.generated_password.is_some());
    assert_eq!(store.list_all_accounts().await.expect("list"), accounts);
    drop(drops);
}

/// An `init` killed after its default account, before its admin user,
/// leaves a catalog whose status is `Current` and that has no admin user,
/// since the account's keyspace is migrated before its row. The next
/// `init`, a new process, takes the keyspace as `init` does, and its steps
/// under the lock run no migration, keep the key, create no second account
/// and write the admin user; the `init` after that is refused as
/// initialized. The next `init` has an admin password from the environment
/// and no user name, and gets no generated password back.
#[tokio::test]
async fn init_finishes_a_catalog_stopped_before_its_admin_user() {
    use extenddb_storage::bootstrapper::{
        Bootstrapper, finishes_a_stopped_init, write_bootstrap_rows,
    };
    use extenddb_storage::migrations::run_with_status;

    if helpers::skip_without_cassandra() {
        return;
    }
    // Both inits run the default account's migrations under the lock's
    // lease, so no other test's account run may be in flight.
    let _runs = ACCOUNT_RUNS.write().await;
    let session = session().await;
    let (prefix, mut drops) = new_prefix("finish");
    let migrations = CassandraCatalogMigrations;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());

    // The stopped init.
    let first = bootstrapper(&prefix).await;
    let target = first.init_target();
    first
        .create_catalog_db()
        .await
        .expect("the catalog keyspace");
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let status = migrations
        .status_under_lock(&lock, &target)
        .await
        .expect("status");
    run_with_status(&migrations, &status, &lock, "test", RunKind::Create)
        .await
        .expect("create");
    first.hold(&lock);
    first.bootstrap_encryption_key().await.expect("key");
    first.bootstrap_default_account().await.expect("account");
    migrations.release(lock).await;
    let key = store.get_setting("encryption_key").await.expect("read");
    let accounts = store.list_all_accounts().await.expect("list");
    assert_eq!(accounts.len(), 1, "{accounts:?}");
    drops.0.push(format!("{prefix}_account_{}", accounts[0].0));
    // `first` holds the lease of the lock it released, so its requests are
    // refused; a bootstrapper of its own reads the admin users.
    assert!(
        !bootstrapper(&prefix)
            .await
            .has_admin_user()
            .await
            .expect("read")
    );

    // The next init finishes it.
    let next = bootstrapper(&prefix).await;
    next.create_catalog_db()
        .await
        .expect("init takes the existing catalog keyspace");
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let status = migrations
        .status_under_lock(&lock, &target)
        .await
        .expect("status");
    assert_eq!(
        status,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    assert!(
        finishes_a_stopped_init(&next, &status)
            .await
            .expect("decided")
    );
    next.hold(&lock);
    let admin = write_bootstrap_rows(&next, None, Some("Supplied-pw-1"))
        .await
        .expect("rows");
    next.record_data_connection()
        .await
        .expect("data connection");
    migrations.release(lock).await;
    assert_eq!(
        (
            admin.username.as_str(),
            admin.already_existed,
            admin.from_env,
            admin.generated_password
        ),
        ("admin", false, true, None)
    );
    assert_eq!(
        store.get_setting("encryption_key").await.expect("read"),
        key
    );
    assert_eq!(store.list_all_accounts().await.expect("list"), accounts);

    // An init with another replication factor on the initialized catalog
    // gets no advice to change the live catalog's replication: it is
    // refused below as already initialized.
    let config = helpers::test_config();
    let other_rf = bootstrapper_with(
        &prefix,
        &config.username.clone().unwrap_or_default(),
        &config.password.clone().unwrap_or_default(),
        2,
        "datacenter1",
    )
    .await;
    other_rf
        .create_catalog_db()
        .await
        .expect("no replication error on an initialized catalog");

    // The init after that is refused.
    let last = bootstrapper(&prefix).await;
    let lock = migrations.lock(&target, TIMEOUT).await.expect("lock");
    let status = migrations
        .status_under_lock(&lock, &target)
        .await
        .expect("status");
    assert!(
        !finishes_a_stopped_init(&last, &status)
            .await
            .expect("decided")
    );
    let refused = run_with_status(&migrations, &status, &lock, "test", RunKind::Create)
        .await
        .expect_err("refused");
    migrations.release(lock).await;
    assert!(
        refused
            .to_string()
            .starts_with("the catalog is already initialized"),
        "{refused}"
    );
    drop(drops);
}

/// The stores that `CatalogMigrations::locked_stores` opens for the
/// encryption-key commands work while the lock is held, and refuse once it
/// is released.
#[tokio::test]
async fn the_stores_under_the_migration_lock_check_its_lease() {
    use extenddb_storage::secret_keys::SecretTable;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("locked");
    keyspace(&session, &format!("{prefix}_catalog")).await;
    helpers::migrate_catalog(session.clone(), &prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    let migrations = CassandraCatalogMigrations;
    let lock = migrations
        .lock(&target_of(&prefix), TIMEOUT)
        .await
        .expect("lock");
    let stores = migrations
        .locked_stores(&lock, None)
        .await
        .expect("the stores under the lock");
    stores
        .settings()
        .set_setting("row_under_lock", "value")
        .await
        .expect("write");
    assert_eq!(
        stores
            .settings()
            .get_setting("row_under_lock")
            .await
            .expect("read")
            .as_deref(),
        Some("value")
    );
    assert!(
        stores
            .settings()
            .replace_setting("row_under_lock", "value", "replaced")
            .await
            .expect("replace")
    );
    let page = stores
        .management()
        .read_secret_page(SecretTable::AccessKeys, None, 1000)
        .await
        .expect("page");
    assert!(page.rows.is_empty() && page.next.is_none());
    stores
        .management()
        .delete_setting("row_under_lock")
        .await
        .expect("delete");

    migrations.release(lock).await;
    assert!(stores.settings().get_setting("catalog_id").await.is_err());
}

/// The keyspaces of the cluster that start with `start`, sorted.
async fn keyspaces_starting_with(session: &CassandraSession, start: &str) -> Vec<String> {
    use cdrs_tokio::types::IntoRustByName;

    let mut found: Vec<String> = session
        .query("SELECT keyspace_name FROM system_schema.keyspaces")
        .await
        .expect("list keyspaces")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .iter()
        .filter_map(|row| {
            let name: Result<String, _> = row.get_r_by_name("keyspace_name");
            name.ok()
        })
        .filter(|name| name.starts_with(start))
        .collect();
    found.sort();
    found
}

/// #645: `destroy` dropped every keyspace that starts with `<prefix>_`,
/// including those of a second deployment whose prefix begins with the
/// first one's and a keyspace an operator made by hand. It drops the
/// deployment's catalog and its account keyspaces (a 12-digit account id)
/// and leaves the rest.
#[tokio::test]
async fn destroy_drops_only_the_keyspaces_of_the_deployment() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("destroy");
    let own = [
        format!("{prefix}_catalog"),
        format!("{prefix}_account_111122223333"),
    ];
    // Another deployment (prefix `<prefix>_test`), and keyspaces that the
    // deployment's `init` never creates.
    let others = [
        format!("{prefix}_reports"),
        format!("{prefix}_test_account_123456789012"),
        format!("{prefix}_test_catalog"),
        format!("{prefix}_account_12345"),
    ];
    let _cleanup =
        helpers::DropKeyspacesOnDrop(own.iter().chain(others.iter()).cloned().collect::<Vec<_>>());
    for name in own.iter().chain(others.iter()) {
        keyspace(&session, name).await;
    }

    bootstrapper(&prefix)
        .await
        .drop_databases("")
        .await
        .expect("destroy");

    let mut left: Vec<String> = others.to_vec();
    left.sort();
    assert_eq!(
        keyspaces_starting_with(&session, &format!("{prefix}_")).await,
        left,
        "destroy dropped {own:?} and left the other keyspaces"
    );
}

/// #645: `destroy` cut every trailing `_catalog` off the catalog keyspace
/// name to get the prefix, so a deployment whose prefix itself ends in
/// `_catalog` had its prefix shortened and dropped the keyspaces of every
/// deployment that starts with the shorter one. It uses the configured
/// prefix.
#[tokio::test]
async fn destroy_uses_the_configured_prefix_when_it_ends_in_catalog() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (short, _drops) = new_prefix("destroy2");
    let prefix = format!("{short}_catalog");
    let own = format!("{prefix}_catalog");
    // Starts with `<short>_`, the prefix the old code worked out, and not
    // with `<prefix>_`.
    let other = format!("{short}_widgets");
    let _cleanup = helpers::DropKeyspacesOnDrop(vec![own.clone(), other.clone()]);
    keyspace(&session, &own).await;
    keyspace(&session, &other).await;

    bootstrapper(&prefix)
        .await
        .drop_databases("")
        .await
        .expect("destroy");

    assert_eq!(
        keyspaces_starting_with(&session, &format!("{short}_")).await,
        vec![other],
        "destroy dropped {own} and left the other keyspace"
    );
}

/// Cassandra stores a keyspace name written without quotes in lower case, so
/// a prefix with an upper-case letter must name the lower-case keyspaces.
/// Before, `destroy` compared `P2M_..._catalog` with the stored
/// `p2m_..._catalog`, found nothing, and dropped nothing. The prefix comes
/// from `--keyspace-prefix` or from the config file, and the two are the
/// same prefix whatever their case.
#[tokio::test]
async fn an_upper_case_prefix_names_the_lower_case_keyspaces() {
    use extenddb_storage::bootstrapper::Bootstrapper;
    use extenddb_storage_cassandra::CassandraBootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let config = helpers::test_config();
    let contact_point = helpers::test_contact_point();
    let user = config.username.clone().unwrap_or_default();
    let password = config.password.clone().unwrap_or_default();
    let dir = tempfile::tempdir().expect("a temporary directory");

    let (prefix, _drops) = new_prefix("ucprefix");
    let upper = prefix.to_ascii_uppercase();
    assert_ne!(upper, prefix, "the test needs a prefix with letters");
    let own = [
        format!("{prefix}_catalog"),
        format!("{prefix}_account_111122223333"),
    ];
    let other = format!("{prefix}_reports");
    let _cleanup = helpers::DropKeyspacesOnDrop(
        own.iter()
            .cloned()
            .chain(std::iter::once(other.clone()))
            .collect(),
    );
    for name in own.iter().chain(std::iter::once(&other)) {
        keyspace(&session, name).await;
    }

    // The flag: `init` and `destroy` with no config file.
    let args: Vec<String> = [
        "--cassandra-contact-points",
        contact_point.as_str(),
        "--cassandra-user",
        user.as_str(),
        "--cassandra-pass",
        password.as_str(),
        "--keyspace-prefix",
        upper.as_str(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let missing = dir.path().join("no-such-file.toml");
    let from_flag = CassandraBootstrapper::from_config(missing.to_str().expect("utf-8"), &args)
        .await
        .unwrap_or_else(|e| panic!("from_config with an upper-case flag: {e:?}"));
    assert_eq!(from_flag.catalog_database_name(), own[0]);

    // A config file with the upper-case prefix, and the flag with the
    // lower-case one: the same prefix, so no conflict.
    let path = dir.path().join("extenddb.toml");
    std::fs::write(
        &path,
        format!(
            "[storage.cassandra]\n\
             contact_points = [\"{contact_point}\"]\n\
             keyspace_prefix = \"{upper}\"\n\
             replication_factor = 1\n\
             datacenter = \"datacenter1\"\n"
        ),
    )
    .expect("write the config file");
    let args: Vec<String> = [
        "--cassandra-user",
        user.as_str(),
        "--cassandra-pass",
        password.as_str(),
        "--keyspace-prefix",
        prefix.as_str(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let from_file = CassandraBootstrapper::from_config(path.to_str().expect("utf-8"), &args)
        .await
        .unwrap_or_else(|e| panic!("from_config with an upper-case config file: {e:?}"));
    assert_eq!(from_file.catalog_database_name(), own[0]);

    from_file.drop_databases("").await.expect("destroy");
    assert_eq!(
        keyspaces_starting_with(&session, &format!("{prefix}_")).await,
        vec![other],
        "destroy dropped {own:?} and left the other keyspace"
    );
}

/// #645: the workers (transaction recovery, GSI, TTL) run statements in each
/// keyspace of `list_account_keyspaces`. It lists the account keyspaces of
/// the deployment of the engine's prefix and not those of another deployment
/// whose prefix continues with `_account_`: `acme_account` beside `acme`.
#[tokio::test]
async fn the_workers_list_only_the_account_keyspaces_of_their_deployment() {
    use extenddb_storage_cassandra::engine::CassandraEngine;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("w");
    let own = format!("{prefix}_account_111122223333");
    let not_own = [
        // The catalog of this deployment.
        format!("{prefix}_catalog"),
        // The keyspaces of the deployment whose prefix is `<prefix>_account`.
        format!("{prefix}_account_catalog"),
        format!("{prefix}_account_account_123456789012"),
        // An account id that is not 12 digits.
        format!("{prefix}_account_12345"),
    ];
    let _cleanup = helpers::DropKeyspacesOnDrop(
        std::iter::once(own.clone())
            .chain(not_own.iter().cloned())
            .collect(),
    );
    for name in std::iter::once(&own).chain(not_own.iter()) {
        keyspace(&session, name).await;
    }

    let mut config = helpers::test_config();
    config.keyspace_prefix = prefix.clone();
    config.rebuild_cached_connection_string();
    let engine = CassandraEngine::new(&config, "us-east-1")
        .await
        .expect("an engine for the prefix");
    let listed = extenddb_storage_cassandra::workers::list_account_keyspaces_for_tests(&engine)
        .await
        .expect("list the account keyspaces");
    assert_eq!(listed, vec![own]);
}

/// `destroy` returns only when every node has applied its drops. `DROP
/// KEYSPACE` returns once the node that took it has applied it, so without
/// the wait a read of `system_schema` on another node can still list a keyspace
/// that was dropped (the `cassandra-two-nodes` job saw this). The test reads
/// `system_schema` through a session on each node, right after `destroy`.
/// With one node both sessions reach the same node, and the test checks that
/// `destroy` dropped the deployment's keyspaces and left the other.
#[tokio::test]
async fn destroy_is_applied_on_every_node_when_it_returns() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (first_node, second_node) = migrator_sessions().await;
    let (prefix, _drops) = new_prefix("onall");
    let own = [
        format!("{prefix}_catalog"),
        format!("{prefix}_account_111122223333"),
    ];
    let other = format!("{prefix}_reports");
    let _cleanup = helpers::DropKeyspacesOnDrop(
        own.iter()
            .cloned()
            .chain(std::iter::once(other.clone()))
            .collect(),
    );
    for name in own.iter().chain(std::iter::once(&other)) {
        keyspace(&session, name).await;
    }

    bootstrapper(&prefix)
        .await
        .drop_databases("")
        .await
        .expect("destroy");

    for (which, node) in [
        ("the first node", &first_node),
        ("the second node", &second_node),
    ] {
        assert_eq!(
            keyspaces_starting_with(node, &format!("{prefix}_")).await,
            vec![other.clone()],
            "{which} still lists a keyspace that destroy dropped"
        );
    }
}
