// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Runs stopped part way, as a migrator killed at that point stops, and the
//! run after each, which finishes with the definitions of a fresh install;
//! and migration 2's rewrite of a released catalog's policies, migration
//! 6's backfill of its restore registrations and migration 14's creation
//! times, each compared with a committed dump. Each test uses keyspaces of
//! its own prefix and drops them. Skipped without a node unless
//! `EXTENDDB_TEST_CASSANDRA=required`.
//!
//! With `EXTENDDB_BLESS_EXPECTED=1`, the migration 2, 6 and 14 tests write
//! `tests/fixtures/golden/0002_resource_tag_condition_keys.txt`,
//! `tests/fixtures/golden/0006_backup_catalog_index.txt` and
//! `tests/fixtures/golden/0014_principal_creation_seconds.txt` instead of
//! comparing.

#[path = "common/mod.rs"]
mod helpers;
mod migrations_support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use cdrs_tokio::types::IntoRustByName;
use extenddb_storage::management_store::{ManagementStore, SettingsStore};
use extenddb_storage::migrations::{CatalogStatus, MigrationId, Runner, StoreKind};
use extenddb_storage_cassandra::CassandraCatalogStore;
use extenddb_storage_cassandra::cassandra_util::CassandraSession;
use extenddb_storage_cassandra::migrations::{
    CassandraMigrations, LeaseTimes, MigrationLock, catalog_status, create_lock_table, postcheck,
    run_baseline_unrecorded, status_holding,
};
use migrations_support::{TIMEOUT, cql, keyspace, new_prefix, session};

const ACCOUNT: &str = "111111111111";

const TAGGED: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"dynamodb:*","Resource":"*","Condition":{"StringEquals":{"dynamodb:ResourceTag/env":"prod"}}}]}"#;

/// The catalog keyspace as `init` leaves it before it takes the lock: the
/// keyspace and its `settings` table.
async fn fresh_catalog(session: &Arc<CassandraSession>, prefix: &str) {
    let catalog = format!("{prefix}_catalog");
    keyspace(session, &catalog).await;
    create_lock_table(session, &catalog)
        .await
        .expect("the settings table");
}

/// A catalog as a release before 0.1.15 left it: the tables migration 1
/// converges and no ledger, `catalog_version` 0.0.4 and the resource-tag
/// marker, one account with its keyspace, and a policy holding a
/// `dynamodb:ResourceTag` key in each of the six places migration 2
/// rewrites: user, group and role inline policies, user and role
/// permissions boundaries, and a session policy.
async fn released_catalog(session: &Arc<CassandraSession>, prefix: &str) {
    let catalog = format!("{prefix}_catalog");
    let account = format!("{prefix}_account_{ACCOUNT}");
    for (name, kind) in [
        (&catalog, StoreKind::Catalog),
        (&account, StoreKind::Account),
    ] {
        keyspace(session, name).await;
        run_baseline_unrecorded(session, name, kind)
            .await
            .expect("the legacy tables");
    }
    for (key, value) in [
        ("catalog_version", "0.0.4"),
        ("resource_tag_migration", "applied"),
    ] {
        cql(
            session,
            &format!("INSERT INTO {catalog}.settings (key, value) VALUES ('{key}', '{value}')"),
        )
        .await;
    }
    cql(
        session,
        &format!(
            "INSERT INTO {catalog}.accounts (account_id, account_name, created_at) VALUES \
             ('{ACCOUNT}', 'one', toTimestamp(now()))"
        ),
    )
    .await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.to_owned());
    let tagged: serde_json::Value = serde_json::from_str(TAGGED).expect("json");
    store.create_user(ACCOUNT, "dev", None).await.expect("user");
    store.create_group(ACCOUNT, "devs").await.expect("group");
    store
        .create_role(ACCOUNT, "app", &serde_json::json!({}))
        .await
        .expect("role");
    for (principal_type, name, policy) in [
        ("user", "dev", "tagged-user"),
        ("group", "devs", "tagged-group"),
        ("role", "app", "tagged-role"),
    ] {
        store
            .put_policy(ACCOUNT, principal_type, name, policy, &tagged)
            .await
            .expect("policy");
    }
    store
        .set_user_boundary(ACCOUNT, "dev", &tagged)
        .await
        .expect("user boundary");
    store
        .set_role_boundary(ACCOUNT, "app", &tagged)
        .await
        .expect("role boundary");
    store
        .store_session(
            "token-1",
            "ASIAFIXTURE0001",
            &[0],
            ACCOUNT,
            "app",
            "session",
            &None,
            &Some(tagged),
            time::OffsetDateTime::now_utc() + time::Duration::days(1),
        )
        .await
        .expect("session");
}

/// Add `count` IAM users to [`ACCOUNT`] of the catalog of `prefix`, 32 at a
/// time, each with the self-service policy `create_user` gives a user and
/// one inline policy holding a `dynamodb:ResourceTag` key. The user row is a
/// plain insert of the columns `create_user` writes: `create_user` inserts it
/// with a lightweight transaction, and 32 of those at once on the account's
/// partition contend with each other, so on a loaded node some of them fail.
async fn add_tagged_users(store: &CassandraCatalogStore, prefix: &str, count: usize) {
    use futures::StreamExt;
    let tagged: serde_json::Value = serde_json::from_str(TAGGED).expect("json");
    let insert = format!(
        "INSERT INTO {prefix}_catalog.iam_users \
         (account_id, user_name, user_arn, password_hash, created_at) \
         VALUES (?, ?, ?, ?, toTimestamp(now()))"
    );
    futures::stream::iter(0..count)
        .map(|i| {
            let tagged = &tagged;
            let insert = &insert;
            async move {
                let name = format!("u{i:05}");
                let arn = format!("arn:aws:iam::{ACCOUNT}:user/{name}");
                store
                    .session()
                    .query_with_values(
                        insert,
                        cdrs_tokio::query_values!(
                            ACCOUNT,
                            name.as_str(),
                            arn.as_str(),
                            None::<&str>
                        ),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("user {name}: {e}"));
                let self_service = serde_json::json!({
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Allow",
                        "Action": [
                            "iam:CreateAccessKey",
                            "iam:DeleteAccessKey",
                            "iam:ListAccessKeys",
                            "iam:ChangePassword"
                        ],
                        "Resource": arn
                    }]
                });
                store
                    .put_policy(ACCOUNT, "user", &name, "SelfServicePolicy", &self_service)
                    .await
                    .expect("self-service policy");
                store
                    .put_policy(ACCOUNT, "user", &name, "tagged", tagged)
                    .await
                    .expect("policy");
            }
        })
        .buffer_unordered(32)
        .collect::<Vec<()>>()
        .await;
}

/// Take the migration lock and run the pending migrations, as `init` and
/// `migrate --yes` do, with the runner stopped before write `requests`
/// (`usize::MAX` for a run that is not stopped), then release the lock.
/// `catalog_only` leaves out the account keyspaces, and `through` stops
/// after that migration. Returns the run's error, if any, and how many
/// writes its budget had left. A killed holder's lock row stays until it
/// expires, which the lease test in tests/migrations.rs measures; here the
/// lock is released so the next run starts at once.
async fn run_stopped_after(
    session: &Arc<CassandraSession>,
    prefix: &str,
    requests: usize,
    catalog_only: bool,
    through: MigrationId,
) -> (Result<(), String>, usize) {
    let catalog = format!("{prefix}_catalog");
    let lock = MigrationLock::acquire(session.clone(), &catalog, LeaseTimes::DEFAULT, TIMEOUT)
        .await
        .expect("take the lock");
    let (result, left) = {
        let migrations = if catalog_only {
            CassandraMigrations::locked_catalog_only(&lock, prefix)
        } else {
            CassandraMigrations::locked(&lock, prefix)
        }
        .stop_after(requests);
        let result = Runner::new(&migrations, "test")
            .migrate_through(through)
            .await
            .map(drop)
            .map_err(|e| e.to_string());
        (result, migrations.requests_left().unwrap_or_default())
    };
    lock.release().await;
    (result, left)
}

/// The deployment is `Current` at the latest migration, its keyspaces hold
/// the definitions of a fresh install, the version row reads the latest
/// migration and the marker is gone; on a released catalog every policy
/// holds the `aws:ResourceTag` form and none the `dynamodb:` form.
async fn assert_finished(session: &Arc<CassandraSession>, prefix: &str, released: bool, at: &str) {
    assert_eq!(
        catalog_status(session.clone(), prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        },
        "{at}"
    );
    let mut keyspaces = vec![("catalog", format!("{prefix}_catalog"))];
    if released {
        keyspaces.push(("account", format!("{prefix}_account_{ACCOUNT}")));
    }
    for (dir, keyspace) in keyspaces {
        let actual = postcheck::describe(session, &keyspace)
            .await
            .expect("describe");
        let expected = migrations_support::expected_definitions(dir);
        assert_eq!(expected, actual, "{at}: {dir}");
    }
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.to_owned());
    assert_eq!(
        store.get_setting("catalog_version").await.expect("read"),
        Some(MigrationId::LATEST.number().to_string()),
        "{at}"
    );
    assert_eq!(
        store
            .get_setting("resource_tag_migration")
            .await
            .expect("read"),
        None,
        "{at}"
    );
    if released {
        let text = policies(&store).await;
        assert!(!text.contains("dynamodb:ResourceTag"), "{at}: {text}");
        assert_eq!(
            text.matches("aws:ResourceTag/env").count(),
            6,
            "{at}: {text}"
        );
    }
}

/// Every policy of the released catalog's account, one line each, in a
/// fixed order: inline policies by principal, the two boundaries, then the
/// session policies.
async fn policies(store: &CassandraCatalogStore) -> String {
    let mut lines = Vec::new();
    for (principal_type, name) in [("group", "devs"), ("role", "app"), ("user", "dev")] {
        let mut found = store
            .list_policies(ACCOUNT, principal_type, name)
            .await
            .expect("policies");
        found.sort_by(|a, b| a.0.cmp(&b.0));
        for (policy, document, _) in found {
            lines.push(format!("{principal_type}\t{name}\t{policy}\t{document}"));
        }
    }
    for (principal_type, boundary) in [
        (
            "role",
            store.get_role_boundary(ACCOUNT, "app").await.expect("role"),
        ),
        (
            "user",
            store.get_user_boundary(ACCOUNT, "dev").await.expect("user"),
        ),
    ] {
        let boundary = boundary.map(|b| b.to_string()).unwrap_or_default();
        lines.push(format!("{principal_type}\tboundary\t{boundary}"));
    }
    let mut sessions = store.list_session_policies().await.expect("sessions");
    sessions.sort_by(|a, b| a.session_token.cmp(&b.session_token));
    for s in sessions {
        lines.push(format!(
            "session\t{}\t{}\t{}",
            s.session_token, s.role_name, s.policy
        ));
    }
    lines.join("\n") + "\n"
}

/// Stop a run before each write in `budgets`, run again with no stop, and
/// check that the second run finished. Returns how many runs stopped.
async fn stop_and_rerun(
    session: &Arc<CassandraSession>,
    released: bool,
    budgets: &[usize],
) -> usize {
    let mut stopped = 0;
    for &requests in budgets {
        let (prefix, drops) = new_prefix("stopped");
        if released {
            released_catalog(session, &prefix).await;
        } else {
            fresh_catalog(session, &prefix).await;
        }
        let at = format!("stopped before write {}", requests + 1);
        let (first, _) =
            run_stopped_after(session, &prefix, requests, false, MigrationId::LATEST).await;
        let error = first.expect_err(&format!("{at}: the run is stopped"));
        stopped += 1;
        let (rerun, _) =
            run_stopped_after(session, &prefix, usize::MAX, false, MigrationId::LATEST).await;
        if let Err(e) = rerun {
            panic!("{at} ({error}): the next run: {e}");
        }
        assert_finished(session, &prefix, released, &at).await;
        drop(drops);
        helpers::flush_pending_drops(session).await;
    }
    stopped
}

#[tokio::test]
async fn a_fresh_install_stopped_between_two_statements_of_migration_1_finishes_on_the_next_run() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    assert_eq!(stop_and_rerun(&session, false, &[2]).await, 1);
}

#[tokio::test]
async fn an_upgrade_stopped_inside_migrations_1_and_2_finishes_on_the_next_run() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    // Count the writes of a run that is not stopped: through migration 1 in
    // the catalog keyspace alone, then in the account keyspace, then the
    // rest.
    let (prefix, drops) = new_prefix("counted");
    released_catalog(&session, &prefix).await;
    let mut sent = Vec::new();
    for (catalog_only, through) in [
        (true, MigrationId::Baseline),
        (false, MigrationId::Baseline),
        (false, MigrationId::LATEST),
    ] {
        let (done, left) =
            run_stopped_after(&session, &prefix, usize::MAX, catalog_only, through).await;
        done.expect("a run that is not stopped");
        sent.push(usize::MAX - left);
    }
    assert_finished(&session, &prefix, true, "not stopped").await;
    drop(drops);
    helpers::flush_pending_drops(&session).await;
    let catalog_1 = sent[0];
    let migration_1 = catalog_1 + sent[1];
    let all = migration_1 + sent[2];
    // Migration 2's body starts with one write and rewrites six policies.
    assert!(all >= migration_1 + 7, "{sent:?}");
    let budgets = [
        // Between two statements of migration 1's catalog file.
        2,
        // Before migration 1's ledger row in the catalog keyspace, which is
        // written in one batch with the version row: as two writes, a stop
        // between them left the row beside the dotted version row of 0.1.14
        // or earlier, and the next run refused the catalog as one an older
        // release wrote to.
        catalog_1 - 1,
        // Between two statements of migration 1's account file.
        catalog_1 + 2,
        // Inside migration 2, after its first policy rewrite.
        migration_1 + 2,
        // Before the last write of the run.
        all - 1,
    ];
    assert_eq!(
        stop_and_rerun(&session, true, &budgets).await,
        budgets.len()
    );
}

#[tokio::test]
async fn migration_2_rewrites_a_released_catalogs_policies_in_every_place() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("m2");
    released_catalog(&session, &prefix).await;
    let (done, _) =
        run_stopped_after(&session, &prefix, usize::MAX, false, MigrationId::LATEST).await;
    done.expect("migrate");
    assert_finished(&session, &prefix, true, "migrated").await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    let mut text = policies(&store).await;
    let rows = session
        .query(format!(
            "SELECT notes FROM {prefix}_catalog.extenddb_migrations WHERE id = 2"
        ))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    let notes: String = rows
        .first()
        .expect("migration 2's row")
        .get_r_by_name("notes")
        .expect("notes");
    assert_eq!(notes.lines().count(), 6, "{notes}");
    text.push_str("-- notes\n");
    text.push_str(&notes);
    text.push('\n');
    let path = format!(
        "{}/tests/fixtures/golden/0002_resource_tag_condition_keys.txt",
        env!("CARGO_MANIFEST_DIR")
    );
    if std::env::var("EXTENDDB_BLESS_EXPECTED").as_deref() == Ok("1") {
        std::fs::create_dir_all(std::path::Path::new(&path).parent().expect("dir"))
            .expect("golden dir");
        std::fs::write(&path, &text).expect("write golden");
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        expected, text,
        "differs from {path}; regenerate with EXTENDDB_BLESS_EXPECTED=1"
    );
}

/// Migration 6 on a released catalog holding two restore registrations: one
/// whose table is ACTIVE (a finished restore) and one whose table is CREATING
/// (a restore the stop interrupted). The job record is backfilled, the
/// finished one DONE and completed at the table's creation, the interrupted
/// one RUNNING with the epoch heartbeat and generation 0; the catalog id is
/// written once; and a reconverge, which runs the body again, changes
/// nothing.
#[tokio::test]
async fn migration_6_backfills_a_released_catalogs_restore_registrations() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("m6");
    released_catalog(&session, &prefix).await;
    let catalog = format!("{prefix}_catalog");
    for (name, id, status) in [
        (
            "cu_orders",
            "0b7c2f5e-3d1a-4e8b-9c6f-1a2b3c4d5e6f",
            "ACTIVE",
        ),
        (
            "interrupted",
            "4e1c0d2b-7a9f-4c3e-8b6d-2f5a1c9e7d30",
            "CREATING",
        ),
    ] {
        cql(
            &session,
            &format!(
                "INSERT INTO {catalog}.tables (account_id, table_name, table_id, table_status, \
                 created_at, restore_source_backup_arn, restore_source_table_arn, \
                 restore_date_time) VALUES ('{ACCOUNT}', '{name}', '{id}', '{status}', \
                 1700000000000, \
                 'arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/src/backup/01700000000000-0000000a', \
                 'arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/src', 1700000000000)"
            ),
        )
        .await;
    }
    let (done, _) =
        run_stopped_after(&session, &prefix, usize::MAX, false, MigrationId::LATEST).await;
    done.expect("migrate");
    assert_finished(&session, &prefix, true, "migrated").await;
    let registrations = || async {
        let mut text = String::from(
            "-- table_name, table_status, restore_status, restore_kind, \
             restore_owner_generation, restore_heartbeat_at, restore_store_kind, \
             restore_completed_at = created_at\n",
        );
        let rows = session
            .query(format!(
                "SELECT table_name, table_status, created_at, restore_status, restore_kind, \
                 restore_owner_generation, restore_heartbeat_at, restore_store_kind, \
                 restore_completed_at FROM {catalog}.tables"
            ))
            .await
            .expect("read")
            .response_body()
            .expect("body")
            .into_rows()
            .unwrap_or_default();
        let mut lines: Vec<String> = rows
            .iter()
            .map(|row| {
                let text = |name: &str| -> String {
                    let value: Option<String> = row.get_by_name(name).expect(name);
                    value.unwrap_or_else(|| "null".to_owned())
                };
                let number = |name: &str| -> String {
                    let value: Option<i64> = row.get_by_name(name).expect(name);
                    value.map_or_else(|| "null".to_owned(), |v| v.to_string())
                };
                let created: Option<i64> = row.get_by_name("created_at").expect("created_at");
                let completed: Option<i64> =
                    row.get_by_name("restore_completed_at").expect("completed");
                let completed_at_creation = match completed {
                    None => "null".to_owned(),
                    Some(at) => (Some(at) == created).to_string(),
                };
                [
                    text("table_name"),
                    text("table_status"),
                    text("restore_status"),
                    text("restore_kind"),
                    number("restore_owner_generation"),
                    number("restore_heartbeat_at"),
                    text("restore_store_kind"),
                    completed_at_creation,
                ]
                .join("\t")
            })
            .collect();
        lines.sort();
        for line in lines {
            text.push_str(&line);
            text.push('\n');
        }
        text
    };
    let mut text = registrations().await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    let catalog_id = store
        .get_setting("catalog_id")
        .await
        .expect("read")
        .expect("a catalog id");
    assert!(uuid::Uuid::parse_str(&catalog_id).is_ok(), "{catalog_id}");
    let rows = session
        .query(format!(
            "SELECT notes FROM {catalog}.extenddb_migrations WHERE id = 6"
        ))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    let notes: String = rows
        .first()
        .expect("migration 6's row")
        .get_r_by_name("notes")
        .expect("notes");
    text.push_str("-- notes\n");
    text.push_str(&notes);
    text.push('\n');
    let path = format!(
        "{}/tests/fixtures/golden/0006_backup_catalog_index.txt",
        env!("CARGO_MANIFEST_DIR")
    );
    if std::env::var("EXTENDDB_BLESS_EXPECTED").as_deref() == Ok("1") {
        std::fs::write(&path, &text).expect("write golden");
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        expected, text,
        "differs from {path}; regenerate with EXTENDDB_BLESS_EXPECTED=1"
    );

    // A reconverge runs the body again and changes nothing.
    let before = registrations().await;
    let lock = MigrationLock::acquire(session.clone(), &catalog, LeaseTimes::DEFAULT, TIMEOUT)
        .await
        .expect("take the lock");
    let reconverged = {
        let migrations = CassandraMigrations::locked(&lock, &prefix);
        Runner::new(&migrations, "test").reconverge().await
    };
    lock.release().await;
    let reconverged = reconverged.expect("reconverge");
    assert!(
        reconverged.applied.iter().any(
            |step| step.id == MigrationId::BackupCatalogIndex.number() && step.notes.is_empty()
        ),
        "{reconverged:?}"
    );
    assert_eq!(registrations().await, before);
    assert_eq!(
        store.get_setting("catalog_id").await.expect("read"),
        Some(catalog_id),
        "the catalog id is kept"
    );
}

/// Migration 14 on a catalog at migration 13 holding a user and a role whose
/// creation times have a millisecond, and a user and a role whose creation
/// times are whole seconds, as an earlier release stored them. The migration
/// sets each time to the whole second that release read, so each principal
/// keeps the `aws:userid` that release derived. Run again over the times as
/// that release stored them, a run stopped after its first write and the run
/// after it give the same times, and a run over the migrated times writes
/// nothing.
#[tokio::test]
async fn migration_14_keeps_the_aws_userid_of_each_user_and_role() {
    use extenddb_auth::policy::principal_id::{role_unique_id, user_unique_id};
    use extenddb_storage::authorization_store::AuthorizationStore;
    use time::format_description::well_known::Rfc3339;

    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("m14");
    fresh_catalog(&session, &prefix).await;
    let (done, _) = run_stopped_after(
        &session,
        &prefix,
        usize::MAX,
        true,
        MigrationId::EscapeControlChars,
    )
    .await;
    done.expect("migrate through migration 13");
    let catalog = format!("{prefix}_catalog");
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    // Kind, name and creation time in milliseconds. The tables are
    // iam_users and iam_roles, keyed by user_name and role_name.
    let principals = [
        ("user", "with-millis", 1_765_316_646_123_i64),
        ("user", "whole", 1_765_316_646_000),
        ("role", "with-millis", 1_765_316_646_999),
        ("role", "whole", 1_765_316_647_000),
    ];
    let store_as_earlier_release = || {
        let (session, catalog) = (&session, &catalog);
        async move {
            for (kind, name, millis) in principals {
                cql(
                    session,
                    &format!(
                        "INSERT INTO {catalog}.iam_{kind}s (account_id, {kind}_name, \
                         created_at) VALUES ('{ACCOUNT}', '{name}', {millis})"
                    ),
                )
                .await;
            }
        }
    };
    let rows_of = |query: String| {
        let session = &session;
        async move {
            session
                .query(query)
                .await
                .expect("read")
                .response_body()
                .expect("body")
                .into_rows()
                .unwrap_or_default()
        }
    };
    let stored = |kind: &str, name: &str| {
        let rows = rows_of(format!(
            "SELECT created_at FROM {catalog}.iam_{kind}s WHERE account_id = '{ACCOUNT}' AND \
             {kind}_name = '{name}'"
        ));
        async move {
            let millis: i64 = rows
                .await
                .first()
                .expect("the row")
                .get_r_by_name("created_at")
                .expect("created_at");
            millis
        }
    };
    let notes = || {
        let rows = rows_of(format!(
            "SELECT notes FROM {catalog}.extenddb_migrations WHERE id = 14"
        ));
        async move {
            let notes: Option<String> = rows
                .await
                .first()
                .expect("migration 14's row")
                .get_by_name("notes")
                .expect("notes");
            notes.unwrap_or_default()
        }
    };
    // Each principal's creation time as the store reads it, one line each,
    // once it is checked to give the aws:userid the earlier release derived
    // from the whole second.
    let read_back = || {
        let store = &store;
        async move {
            let mut text = String::new();
            for (kind, name, millis) in principals {
                let earlier = time::OffsetDateTime::from_unix_timestamp(millis / 1000)
                    .expect("a time")
                    .format(&Rfc3339)
                    .expect("RFC 3339");
                let (read, id): (_, fn(&str, &str, &str) -> String) = if kind == "user" {
                    (
                        store.fetch_user_created_at(ACCOUNT, name).await,
                        user_unique_id,
                    )
                } else {
                    (
                        store.fetch_role_created_at(ACCOUNT, name).await,
                        role_unique_id,
                    )
                };
                let read = read.expect("read").expect("a creation time");
                assert_eq!(
                    id(ACCOUNT, name, &read),
                    id(ACCOUNT, name, &earlier),
                    "{kind} {name}: read {read}, an earlier release read {earlier}"
                );
                text.push_str(&format!("{kind}\t{name}\t{millis}\t{read}\n"));
            }
            text
        }
    };
    // Delete migration 14's ledger row, so that the next run applies it again.
    let forget = || {
        let (session, catalog, prefix) = (&session, &catalog, &prefix);
        async move {
            let lock =
                MigrationLock::acquire(session.clone(), catalog, LeaseTimes::DEFAULT, TIMEOUT)
                    .await
                    .expect("take the lock");
            let forgot = {
                let migrations = CassandraMigrations::locked_catalog_only(&lock, prefix);
                Runner::new(&migrations, "test")
                    .with_released_through(0)
                    .forget(MigrationId::PrincipalCreationSeconds.number())
                    .await
            };
            lock.release().await;
            forgot.expect("forget migration 14");
        }
    };

    store_as_earlier_release().await;
    let (done, _) =
        run_stopped_after(&session, &prefix, usize::MAX, true, MigrationId::LATEST).await;
    done.expect("migration 14");
    let read = read_back().await;
    let text = format!(
        "-- kind, name, created_at stored by an earlier release, created_at read after \
         migration 14\n{read}-- notes\n{}\n",
        notes().await
    );
    let path = format!(
        "{}/tests/fixtures/golden/0014_principal_creation_seconds.txt",
        env!("CARGO_MANIFEST_DIR")
    );
    if std::env::var("EXTENDDB_BLESS_EXPECTED").as_deref() == Ok("1") {
        std::fs::write(&path, &text).expect("write golden");
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        expected, text,
        "differs from {path}; regenerate with EXTENDDB_BLESS_EXPECTED=1"
    );

    // The budget covers the check before the body and the user's write, so
    // the run stops before the role's.
    forget().await;
    store_as_earlier_release().await;
    let (first, _) = run_stopped_after(&session, &prefix, 2, true, MigrationId::LATEST).await;
    first.expect_err("the run is stopped");
    assert_eq!(stored("user", "with-millis").await, 1_765_316_646_000);
    assert_eq!(stored("role", "with-millis").await, 1_765_316_646_999);
    let (rerun, _) =
        run_stopped_after(&session, &prefix, usize::MAX, true, MigrationId::LATEST).await;
    rerun.expect("the run after the stopped one");
    assert_eq!(read_back().await, read);

    forget().await;
    let (again, _) =
        run_stopped_after(&session, &prefix, usize::MAX, true, MigrationId::LATEST).await;
    again.expect("a run over the migrated times");
    assert_eq!(notes().await, "", "a run over the migrated times writes");
    assert_eq!(read_back().await, read);
}

/// Migration 2's ledger row names every policy it rewrote, so on a catalog
/// with many tagged policies the row's notes pass the node's
/// `batch_size_fail_threshold` (50 KB by default), and the row has to be
/// written on its own, not in a batch with the version row. 800 users with
/// one tagged policy each give notes of about 60 KB.
#[tokio::test]
async fn migration_2_records_its_row_when_it_rewrote_many_policies() {
    if helpers::skip_without_cassandra() {
        return;
    }
    const USERS: usize = 800;
    let session = session().await;
    let (prefix, _drops) = new_prefix("m2many");
    released_catalog(&session, &prefix).await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    add_tagged_users(&store, &prefix, USERS).await;
    let (done, _) =
        run_stopped_after(&session, &prefix, usize::MAX, false, MigrationId::LATEST).await;
    done.expect("migrate records migration 2 over many policies");
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    let rows = session
        .query(format!(
            "SELECT notes FROM {prefix}_catalog.extenddb_migrations WHERE id = 2"
        ))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    let notes: String = rows
        .first()
        .expect("migration 2's row")
        .get_r_by_name("notes")
        .expect("notes");
    assert_eq!(notes.lines().count(), 6 + USERS, "{}", notes.len());
    assert!(notes.len() > 50 * 1024, "{} bytes", notes.len());
    let text = policies(&store).await;
    assert!(!text.contains("dynamodb:ResourceTag"));
}

/// `migrate --yes` and `--forget` read the status under the lock before they
/// act, and on a catalog behind migration 2 that status runs migration 2's
/// `detect` over every principal. Read as the holder, each of its requests
/// is progress, so a read longer than the stall leaves the renewal going and
/// the lock is still held one deadline window later. A read that records
/// nothing stops the renewal at the stall, and the deadline after the last
/// renewal passes inside that window.
#[tokio::test]
async fn the_status_read_under_the_lock_keeps_it_through_a_long_scan() {
    if helpers::skip_without_cassandra() {
        return;
    }
    const USERS: usize = 4000;
    let session = session().await;
    let (prefix, _drops) = new_prefix("m2status");
    released_catalog(&session, &prefix).await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    add_tagged_users(&store, &prefix, USERS).await;
    let times = LeaseTimes {
        ttl: Duration::from_secs(6),
        renew_every: Duration::from_millis(300),
        margin: Duration::from_millis(2500),
        stall: Duration::from_millis(1500),
    };
    let catalog = format!("{prefix}_catalog");
    let lock = MigrationLock::acquire(session.clone(), &catalog, times, TIMEOUT)
        .await
        .expect("take the lock");
    let started = Instant::now();
    let status = status_holding(&lock, &prefix).await;
    let took = started.elapsed();
    let window = times.ttl - times.margin + times.renew_every;
    let held = Instant::now();
    while held.elapsed() < window {
        lock.progress();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let kept = lock.check();
    lock.release().await;
    assert!(
        matches!(status, Ok(CatalogStatus::Behind { .. })),
        "{status:?}"
    );
    // A read shorter than this keeps the lock without the progress it
    // records: the renewal only stops at a tick after the stall.
    assert!(
        took > times.stall + times.renew_every,
        "the status read took {took:?}"
    );
    kept.expect("the status read kept the lock");
}

/// Both forms on one key with different values, which migration 2 refuses.
const COLLIDING: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"dynamodb:*","Resource":"*","Condition":{"StringEquals":{"dynamodb:ResourceTag/env":"prod","aws:ResourceTag/env":"dev"}}}]}"#;

/// From 0.1.15 on a `dynamodb:ResourceTag` key written through the API has no
/// effect, as on the service. Migration 2 is not convergent, so a reconverge
/// leaves the policies written after it, in each place a policy is stored,
/// with the text they were written with, one that names both forms of a key
/// included, and names migration 2 as skipped.
#[tokio::test]
async fn a_reconverge_leaves_policies_written_after_migration_2_as_they_are() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("m2rc");
    released_catalog(&session, &prefix).await;
    let (done, _) =
        run_stopped_after(&session, &prefix, usize::MAX, false, MigrationId::LATEST).await;
    done.expect("migrate");
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    let tagged: serde_json::Value = serde_json::from_str(TAGGED).expect("json");
    let colliding: serde_json::Value = serde_json::from_str(COLLIDING).expect("json");
    for (principal_type, name, policy) in [
        ("user", "dev", "tagged-user"),
        ("group", "devs", "tagged-group"),
        ("role", "app", "tagged-role"),
    ] {
        store
            .put_policy(ACCOUNT, principal_type, name, policy, &tagged)
            .await
            .expect("policy");
    }
    store
        .put_policy(ACCOUNT, "user", "dev", "both-forms", &colliding)
        .await
        .expect("policy");
    store
        .set_user_boundary(ACCOUNT, "dev", &tagged)
        .await
        .expect("user boundary");
    store
        .set_role_boundary(ACCOUNT, "app", &tagged)
        .await
        .expect("role boundary");
    let before = policies(&store).await;
    assert_eq!(
        before.matches("dynamodb:ResourceTag/env").count(),
        6,
        "{before}"
    );
    // What a release before 0.1.15 leaves when it writes to a migrated catalog.
    cql(
        &session,
        &format!(
            "INSERT INTO {prefix}_catalog.settings (key, value) VALUES \
             ('resource_tag_migration', 'applied')"
        ),
    )
    .await;
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status")
            .label(),
        "WrittenByOlderRelease"
    );

    let catalog = format!("{prefix}_catalog");
    let lock = MigrationLock::acquire(session.clone(), &catalog, LeaseTimes::DEFAULT, TIMEOUT)
        .await
        .expect("take the lock");
    let report = {
        let migrations = CassandraMigrations::locked(&lock, &prefix);
        Runner::new(&migrations, "test").reconverge().await
    };
    lock.release().await;
    let report = report.expect("reconverge");
    assert!(report.applied.iter().all(|step| step.id != 2), "{report:?}");
    assert!(
        report
            .notes
            .iter()
            .any(|n| n.starts_with("Skipped 2 resource_tag_condition_keys:")),
        "{report:?}"
    );
    assert_eq!(
        catalog_status(session.clone(), &prefix)
            .await
            .expect("status"),
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    assert_eq!(policies(&store).await, before);
}

/// A stored document that does not decode is named, with its account,
/// principal, policy and decode error, as an item a person must fix: the
/// status `migrate --yes` reads under the lock is NeedsAttention. The
/// principal's other policies and its boundary are still read, and the
/// rewrite rewrites them.
#[tokio::test]
async fn an_undecodable_policy_is_named_and_the_others_are_rewritten() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("m2bad");
    released_catalog(&session, &prefix).await;
    let store = CassandraCatalogStore::catalog_only(session.clone(), prefix.clone());
    let tagged: serde_json::Value = serde_json::from_str(TAGGED).expect("json");
    store
        .create_user(ACCOUNT, "carol", None)
        .await
        .expect("user");
    for name in ["a_broken", "b_tagged"] {
        store
            .put_policy(ACCOUNT, "user", "carol", name, &tagged)
            .await
            .expect("policy");
    }
    store
        .set_user_boundary(ACCOUNT, "carol", &tagged)
        .await
        .expect("boundary");
    cql(
        &session,
        &format!(
            "UPDATE {prefix}_catalog.iam_policies SET policy_document = '{{not json' WHERE \
             account_id = '{ACCOUNT}' AND principal_type = 'user' AND principal_name = 'carol' \
             AND policy_name = 'a_broken'"
        ),
    )
    .await;

    let catalog = format!("{prefix}_catalog");
    let lock = MigrationLock::acquire(session.clone(), &catalog, LeaseTimes::DEFAULT, TIMEOUT)
        .await
        .expect("take the lock");
    let status = status_holding(&lock, &prefix).await;
    lock.release().await;
    let Ok(CatalogStatus::NeedsAttention { items }) = &status else {
        panic!("expected NeedsAttention: {status:?}");
    };
    assert!(
        items.iter().any(|i| i.contains(&format!(
            "account {ACCOUNT} user/carol policy a_broken has a stored document that cannot \
             be decoded"
        )) && i.contains("line 1")),
        "{items:?}"
    );

    let report =
        extenddb_storage::policy_migration::migrate_resource_tag_condition_keys(&store, true).await;
    assert_eq!(report.errors, 0, "{:?}", report.failures);
    assert_eq!(report.unreadable.len(), 1, "{report:?}");
    let carol: Vec<&str> = report
        .rewritten
        .iter()
        .filter(|r| r.principal == "user/carol")
        .map(|r| r.policy_name.as_str())
        .collect();
    assert_eq!(carol, ["b_tagged", "<permissions-boundary>"]);
}
