// SPDX-License-Identifier: Apache-2.0

//! The startup policy `serve` runs before it opens the catalog
//! (`[server] catalog_upgrade`, or `serve --migrate`), on released
//! catalogs: under `apply` a catalog behind the binary is migrated through
//! the lock `migrate --yes` takes, a current one is served with nothing
//! written, one that needs a person exits 5 with nothing written, a held
//! migration lock makes the server wait and then exit 6, and two servers
//! that wait for the lock together migrate once, and a server started after
//! the first registration registers.

mod migrations_support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use extenddb_storage::migrations::{
    CatalogStatus, MigrationError, MigrationId, Prepared, Startup, Target, exit, prepare_to_serve,
};
use extenddb_storage_mongodb::migrations::{MongoCatalogMigrations, Timing, register_and_check};
use migrations_support::{Deployment, fixture, server};

fn startup(apply: bool, lock_timeout: Duration) -> Startup<'static> {
    Startup {
        apply,
        creates_uninitialized: false,
        release: "1.0.0-test",
        lock_timeout,
        heartbeat: Startup::HEARTBEAT,
    }
}

/// The policy as `serve` runs it, through the backend's catalog migrations
/// on the deployment's databases.
async fn prepare(d: &Deployment, startup: &Startup<'_>) -> Result<Prepared, MigrationError> {
    let migrations = MongoCatalogMigrations::with_databases(&d.target.catalog, &d.target.data);
    let target = Target::at(&d.target.connection_string);
    prepare_to_serve(&migrations, &target, startup, &|_| {}).await
}

/// What a run could change: every document of every collection of both
/// databases.
async fn state(d: &Deployment) -> Vec<(String, Vec<Document>)> {
    let mut found = Vec::new();
    for db in [d.catalog(), d.data()] {
        for name in Deployment::collections(&db).await {
            let documents = Deployment::documents(&db, &name).await;
            found.push((format!("{}.{name}", db.name()), documents));
        }
    }
    found
}

/// The released catalog `name`, loaded into `d`, with every date a TTL
/// index covers moved to one day after now before it is inserted. The
/// fixtures' `stream_records` expired one day after they were dumped, and
/// MongoDB's TTL monitor, which runs every 60 s by default, would delete
/// them between two reads of [`state`] with nothing written. One day ahead
/// keeps every re-dated document live through the test under each TTL
/// index the catalogs carry, including those with an expiry of 0 s, whose
/// field is the expiry time itself.
async fn load(d: &Deployment, name: &str) {
    let mut fixture = fixture::read(name);
    let live = bson::DateTime::from_millis(bson::DateTime::now().timestamp_millis() + 86_400_000);
    for collection in fixture.databases.values_mut().flatten() {
        let fields: Vec<String> = collection
            .indexes
            .iter()
            .filter(|index| index.contains_key("expireAfterSeconds"))
            .filter_map(|index| index.get_document("key").ok()?.keys().next().cloned())
            .collect();
        for document in &mut collection.documents {
            for field in &fields {
                if matches!(document.get(field), Some(Bson::DateTime(_))) {
                    document.insert(field.clone(), live);
                }
            }
        }
    }
    fixture::load(d, &fixture).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_migrates_a_released_catalog_and_refuse_writes_nothing() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "start_apply").await;
    load(&d, "0.1.14").await;
    let before = state(&d).await;
    let err = prepare(&d, &startup(false, Duration::from_secs(10)))
        .await
        .expect_err("refused");
    assert_eq!(err.exit_code(), exit::PENDING, "{err:?}");
    assert!(state(&d).await == before, "refuse wrote to the catalog");

    let prepared = prepare(&d, &startup(true, Duration::from_secs(10)))
        .await
        .expect("applied");
    let report = prepared.run.expect("a run");
    assert_eq!(report.applied.len(), 14, "{report:?}");
    assert_eq!(
        d.status().await,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_on_a_current_catalog_writes_nothing() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "start_current").await;
    load(&d, "0.1.14").await;
    d.migrate().await.expect("migrate");
    let before = state(&d).await;
    let prepared = prepare(&d, &startup(true, Duration::from_secs(10)))
        .await
        .expect("served");
    assert_eq!(prepared, Prepared::default());
    assert!(
        state(&d).await == before,
        "a current catalog was written to"
    );
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn apply_on_a_catalog_that_needs_attention_exits_5_and_writes_nothing() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "start_attention").await;
    load(&d, "0.1.14").await;
    // An IAM user whose policy migration 2 cannot rewrite: both forms of
    // one tag key, with different values.
    let catalog = d.catalog();
    let account = catalog
        .collection::<Document>("accounts")
        .find_one(doc! {})
        .await
        .expect("read accounts")
        .expect("an account");
    let account = account
        .get_str("account_id")
        .or_else(|_| account.get_str("_id"))
        .expect("an account id")
        .to_owned();
    let now = bson::DateTime::now();
    catalog
        .collection::<Document>("iam_users")
        .insert_one(doc! {
            "account_id": &account,
            "user_name": "collider",
            "user_arn": format!("arn:aws:iam::{account}:user/collider"),
            "created_at": now,
        })
        .await
        .expect("a user");
    catalog
        .collection::<Document>("iam_policies")
        .insert_one(doc! {
            "account_id": &account,
            "principal_type": "user",
            "principal_name": "collider",
            "policy_name": "p",
            "policy_document": {
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Deny",
                    "Action": "dynamodb:*",
                    "Resource": "*",
                    "Condition": { "StringEquals": {
                        "aws:ResourceTag/env": "prod",
                        "dynamodb:ResourceTag/env": "dev",
                    } },
                }],
            },
            "created_at": now,
        })
        .await
        .expect("a colliding policy");
    assert!(
        matches!(d.status().await, CatalogStatus::NeedsAttention { .. }),
        "the policy does not collide"
    );
    let before = state(&d).await;
    let err = prepare(&d, &startup(true, Duration::from_secs(10)))
        .await
        .expect_err("refused");
    assert!(
        matches!(
            err,
            MigrationError::Status(CatalogStatus::NeedsAttention { .. })
        ),
        "{err:?}"
    );
    assert_eq!(err.exit_code(), exit::ATTENTION);
    assert!(
        state(&d).await == before,
        "a refused run wrote to the catalog"
    );
    d.drop_databases().await;
}

/// Another migration's lock, as its claim writes it: the server waits for
/// it up to the timeout, then exits 6 with the catalog unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn apply_waits_for_a_held_migration_lock_and_exits_6() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "start_locked").await;
    load(&d, "0.1.14").await;
    another_migrations_lock(&d).await;
    let before = state(&d).await;
    let started = Instant::now();
    let err = prepare(&d, &startup(true, Duration::from_secs(2)))
        .await
        .expect_err("locked");
    assert!(
        started.elapsed() >= Duration::from_millis(1800),
        "it waited {:?}",
        started.elapsed()
    );
    assert!(matches!(err, MigrationError::Locked(_)), "{err:?}");
    assert_eq!(err.exit_code(), exit::LOCKED);
    assert!(
        state(&d).await == before,
        "a server that waited wrote to the catalog"
    );
    d.drop_databases().await;
}

/// Another migration's lock document, as its claim writes it, for two
/// minutes.
async fn another_migrations_lock(d: &Deployment) {
    d.catalog()
        .collection::<Document>("settings")
        .insert_one(doc! {
            "_id": "migration_lock",
            "owner": "another",
            "expires_at": bson::DateTime::from_millis(
                bson::DateTime::now().timestamp_millis() + 120_000
            ),
        })
        .await
        .expect("another migration's lock");
}

/// Two servers under `apply` on a released catalog, both waiting for the
/// lock another migration holds, as two servers started together do after
/// their first status read, each registering as `serve` does when its run
/// returns: once the lock is free, one migrates the catalog, and the other
/// takes the lock after it, reads the status before it waits for running
/// servers, finds the catalog migrated, and releases the lock, well before
/// its lock timeout. A server started 2 s after the first
/// registration is not refused. Before that read, the waiter held the lock
/// while it waited for the registered server for its whole timeout, and a
/// server started meanwhile exited 6.
#[tokio::test(flavor = "multi_thread")]
async fn two_prepare_to_serve_runs_under_apply_migrate_once() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "start_two").await;
    fixture::load(&d, &fixture::read("0.1.12")).await;
    another_migrations_lock(&d).await;
    let migrations = MongoCatalogMigrations::with_databases(&d.target.catalog, &d.target.data);
    let target = Target::at(&d.target.connection_string);
    let waiting = AtomicUsize::new(0);
    let registered = AtomicUsize::new(0);
    let progress = |line: &str| {
        if line.starts_with("taking the migration lock") {
            waiting.fetch_add(1, Ordering::SeqCst);
        }
    };
    let apply = startup(true, Duration::from_secs(60));
    let (started, limit) = (Instant::now(), Duration::from_secs(90));
    let free = async {
        while waiting.load(Ordering::SeqCst) < 2 {
            assert!(started.elapsed() < limit, "a run did not wait");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        d.catalog()
            .collection::<Document>("settings")
            .delete_one(doc! { "_id": "migration_lock", "owner": "another" })
            .await
            .expect("the other migration releases its lock");
    };
    let serve = || async {
        let prepared = prepare_to_serve(&migrations, &target, &apply, &progress).await;
        let took = started.elapsed();
        let registration = register_and_check(&d.target, "1.0.0-test", Timing::PRODUCTION).await;
        if registration.is_ok() {
            registered.fetch_add(1, Ordering::SeqCst);
        }
        (prepared, took, registration)
    };
    let later = async {
        while registered.load(Ordering::SeqCst) < 1 {
            assert!(started.elapsed() < limit, "no server registered");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        register_and_check(&d.target, "1.0.0-test", Timing::PRODUCTION).await
    };
    let ((a, a_took, a_serves), (b, b_took, b_serves), (), later) =
        tokio::join!(serve(), serve(), free, later);
    let mut applied: Vec<usize> = [a.expect("first"), b.expect("second")]
        .iter()
        .map(|p| p.run.as_ref().map_or(0, |run| run.applied.len()))
        .collect();
    applied.sort_unstable();
    assert_eq!(
        applied,
        [0, 14],
        "one migrates, and the other applies nothing"
    );
    assert!(
        a_took.abs_diff(b_took) < Duration::from_secs(15),
        "the servers' runs returned after {a_took:?} and {b_took:?}"
    );
    let later = later.expect("a server started after the first registration");
    for registration in [a_serves, b_serves].into_iter().flatten() {
        registration.current().release().await;
    }
    later.current().release().await;
    assert_eq!(
        d.status().await,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    d.drop_databases().await;
}
