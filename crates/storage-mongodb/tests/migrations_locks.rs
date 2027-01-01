// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The MongoDB migration lock and serving registration: two migrators, the
//! lease and its deadline, a hung holder, and servers beside migrations.

mod migrations_support;

use std::time::{Duration, Instant};

use bson::{Document, doc};
use extenddb_storage::hooks::ServingRegistrar;
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, MigrationError, MigrationId, Runner, Target,
};
use extenddb_storage_mongodb::migrations::{
    MigrationLock, MongoCatalogMigrations, MongoMigrations, ServingRegistration, Timing, lock,
    migrate_holding, register_and_check, register_and_check_as,
};
use migrations_support::proxy::PausingProxy;
use migrations_support::{Deployment, fixture, server};
use mongodb::options::ReadConcern;

/// A lease of 10 s renewed every 1 s, acted on for 9 s after a renewal and
/// renewed for 60 s without progress, and registrations of 6 s that a server
/// gives up on 4 s after its last renewal.
///
/// A renewal goes out 1 s after the previous answer, so two answers in a row
/// (the claim and the first renewal, or two renewals) have 8 s before the
/// holder stops. On a host with a load average of 13 to 26, MongoDB took up
/// to 1.3 s to answer a renewal. Nearly all of a renewal's time was the wait
/// for write concern majority. A claim that created the `settings`
/// collection took up to 4.3 s, in a run with three busy loops on the test
/// process's CPU. A lease of 4 s acted on for 2.4 s gave the two answers
/// 1.4 s and failed there (#2615). The holder of the three-lease test makes
/// no progress for 30 s, so the idle limit is longer than that.
///
/// The margin of 1 s breaks the rule of the lock module that the margin is
/// longer than a request may take, which is 10 s (`REQUEST_TIMEOUT`): a
/// request sent just before the deadline can still run when the lease ends.
/// No test here depends on that rule.
const SHORT: Timing = Timing {
    lease: Duration::from_secs(10),
    renew_every: Duration::from_secs(1),
    margin: Duration::from_secs(1),
    idle_limit: Duration::from_secs(60),
    registration: Duration::from_secs(6),
    registration_deadline: Duration::from_secs(4),
    registration_renew_every: Duration::from_secs(1),
    registration_retry_every: Duration::from_millis(100),
    retry_every: Duration::from_millis(100),
};

/// A deployment whose catalog has the `settings` collection, for the tests
/// that hold the lock under `SHORT`. With mongod at 40 write IOPS, a claim
/// that created the collection took up to 6.5 s of the 8 s that two answers
/// in a row have.
async fn with_settings(uri: &str, tag: &str) -> Deployment {
    let d = Deployment::new(uri, tag).await;
    d.catalog()
        .create_collection("settings")
        .await
        .expect("create settings");
    d
}

/// Runs `work` and reads the lock document before it starts, every 100 ms
/// while it runs, and after it returns. The reads use read concern majority,
/// so a write shows once it is committed, which is when MongoDB can answer
/// it. Gives the output of `work` and each value of `expires_at` that a read
/// found, in order, with the server's clock at the first read that found it,
/// both in milliseconds. A value that the next write replaced before a read
/// found it is not in the list.
async fn lock_expiries<T>(d: &Deployment, work: impl Future<Output = T>) -> (T, Vec<(i64, i64)>) {
    let settings = d.catalog().collection::<Document>("settings");
    let mut values = Vec::new();
    read_expiry(&settings, &mut values).await;
    let mut work = std::pin::pin!(work);
    let output = loop {
        tokio::select! {
            output = &mut work => break output,
            () = async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                read_expiry(&settings, &mut values).await;
            } => {}
        }
    };
    read_expiry(&settings, &mut values).await;
    (output, values)
}

/// Adds the lock document's `expires_at` and the server's clock to `values`,
/// unless `expires_at` is the last value there.
async fn read_expiry(settings: &mongodb::Collection<Document>, values: &mut Vec<(i64, i64)>) {
    let lock = settings
        .find_one(doc! { "_id": "migration_lock" })
        .projection(doc! { "expires_at": 1, "now": "$$NOW" })
        .read_concern(ReadConcern::majority())
        .await
        .expect("read the lock");
    if let Some(l) = lock
        && let (Ok(at), Ok(now)) = (l.get_datetime("expires_at"), l.get_datetime("now"))
        && values
            .last()
            .is_none_or(|&(last, _)| last != at.timestamp_millis())
    {
        values.push((at.timestamp_millis(), now.timestamp_millis()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn two_migrators_started_together_apply_once_and_the_other_finds_nothing() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "two").await;
    fixture::load(&d, &fixture::read("0.1.12")).await;
    let run = |target| async move {
        let (held, target) = lock(&target, false, Duration::from_secs(60), Timing::PRODUCTION)
            .await
            .expect("lock");
        let report = migrate_holding(&target, "test", &held)
            .await
            .expect("migrate");
        held.release().await;
        report
    };
    let (a, b) = tokio::join!(run(d.target.clone()), run(d.target.clone()));
    let mut applied = [a.applied.len(), b.applied.len()];
    applied.sort_unstable();
    assert_eq!(
        applied,
        [0, 16],
        "one applies every step and the other finds nothing"
    );
    assert_eq!(
        d.status().await,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_holder_renews_for_three_leases_and_a_killed_one_is_replaced_when_its_lease_ends() {
    let Some(uri) = server() else { return };
    let d = with_settings(&uri, "lease").await;
    let holder = MigrationLock::acquire(&d.target, Duration::from_secs(5), SHORT)
        .await
        .expect("lock");
    let started = Instant::now();
    let (refused, expiries) = lock_expiries(
        &d,
        MigrationLock::acquire(&d.target, SHORT.lease * 3, SHORT),
    )
    .await;
    let refused = refused.err().expect("refused for three leases");
    assert!(matches!(refused, MigrationError::Locked(_)), "{refused}");
    assert!(started.elapsed() >= SHORT.lease * 3);
    holder.check().expect("the holder still holds it");
    let ms = |t: Duration| i64::try_from(t.as_millis()).expect("milliseconds");
    let lease = ms(SHORT.lease);
    // A claim or renewal sets `expires_at` to the server's clock plus the
    // lease, so no read finds more than a lease left.
    let left: Vec<i64> = expiries.iter().map(|&(at, now)| at - now).collect();
    assert!(
        left.iter().all(|&l| l <= lease),
        "reads found {left:?} ms left"
    );
    // The holder sends a renewal `renew_every` after the answer to its claim
    // or its last renewal, and MongoDB answers a write once it is committed.
    // So from the first read that finds a value to the server's clock at the
    // next write (its `expires_at` less the lease), the time is the renewal
    // task's wait plus the trips of that answer and of the next request, less
    // the read's delay after the commit. The time MongoDB takes to commit,
    // which was seconds at 40 write IOPS, is not in it. A value that no read
    // found makes one wait longer by a commit and a wait. Production's holder
    // acts for 35 s after a renewal and renews every 15 s, so a mean wait
    // longer than 35/15 of `renew_every` has at least one wait in it that
    // loses the lock there.
    let waits: Vec<i64> = expiries
        .windows(2)
        .map(|w| w[1].0 - lease - w[0].1)
        .collect();
    let count = i64::try_from(waits.len()).expect("count");
    assert!(
        count > 0 && waits.iter().sum::<i64>() / count < ms(SHORT.renew_every * 35 / 15),
        "renewals after waits of {waits:?} ms"
    );
    holder.abandon();
    // The next holder renews after a minute, so the last read finds its claim.
    let timing = Timing {
        renew_every: Duration::from_secs(60),
        ..SHORT
    };
    let (next, killed) = lock_expiries(
        &d,
        MigrationLock::acquire(&d.target, SHORT.lease * 2, timing),
    )
    .await;
    let next = next.expect("acquired");
    let (&(claimed, _), before) = killed.split_last().expect("read");
    // The first read comes after the kill, and only a renewal that was sent
    // before the kill can still change the value before the claim.
    assert!(
        before.len() <= 2,
        "`expires_at` changed {} times after the kill",
        before.len() - 1
    );
    // A claim takes the lock only when the document's `expires_at` has
    // passed by the server's clock, and sets it to that clock plus the lease.
    let ended = before.last().expect("a read before the claim").0;
    assert!(
        claimed - lease >= ended,
        "claimed {} ms before the killed holder's lease ended",
        ended - (claimed - lease)
    );
    next.release().await;
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_holder_past_its_deadline_sends_nothing_and_records_nothing() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "deadline").await;
    // No renewal before the deadline: 9 s after the claim.
    let timing = Timing {
        renew_every: Duration::from_secs(60),
        ..SHORT
    };
    let held = MigrationLock::acquire(&d.target, Duration::from_secs(5), timing)
        .await
        .expect("lock");
    let deadline = timing.lease.saturating_sub(timing.margin);
    tokio::time::sleep(deadline + Duration::from_millis(200)).await;
    let migrations = MongoMigrations::open(&d.target, Some(&held))
        .await
        .expect("open");
    let error = Runner::new(&migrations, "test")
        .migrate()
        .await
        .expect_err("stopped");
    migrations.close().await;
    held.release().await;
    assert!(error.to_string().contains("last renewed"), "{error}");
    assert_eq!(Deployment::collections(&d.catalog()).await, ["settings"]);
    assert!(Deployment::collections(&d.data()).await.is_empty());
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_holder_whose_lock_another_process_took_stops_at_a_renewal_within_a_lease() {
    let Some(uri) = server() else { return };
    let d = with_settings(&uri, "taken").await;
    let holder = MigrationLock::acquire(&d.target, Duration::from_secs(5), SHORT)
        .await
        .expect("lock");
    // Another process's claim, as it writes the document.
    let settings = d.catalog().collection::<Document>("settings");
    settings
        .update_one(
            doc! { "_id": "migration_lock" },
            doc! { "$set": { "owner": "another" } },
        )
        .await
        .expect("take the lock");
    // The next renewal finds the change and stops the holder. Its answer can
    // take seconds on a loaded host, so wait up to one lease for the holder
    // to stop. With no answer the deadline stops it, with another reason.
    // This wait does not check that the next renewal stops the holder. A stop
    // at a later renewal in the lease passes too. A wait short enough to fail
    // the test on a later renewal also fails it when one answer takes 1.3 s.
    let error = tokio::time::timeout(SHORT.lease, async {
        loop {
            match holder.check() {
                Ok(()) => tokio::time::sleep(Duration::from_millis(100)).await,
                Err(error) => break error,
            }
        }
    })
    .await
    .expect("stopped within a lease");
    assert!(
        error.to_string().contains("no longer names this process"),
        "{error}"
    );
    // The release deletes this process's document only.
    holder.release().await;
    assert!(
        settings
            .find_one(doc! { "_id": "migration_lock", "owner": "another" })
            .await
            .expect("read")
            .is_some()
    );
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_holder_that_makes_no_progress_stops_renewing_and_loses_the_lock() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "hung").await;
    let timing = Timing {
        idle_limit: Duration::from_secs(1),
        ..SHORT
    };
    let hung = MigrationLock::acquire(&d.target, Duration::from_secs(5), timing)
        .await
        .expect("lock");
    // The renewal task finds the holder idle at its first renewal, 1 s after
    // the claim, and stops renewing; the lease then ends 10 s after the claim.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let error = hung.check().expect_err("lost");
    assert!(error.to_string().contains("no progress"), "{error}");
    let next = MigrationLock::acquire(&d.target, SHORT.lease * 2, SHORT)
        .await
        .expect("taken once the hung holder's lease ends");
    next.release().await;
    hung.release().await;
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrate_waits_for_a_running_server_and_a_server_refuses_while_a_migration_runs() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "serving").await;
    d.create().await;

    let serving = register_and_check(&d.target, "test", Timing::PRODUCTION)
        .await
        .expect("serve");
    let error = lock(&d.target, false, Duration::from_secs(2), Timing::PRODUCTION)
        .await
        .err()
        .expect("refused");
    assert_eq!(error.exit_code(), 6);
    let message = error.to_string();
    assert!(
        message.contains(&format!("pid {}", std::process::id())),
        "{message}"
    );
    // The refusal released the lock it took.
    let settings = d.catalog().collection::<Document>("settings");
    assert!(
        settings
            .find_one(doc! { "_id": "migration_lock" })
            .await
            .unwrap()
            .is_none()
    );
    // The preview and verify read the status beside the server.
    assert_eq!(
        d.status().await,
        CatalogStatus::Current {
            version: MigrationId::LATEST.number()
        }
    );
    serving.release().await;
    let (held, _) = lock(&d.target, false, Duration::from_secs(2), Timing::PRODUCTION)
        .await
        .expect("no server runs");

    let refused = register_and_check(&d.target, "test", Timing::PRODUCTION)
        .await
        .err()
        .expect("a migration holds the lock");
    assert_eq!(refused.exit_code(), 6);
    let servers = Deployment::documents(&d.catalog(), "extenddb_servers").await;
    assert!(
        servers.is_empty(),
        "a refused server deletes its registration: {servers:?}"
    );
    held.release().await;
    register_and_check(&d.target, "test", Timing::PRODUCTION)
        .await
        .expect("serve")
        .release()
        .await;
    d.drop_databases().await;
}

/// A command that opens the catalog as a server does (`extenddb backup
/// list`) registers under its own name: the document carries it, a
/// migration's wait names it, the name is kept when the registration is
/// taken again, and its refusal while a migration holds the lock names the
/// holder without the server's advice to start the server.
#[tokio::test(flavor = "multi_thread")]
async fn a_command_registers_under_its_own_name() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "command").await;
    d.create().await;
    const COMMAND: &str = "extenddb backup list";

    let registered = register_and_check_as(&d.target, "test", COMMAND, Timing::PRODUCTION)
        .await
        .expect("registered");
    let documents = Deployment::documents(&d.catalog(), "extenddb_servers").await;
    assert_eq!(documents.len(), 1, "{documents:?}");
    assert_eq!(documents[0].get_str("command"), Ok(COMMAND));
    let error = lock(&d.target, false, Duration::from_secs(2), Timing::PRODUCTION)
        .await
        .err()
        .expect("the command's registration is waited for");
    assert_eq!(error.exit_code(), 6);
    let message = error.to_string();
    assert!(
        message.contains(&format!("{COMMAND}, pid {}", std::process::id())),
        "{message}"
    );
    let again = registered.register_again().await;
    assert!(
        matches!(again, extenddb_storage::hooks::Reregistration::Registered),
        "{again:?}"
    );
    let documents = Deployment::documents(&d.catalog(), "extenddb_servers").await;
    assert!(
        documents
            .iter()
            .any(|d| d.get_str("command") == Ok(COMMAND)),
        "taken again under the command's name: {documents:?}"
    );
    registered.release().await;

    let (held, _) = lock(&d.target, false, Duration::from_secs(2), Timing::PRODUCTION)
        .await
        .expect("no server runs");
    let refused = register_and_check_as(&d.target, "test", COMMAND, Timing::PRODUCTION)
        .await
        .err()
        .expect("a migration holds the lock");
    assert_eq!(refused.exit_code(), 6);
    let why = refused.to_string();
    assert!(
        why.contains("holds the migration lock on this catalog"),
        "{why}"
    );
    assert!(!why.contains("the server does not start"), "{why}");
    let served = register_and_check(&d.target, "test", Timing::PRODUCTION)
        .await
        .err()
        .expect("a server is refused too");
    assert!(
        served.to_string().contains("the server does not start"),
        "{served}"
    );
    held.release().await;
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_refuses_a_catalog_it_cannot_serve_and_deletes_its_registration() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "refuse").await;
    let error = register_and_check(&d.target, "test", Timing::PRODUCTION)
        .await
        .err()
        .expect("uninitialized");
    assert_eq!(error, MigrationError::Status(CatalogStatus::Uninitialized));
    fixture::load(&d, &fixture::read("0.1.14")).await;
    let error = register_and_check(&d.target, "test", Timing::PRODUCTION)
        .await
        .err()
        .expect("behind");
    assert_eq!(error.exit_code(), 3);
    assert!(
        Deployment::documents(&d.catalog(), "extenddb_servers")
            .await
            .is_empty()
    );
    d.drop_databases().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_registration_that_cannot_be_renewed_is_reported_lost() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "lost").await;
    d.create().await;
    let registration = ServingRegistration::register(&d.target, "test", SHORT)
        .await
        .expect("register");
    let mut lost = registration.lost();
    d.catalog()
        .collection::<Document>("extenddb_servers")
        .delete_many(doc! {})
        .await
        .expect("delete");
    tokio::time::timeout(Duration::from_secs(5), lost.changed())
        .await
        .expect("reported within a renewal")
        .expect("changed");
    let reason = lost.borrow().clone().expect("a reason");
    assert!(reason.contains("deleted"), "{reason}");
    registration.release().await;
    d.drop_databases().await;
}

/// The ids of the registrations in `extenddb_servers`.
async fn registration_ids(d: &Deployment) -> Vec<String> {
    Deployment::documents(&d.catalog(), "extenddb_servers")
        .await
        .iter()
        .map(|r| r.get_str("_id").expect("id").to_owned())
        .collect()
}

/// A server whose registration was lost registers again: a new document,
/// the lock read, then the status, and it serves on when the status is the
/// one it started with. While a migration holds the lock, or once the
/// status changed, the attempt is refused and leaves no document.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_registers_again_unless_a_migration_holds_the_catalog_or_its_status_changed() {
    use extenddb_storage::hooks::Reregistration;

    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "again").await;
    d.create().await;
    let serving = register_and_check(&d.target, "test", SHORT)
        .await
        .expect("serve");
    let first = registration_ids(&d).await;
    assert_eq!(first.len(), 1, "{first:?}");
    d.catalog()
        .collection::<Document>("extenddb_servers")
        .delete_many(doc! {})
        .await
        .expect("delete");
    let reason = tokio::time::timeout(Duration::from_secs(5), serving.lost())
        .await
        .expect("reported within a renewal");
    assert!(reason.contains("deleted"), "{reason}");

    assert_eq!(serving.register_again().await, Reregistration::Registered);
    let again = registration_ids(&d).await;
    assert_eq!(again.len(), 1, "{again:?}");
    assert_ne!(again, first);

    let held = MigrationLock::acquire(&d.target, Duration::from_secs(5), Timing::PRODUCTION)
        .await
        .expect("lock");
    let refused = serving.register_again().await;
    assert!(
        matches!(&refused, Reregistration::Refused(why) if why.contains("holds the migration lock")),
        "{refused:?}"
    );
    assert_eq!(registration_ids(&d).await, again);
    held.release().await;

    d.catalog()
        .collection::<Document>("settings")
        .insert_one(doc! { "_id": "resource_tag_migration", "value": "applied" })
        .await
        .expect("marker");
    let refused = serving.register_again().await;
    assert!(
        matches!(&refused, Reregistration::Refused(why) if why.contains("status changed")),
        "{refused:?}"
    );
    assert_eq!(registration_ids(&d).await, again);
    serving.release().await;
    assert_eq!(registration_ids(&d).await, Vec::<String>::new());
    d.drop_databases().await;
}

/// A registration dropped without a release, as an attempt the server drops
/// at its bound, deletes its document well before the document expires.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_registration_deletes_its_document() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "dropped").await;
    d.create().await;
    let registration = ServingRegistration::register(&d.target, "test", Timing::PRODUCTION)
        .await
        .expect("register");
    assert_eq!(registration_ids(&d).await.len(), 1);
    drop(registration);
    let started = Instant::now();
    while !registration_ids(&d).await.is_empty() {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the dropped registration's document is still there"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    d.drop_databases().await;
}

/// The commands' release deletes the lock document through the lock's own
/// client, so it deletes it while MongoDB admits no new client: here a
/// proxy whose port closes once the lock is taken, while the connections it
/// passes stay up. A release left to `Drop`, which connects a client of its
/// own, leaves the document to its lease, and the next migration or server
/// waits for it.
#[tokio::test(flavor = "multi_thread")]
async fn the_release_deletes_the_lock_through_the_locks_own_client() {
    let Some(uri) = server() else { return };
    let d = Deployment::new(&uri, "release_own").await;
    fixture::load(&d, &fixture::read("0.1.12")).await;
    let proxy = PausingProxy::in_front_of(&uri).await;
    let migrations = MongoCatalogMigrations::with_databases(&d.target.catalog, &d.target.data);
    let held = migrations
        .lock(&Target::at(proxy.uri()), Duration::from_secs(10))
        .await
        .expect("lock");
    proxy.refuse_new_connections();
    // The abort takes effect when the runtime next polls the accept task.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    migrations.release(held).await;
    let left = d
        .catalog()
        .collection::<Document>("settings")
        .find_one(doc! { "_id": "migration_lock" })
        .await
        .expect("read the lock document");
    assert_eq!(
        left,
        None,
        "the release left the lock document, after {:?}",
        started.elapsed()
    );
    d.drop_databases().await;
}
