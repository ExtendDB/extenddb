// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The migration lock's lease, the serving registration and the bound on
//! a code body's requests under the lock.

use std::sync::Arc;
use std::time::{Duration, Instant};

use extenddb_storage::error::StorageError;
use extenddb_storage::hooks::{Reregistration, ServingRegistrar};
use extenddb_storage::migrations::{CatalogMigrations, CatalogStatus, MigrationError};
use extenddb_storage_cassandra::cassandra_util::{self, CassandraSession};
use extenddb_storage_cassandra::migrations::{
    CassandraCatalogMigrations, LeaseTimes, MigrationLock, RegistrationTimes, ServerRegistration,
    ServingRegistration, register_server, register_server_as, schema_statement_bounds,
};

use super::{deployment, target_of};
use crate::helpers;
use crate::migrations_support::{self, TIMEOUT, cql, keyspace, new_prefix, session};

#[tokio::test]
async fn the_lock_holds_for_three_ttls_and_a_killed_holder_frees_it_within_one_ttl() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("lease");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    cql(
        &session,
        &format!("CREATE TABLE {catalog}.settings (key text PRIMARY KEY, value text)"),
    )
    .await;
    let times = LeaseTimes {
        ttl: Duration::from_secs(6),
        renew_every: Duration::from_millis(1500),
        margin: Duration::from_millis(2500),
        stall: Duration::from_secs(5),
    };
    let holder = MigrationLock::acquire(session.clone(), &catalog, times, TIMEOUT)
        .await
        .expect("take the lock");
    let other = self::session().await;
    let started = Instant::now();
    while started.elapsed() < times.ttl * 3 {
        holder.progress();
        let refused = MigrationLock::acquire(other.clone(), &catalog, times, Duration::ZERO).await;
        assert!(
            matches!(refused, Err(MigrationError::Locked(_))),
            "a second holder at {:?}: {refused:?}",
            started.elapsed()
        );
        holder.check().expect("the holder keeps its lease");
        tokio::time::sleep(Duration::from_millis(700)).await;
    }
    assert!(
        lock_row_exists(&other, &catalog).await,
        "the holder's lock row is readable"
    );
    holder.abandon();
    // The bound measures the lapse of the lease, not the steps of acquire.
    // The 2 s over the TTL are for a renewal that was in flight at the
    // abandon, which starts the TTL again.
    let killed = Instant::now();
    loop {
        let read_at = killed.elapsed();
        if !lock_row_exists(&other, &catalog).await {
            break;
        }
        assert!(
            read_at <= times.ttl + Duration::from_secs(2),
            "the lock row is still there {read_at:?} after the abandon"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let next = MigrationLock::acquire(other.clone(), &catalog, times, TIMEOUT)
        .await
        .expect("the lock is free once the row expires");
    next.release().await;
}

/// Whether the lock row of `catalog` exists, read at `LOCAL_SERIAL`. A read
/// that fails counts as the row still there.
async fn lock_row_exists(session: &Arc<CassandraSession>, catalog: &str) -> bool {
    lock_row(session, catalog).await != Some(false)
}

/// Whether the lock row of `catalog` exists, read at `LOCAL_SERIAL`, or
/// `None` when the read fails.
async fn lock_row(session: &Arc<CassandraSession>, catalog: &str) -> Option<bool> {
    cassandra_util::query_rows_serial::<StorageError>(
        session,
        &format!("SELECT key FROM {catalog}.settings WHERE key = 'migration_lock'"),
        cdrs_tokio::query_values!(),
        "read the lock row",
    )
    .await
    .ok()
    .map(|rows| !rows.is_empty())
}

#[tokio::test]
async fn a_holder_that_makes_no_progress_loses_the_lock_and_writes_nothing() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("stall");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    cql(
        &session,
        &format!("CREATE TABLE {catalog}.settings (key text PRIMARY KEY, value text)"),
    )
    .await;
    let times = LeaseTimes {
        ttl: Duration::from_secs(5),
        renew_every: Duration::from_secs(1),
        margin: Duration::from_secs(2),
        stall: Duration::from_secs(2),
    };
    let holder = MigrationLock::acquire(session.clone(), &catalog, times, TIMEOUT)
        .await
        .expect("take the lock");
    // A body that hangs: the renewal stops after the stall, and the guard
    // ends the body once the deadline passes.
    let hung = holder
        .guard(async {
            futures::future::pending::<()>().await;
            Ok(())
        })
        .await;
    assert!(hung.is_err(), "{hung:?}");
    assert!(holder.check().is_err());
    // Another process takes the lock once the row expires.
    let next = MigrationLock::acquire(session.clone(), &catalog, times, times.ttl * 2)
        .await
        .expect("the lock is free");
    next.release().await;
}

/// A schema statement sent under the lock, or by `init`'s default-account
/// run under the lock's lease, is bounded by 20 s, inside the lease's 25 s
/// margin; CreateAccount's run, which holds neither, gets 60 s.
#[tokio::test]
async fn a_locked_or_leased_run_bounds_a_schema_statement_inside_the_margin() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("bound");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    cql(
        &session,
        &format!("CREATE TABLE {catalog}.settings (key text PRIMARY KEY, value text)"),
    )
    .await;
    let lock = MigrationLock::acquire(session.clone(), &catalog, LeaseTimes::DEFAULT, TIMEOUT)
        .await
        .expect("take the lock");
    let [locked, leased, unlocked] = schema_statement_bounds(&lock, &prefix);
    lock.release().await;
    assert_eq!(locked, Duration::from_secs(20));
    assert_eq!(leased, locked);
    assert!(locked < LeaseTimes::DEFAULT.margin, "{locked:?}");
    assert_eq!(unlocked, Duration::from_secs(60));
}

#[tokio::test]
async fn a_server_and_a_migration_refuse_each_other() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("serve");
    deployment(&session, &prefix).await;
    let catalog = format!("{prefix}_catalog");
    let registration = register_server(session.clone(), &prefix, "127.0.0.1:1", "test")
        .await
        .expect("register");
    // migrate --yes takes the lock, then waits for the server and exits 6
    // naming it.
    let migrations = CassandraCatalogMigrations;
    let refused = migrations
        .lock(&target_of(&prefix), Duration::from_secs(2))
        .await;
    match refused {
        Err(MigrationError::Locked(message)) => {
            assert!(
                message.contains("extenddb serve test on 127.0.0.1:1"),
                "{message}"
            );
        }
        other => panic!("{other:?}"),
    }
    registration.release().await;
    let lock = migrations
        .lock(&target_of(&prefix), Duration::from_secs(5))
        .await
        .expect("no server is registered");
    // A server that starts while a migration holds the lock exits 6.
    let refused = register_server(session.clone(), &prefix, "127.0.0.1:2", "test").await;
    assert!(
        matches!(&refused, Err(MigrationError::Locked(_))),
        "{:?}",
        refused.as_ref().err()
    );
    migrations.release(lock).await;
    // The status read and the preview take no lock beside a server.
    let registration: ServerRegistration =
        register_server(session.clone(), &prefix, "127.0.0.1:3", "test")
            .await
            .expect("register once the lock is free");
    assert!(matches!(
        migrations.status(&target_of(&prefix)).await,
        Ok(CatalogStatus::Current { .. })
    ));
    registration.release().await;
    let rows = session
        .query(format!("SELECT server_id FROM {catalog}.extenddb_servers"))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    assert!(rows.is_empty(), "a released server leaves no row");
}

/// The `release` cells of the catalog's `extenddb_servers` rows.
async fn server_releases(session: &CassandraSession, catalog: &str) -> Vec<String> {
    use cdrs_tokio::types::IntoRustByName;
    session
        .query(format!("SELECT release FROM {catalog}.extenddb_servers"))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .iter()
        .map(|row| {
            let release: Option<String> = row.get_by_name("release").expect("release");
            release.unwrap_or_default()
        })
        .collect()
}

/// A command that opens the catalog as a server does (`extenddb backup
/// list`) registers under its own name: the row's `release` carries it
/// after the release, a migration's wait names the command where it names
/// a server `extenddb serve`, the name is kept when the registration is taken
/// again, and the command's refusal while a migration holds the lock names
/// the holder without the server's advice to start the server.
#[tokio::test]
async fn a_command_registers_under_its_own_name() {
    if helpers::skip_without_cassandra() {
        return;
    }
    const COMMAND: &str = "extenddb backup list";
    let session = session().await;
    let (prefix, _drops) = new_prefix("command");
    deployment(&session, &prefix).await;
    let catalog = format!("{prefix}_catalog");
    let registration = register_server_as(session.clone(), &prefix, "127.0.0.1:1", "test", COMMAND)
        .await
        .expect("register");
    assert_eq!(
        server_releases(&session, &catalog).await,
        vec![format!("test as {COMMAND}")]
    );
    let migrations = CassandraCatalogMigrations;
    match migrations
        .lock(&target_of(&prefix), Duration::from_secs(2))
        .await
    {
        Err(MigrationError::Locked(message)) => {
            assert!(
                message.contains(&format!("{COMMAND} test on 127.0.0.1:1")),
                "{message}"
            );
            assert!(!message.contains("extenddb serve"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    let again = registration.register_again().await;
    assert!(matches!(again, Reregistration::Registered), "{again:?}");
    assert!(
        server_releases(&session, &catalog)
            .await
            .contains(&format!("test as {COMMAND}")),
        "taken again under the command's name"
    );
    registration.release().await;

    let lock = migrations
        .lock(&target_of(&prefix), Duration::from_secs(5))
        .await
        .expect("no server is registered");
    let refused = register_server_as(session.clone(), &prefix, "127.0.0.1:2", "test", COMMAND)
        .await
        .err()
        .expect("a migration holds the lock");
    assert_eq!(refused.exit_code(), 6);
    let why = refused.to_string();
    assert!(why.contains("holds the catalog's migration lock"), "{why}");
    assert!(!why.contains("start the server"), "{why}");
    let served = register_server(session.clone(), &prefix, "127.0.0.1:3", "test")
        .await
        .err()
        .expect("a server is refused too");
    assert!(served.to_string().contains("start the server"), "{served}");
    migrations.release(lock).await;
    assert!(
        server_releases(&session, &catalog).await.is_empty(),
        "a refused command leaves no row"
    );
}

/// A code body's request to a node that stops answering fails at the request
/// timeout, through the store the body is handed, rather than when the lease
/// cuts the body 35 to 65 s later (SPEC.md A6: every request under the lock
/// is bounded by 10 s). The node is the test node behind a proxy that stops
/// passing bytes once the session is up, and the session sends every
/// request through the proxy, on one node or two.
#[tokio::test]
async fn a_bodys_request_to_a_node_that_stops_answering_fails_at_the_request_timeout() {
    use extenddb_storage::migrations::{HasManagementStore, MigrationBackend};
    use extenddb_storage_cassandra::migrations::CassandraMigrations;

    if helpers::skip_without_cassandra() {
        return;
    }
    let proxy =
        migrations_support::SilencingProxy::in_front_of(helpers::test_contact_point()).await;
    let session = proxy.session().await;
    let migrations = CassandraMigrations::for_status(session, "p2m_silent");
    let store = migrations.stores().management_store();
    // Through the proxy, a request is answered: the node reports that the
    // keyspace does not exist, and the driver names the proxy as the server
    // that answered.
    let answered = format!(
        "{:?}",
        store.list_policies("000000000000", "user", "alice").await
    );
    assert!(
        answered.contains("does not exist") && answered.contains(&proxy.address),
        "{answered}"
    );
    proxy.go_silent();
    let started = Instant::now();
    let answer = tokio::time::timeout(
        Duration::from_secs(15),
        store.list_policies("000000000000", "user", "alice"),
    )
    .await
    .expect("an answer within the request timeout, not the lease");
    let elapsed = started.elapsed();
    let Err(error) = answer else {
        panic!("{answer:?}");
    };
    let message = format!("{error:?}");
    assert!(
        message.contains("no answer within 10 s"),
        "{message} after {elapsed:?}"
    );
    assert!(elapsed >= Duration::from_secs(10), "{elapsed:?}");
}

/// `init` runs the default account's migrations under the lease of the
/// migration lock it holds, so once that lease has lapsed the account run
/// writes nothing: no table in the account keyspace and no ledger row.
#[tokio::test]
async fn an_account_run_under_a_lapsed_lease_writes_nothing() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let _runs = super::ACCOUNT_RUNS.read().await;
    let session = session().await;
    let (prefix, _drops) = new_prefix("lapsed");
    let catalog = format!("{prefix}_catalog");
    keyspace(&session, &catalog).await;
    crate::helpers::migrate_catalog(session.clone(), &prefix, TIMEOUT)
        .await
        .expect("migrate the catalog");
    let account = format!("{prefix}_account_111111111111");
    keyspace(&session, &account).await;

    let run = extenddb_storage_cassandra::migrations::migrate_account_under_lapsed_lease(
        session.clone(),
        &prefix,
        &account,
    )
    .await;
    let message = format!("{run:?}");
    assert!(
        run.is_err() && message.contains("was not renewed in time"),
        "the account run under a lapsed lease: {message}"
    );
    let tables = session
        .query_with_values(
            "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?",
            cdrs_tokio::query_values!(account.as_str()),
        )
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default();
    assert!(
        tables.is_empty(),
        "{} tables written to {account} under a lapsed lease",
        tables.len()
    );
}

/// The ids of the servers registered in `catalog`.
async fn server_ids(session: &Arc<CassandraSession>, catalog: &str) -> Vec<String> {
    use cdrs_tokio::types::IntoRustByName;
    session
        .query(format!("SELECT server_id FROM {catalog}.extenddb_servers"))
        .await
        .expect("read")
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
        .iter()
        .map(|row| {
            let id: String = row.get_r_by_name("server_id").expect("id");
            id
        })
        .collect()
}

/// Wait up to 10 s for `catalog` to hold `count` server rows.
async fn wait_for_rows(
    session: &Arc<CassandraSession>,
    catalog: &str,
    count: usize,
) -> Vec<String> {
    let started = Instant::now();
    loop {
        let ids = server_ids(session, catalog).await;
        if ids.len() == count || started.elapsed() > Duration::from_secs(10) {
            return ids;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// An attempt to register again writes a new row, reads the lock and the
/// status, and serves on when the status is the one the server started
/// with; the row it replaces is deleted. While a migration holds the lock,
/// or once the status changed, the attempt is refused and leaves no row.
#[tokio::test]
async fn a_server_registers_again_unless_a_migration_holds_the_catalog_or_its_status_changed() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("again");
    deployment(&session, &prefix).await;
    let catalog = format!("{prefix}_catalog");
    let registration = register_server(session.clone(), &prefix, "127.0.0.1:4", "test")
        .await
        .expect("register");
    let rows = wait_for_rows(&session, &catalog, 1).await;
    let [first] = rows.as_slice() else {
        panic!("one row: {rows:?}");
    };
    let first = first.clone();

    assert_eq!(
        registration.register_again().await,
        Reregistration::Registered
    );
    let ids = wait_for_rows(&session, &catalog, 1).await;
    assert_eq!(ids.len(), 1, "{ids:?}");
    assert_ne!(
        ids[0], first,
        "the lost row is deleted and a new one written"
    );

    let lock = MigrationLock::acquire(session.clone(), &catalog, LeaseTimes::DEFAULT, TIMEOUT)
        .await
        .expect("take the lock");
    let refused = registration.register_again().await;
    assert!(
        matches!(&refused, Reregistration::Refused(why) if why.contains("migration lock")),
        "{refused:?}"
    );
    assert_eq!(wait_for_rows(&session, &catalog, 1).await, ids);
    lock.release().await;

    cql(
        &session,
        &format!(
            "INSERT INTO {catalog}.settings (key, value) VALUES ('resource_tag_migration', \
             'applied')"
        ),
    )
    .await;
    let refused = registration.register_again().await;
    assert!(
        matches!(&refused, Reregistration::Refused(why) if why.contains("status changed")),
        "{refused:?}"
    );
    assert_eq!(wait_for_rows(&session, &catalog, 1).await, ids);
    registration.release().await;
    assert_eq!(
        wait_for_rows(&session, &catalog, 0).await,
        Vec::<String>::new()
    );
}

/// A registration whose renewals get no answer is reported lost once no
/// renewal has succeeded for `lost_after`, after a last attempt at that
/// deadline, each attempt bounded by `renew_every`: before its row expires.
/// One dropped without a release deletes its row.
#[tokio::test]
async fn a_registration_that_gets_no_answer_is_lost_before_its_row_expires() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("silent");
    deployment(&session, &prefix).await;
    let catalog = format!("{prefix}_catalog");
    // A TTL long enough that no row expires during the test: a row that
    // goes is deleted.
    let times = RegistrationTimes {
        ttl_secs: 60,
        renew_every: Duration::from_millis(800),
        retry_every: Duration::from_millis(200),
        lost_after: Duration::from_secs(3),
    };
    let proxy = migrations_support::SilencingProxy::in_front_of(
        helpers::test_config().contact_points[0].clone(),
    )
    .await;
    let silent = proxy.session().await;
    let registration =
        ServingRegistration::register_timed(silent, &catalog, "127.0.0.1:5", "test", times)
            .await
            .expect("register");
    let mut lost = registration.lost();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let silenced = Instant::now();
    proxy.go_silent();
    tokio::time::timeout(Duration::from_secs(10), lost.changed())
        .await
        .expect("reported")
        .expect("changed");
    let after = silenced.elapsed();
    assert!(
        after <= times.lost_after + times.renew_every + Duration::from_millis(500),
        "lost {after:?} after the node went silent"
    );
    let reason = lost.borrow().clone().expect("a reason");
    assert!(reason.contains("was not renewed for"), "{reason}");
    drop(registration);

    let before = server_ids(&session, &catalog).await;
    let dropped = ServingRegistration::register_timed(
        session.clone(),
        &catalog,
        "127.0.0.1:6",
        "test",
        times,
    )
    .await
    .expect("register");
    let after = server_ids(&session, &catalog).await;
    let new: Vec<&String> = after.iter().filter(|id| !before.contains(id)).collect();
    let [id] = new.as_slice() else {
        panic!("one new row: {before:?} then {after:?}");
    };
    let id = (*id).clone();
    drop(dropped);
    let started = Instant::now();
    while server_ids(&session, &catalog).await.contains(&id) {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the dropped registration's row is still there"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// One lock timeout bounds a migrator's wait for the lock and its wait for
/// the servers together. With a server registered, migrator A takes the
/// lock and waits for the server; migrator B, started once A's lock row is
/// there and at least 1 s after A, waits for the lock until A gives up and
/// then for the server, and gives up at its own timeout from its start, not
/// one timeout after it took the lock.
///
/// B's status reads before its deadline starts, A's release and B's take
/// of the lock each wait for schema agreement, and other tests' schema
/// changes can make these waits last seconds (#2836). So the test stops the
/// server 38 s after A returns. With short waits, A returns about 20 s into
/// B's wait, 25 s before B's deadline, and the stop comes about 13 s after
/// that deadline. A wait for the servers counted from when B took the lock
/// would go on until about 65 s. It would find no server once the server
/// stopped, and take the catalog. B's refusal gives the seconds from the
/// start of its deadline, and the test checks that they are at most one
/// more than B's timeout.
#[tokio::test]
async fn one_lock_timeout_bounds_the_waits_for_the_lock_and_the_servers() {
    if helpers::skip_without_cassandra() {
        return;
    }
    let session = session().await;
    let (prefix, _drops) = new_prefix("deadline");
    deployment(&session, &prefix).await;
    let registration = register_server(session.clone(), &prefix, "127.0.0.1:7", "test")
        .await
        .expect("register");
    let target = target_of(&prefix);
    let mut first = {
        let target = target.clone();
        tokio::spawn(async move {
            CassandraCatalogMigrations
                .lock(&target, Duration::from_secs(21))
                .await
                .map(drop)
        })
    };
    let a_started = tokio::time::Instant::now();
    // B starts once A's lock row is there, and not before 1 s after A, so
    // that short reads by A give the times of the doc comment. A sleep of
    // 1 s alone did not make sure that A took the lock first: A's reads
    // before its take can last longer (#3204). TIMEOUT bounds the poll, and
    // the test fails if A returns first.
    let catalog = format!("{prefix}_catalog");
    tokio::time::timeout(TIMEOUT, async {
        while lock_row(&session, &catalog).await != Some(true) {
            if first.is_finished() {
                panic!(
                    "A returned before its row was read: {:?}",
                    (&mut first).await
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("A's lock row");
    tokio::time::sleep_until(a_started + Duration::from_secs(1)).await;
    let mut second = tokio::spawn(async move {
        CassandraCatalogMigrations
            .lock(&target, Duration::from_secs(45))
            .await
            .map(drop)
    });
    let first = first.await.expect("join");
    assert!(
        matches!(&first, Err(MigrationError::Locked(_))),
        "{first:?}"
    );
    let stop = tokio::time::timeout(Duration::from_secs(38), &mut second).await;
    registration.release().await;
    let second = match stop {
        Ok(joined) => joined,
        Err(_) => second.await,
    }
    .expect("join");
    let waited = |joined: &Result<(), MigrationError>| match joined {
        Err(MigrationError::Locked(m)) => m
            .split_once("after waiting ")
            .and_then(|(_, rest)| rest.split_once(" s for the lock and the servers"))
            .and_then(|(secs, _)| secs.parse::<u64>().ok()),
        _ => None,
    };
    assert!(waited(&second).is_some_and(|secs| secs <= 46), "{second:?}");
    // A held the lock, so it gave up in its wait for the servers.
    assert!(waited(&first).is_some(), "{first:?}");
}
