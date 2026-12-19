// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for a `DeleteTable` that lands while another session
//! holds the table's catalog row.
//!
//! A `CreateBackup` holds the row `FOR SHARE` until its data snapshot is
//! pinned, an `UpdateTable` holds it `FOR UPDATE`, a TTL index drop holds it
//! `FOR UPDATE` across its bounded `DROP INDEX` retries (about 6 s while a
//! reader holds the data table), and a control-plane pass holds a `DELETING`
//! row it claimed until it commits. `delete_table` reads the row `FOR UPDATE`
//! under a transaction-local `lock_timeout` longer than the TTL drop's hold
//! (`DELETE_TABLE_ROW_LOCK_TIMEOUT`, 10.25 s): a hold that ends inside it lets
//! the delete go on, and one that outlasts it answers `Transient` (HTTP 503,
//! which the SDKs retry) with nothing changed. A row already `DELETING` is
//! refused before the locked read, so a pass holding it does not delay the
//! refusal.
//!
//! The service answers a `DeleteTable` sent right after a `CreateBackup` of the
//! same table that answered `CREATING` with 200 `DELETING`, and the backup
//! completes (measured 2026-12-18, twice), and a `DeleteTable` of a `DELETING`
//! table with `ResourceInUseException` (measured 2026-12-18, twice).
//!
//! Each test builds its own throwaway database with the shared scratch fixture
//! and drops it when it passes. Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`,
//! a base URL with no database component, pointing at a server whose role may
//! create and drop databases. Without it every test here reports a skip and
//! passes; with `EXTENDDB_TEST_PG_REQUIRED` set to any value but `0`, the
//! fixture's `base_conn` fails each test instead.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::time::{Duration, Instant};

use extenddb_core::types::{DeleteTableInput, TableStatus, UpdateTableInput};
use extenddb_storage::error::StorageError;
use extenddb_storage::{MetadataEngine, TableEngine};
use extenddb_storage_postgres::DELETE_TABLE_ROW_LOCK_TIMEOUT as ROW_LOCK_TIMEOUT;
use fixture::{ACCOUNT, Scratch, base_conn, scratch, scratch_split, table_input};
use sqlx::{PgPool, Postgres, Transaction};

const TABLE: &str = "t_delete_table_row_lock";

/// How long a long hold lasts before it releases itself: long against the
/// bound, so a delete that waits for the release is told apart from one that
/// gives up at the bound, and finite, so such a delete returns.
const LONG_HOLD: Duration = Duration::from_secs(25);

/// Slack above the bound for a loaded runner.
const SLACK: Duration = Duration::from_secs(3);

/// What a refusal that takes no lock has to come back inside.
const REFUSAL_BUDGET: Duration = Duration::from_millis(500);

/// The bound before it covered the TTL index drop's hold. A TTL drop holds
/// the row longer than this, so a delete behind it would have given up.
const PREVIOUS_BOUND: Duration = Duration::from_secs(5);

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

fn delete_input() -> DeleteTableInput {
    delete_named(TABLE)
}

fn delete_named(name: &str) -> DeleteTableInput {
    DeleteTableInput {
        table_name: name.to_owned(),
    }
}

async fn active_table(s: &Scratch) {
    active_named(s, TABLE).await;
}

async fn active_named(s: &Scratch, name: &str) {
    s.engine
        .create_table(ACCOUNT, table_input(name, false))
        .await
        .expect("create the table");
    assert_eq!(status_of(&s.db, name).await.as_deref(), Some("ACTIVE"));
}

async fn table_status(db: &PgPool) -> Option<String> {
    status_of(db, TABLE).await
}

async fn status_of(db: &PgPool, name: &str) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(ACCOUNT)
        .bind(name)
        .fetch_optional(db)
        .await
        .expect("read the table status")
}

async fn set_delay(db: &PgPool, secs: f64) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(secs.to_string())
    .execute(db)
    .await
    .expect("set the control-plane delay");
}

/// Hold the ACTIVE row with `lock` (`FOR SHARE` as `CreateBackup` takes it,
/// `FOR UPDATE` as `UpdateTable` does) in a transaction that stays open.
async fn hold_row(db: &PgPool, lock: &str) -> Transaction<'static, Postgres> {
    hold_named(db, TABLE, lock).await
}

async fn hold_named(db: &PgPool, name: &str, lock: &str) -> Transaction<'static, Postgres> {
    let mut held = db.begin().await.expect("begin the holding transaction");
    let n = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 \
         AND table_status = 'ACTIVE' {lock}"
    )))
    .bind(ACCOUNT)
    .bind(name)
    .fetch_all(&mut *held)
    .await
    .expect("hold the row")
    .len();
    assert_eq!(n, 1, "the holding transaction locks the row");
    held
}

/// Release `held` after `after`, or as soon as the returned sender fires.
fn release_after(
    held: Transaction<'static, Postgres>,
    after: Duration,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let (now, signal) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        tokio::select! {
            () = tokio::time::sleep(after) => {}
            _ = signal => {}
        }
        held.rollback().await.expect("release the hold");
    });
    (now, task)
}

/// One case of the test below: `Err` with what went wrong, at the first
/// assertion of the case that fails.
async fn outlasting_hold_case(s: &Scratch, split: bool, lock: &str) -> Result<(), String> {
    let case = format!("{lock} split={split}");
    active_table(s).await;
    let held = hold_row(&s.db, lock).await;
    let (release_now, releaser) = release_after(held, LONG_HOLD);

    let started = Instant::now();
    let result = tokio::time::timeout(
        LONG_HOLD + Duration::from_secs(20),
        s.engine.delete_table(ACCOUNT, delete_input()),
    )
    .await
    .map_err(|_| format!("{case}: delete_table did not return"))?;
    let elapsed = started.elapsed();
    let _ = release_now.send(());
    releaser.await.expect("the hold was released");
    if !matches!(result, Err(StorageError::Transient(ref m)) if m.contains(TABLE)) {
        return Err(format!(
            "{case}: expected Transient naming the table after the bound, got {result:?} \
             after {elapsed:?}"
        ));
    }
    if elapsed < ROW_LOCK_TIMEOUT.saturating_sub(Duration::from_millis(200))
        || elapsed >= ROW_LOCK_TIMEOUT + SLACK
    {
        return Err(format!(
            "{case}: gave up after {elapsed:?}, expected about {ROW_LOCK_TIMEOUT:?}"
        ));
    }
    let status = table_status(&s.db).await;
    if status.as_deref() != Some("ACTIVE") {
        return Err(format!(
            "{case}: a delete that gave up left the row changed: {status:?}"
        ));
    }
    match s.engine.delete_table(ACCOUNT, delete_input()).await {
        Ok(desc) if desc.table_status == TableStatus::Deleting => {}
        other => return Err(format!("{case}: delete after the hold: {other:?}")),
    }
    eprintln!("{case}: gave up after {elapsed:?}, then deleted");
    Ok(())
}

/// A hold that outlasts the bound: `delete_table` gives up at the bound with
/// `Transient`, changes nothing, and deletes the table once the hold is gone.
/// Run for the backup's `FOR SHARE` and for `UpdateTable`'s `FOR UPDATE`, each
/// on the shared layout and on the separate data database layout. Every case
/// runs, and the test reports each one that failed.
#[tokio::test]
async fn a_hold_longer_than_the_bound_answers_transient_and_changes_nothing() {
    if base_conn().is_none() {
        skip("a_hold_longer_than_the_bound_answers_transient_and_changes_nothing");
        return;
    }
    let mut failures = Vec::new();
    for (split, lock) in [
        (false, "FOR SHARE"),
        (false, "FOR UPDATE"),
        (true, "FOR SHARE"),
        (true, "FOR UPDATE"),
    ] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = outlasting_hold_case(&s, split, lock).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A hold that ends inside the bound, as a backup's does once its data
/// snapshot is pinned: `delete_table` waits for it and answers `DELETING`.
#[tokio::test]
async fn a_hold_shorter_than_the_bound_is_waited_for_and_the_table_deleted() {
    if base_conn().is_none() {
        skip("a_hold_shorter_than_the_bound_is_waited_for_and_the_table_deleted");
        return;
    }
    let s = scratch().await;
    active_table(&s).await;
    let held = hold_row(&s.db, "FOR SHARE").await;
    let hold = Duration::from_millis(700);
    let (_release_now, releaser) = release_after(held, hold);

    let started = Instant::now();
    let desc = s
        .engine
        .delete_table(ACCOUNT, delete_input())
        .await
        .expect("the delete goes on once the hold ends");
    let elapsed = started.elapsed();
    releaser.await.expect("the hold was released");
    assert_eq!(desc.table_status, TableStatus::Deleting);
    assert!(
        elapsed >= hold - Duration::from_millis(100),
        "the delete returned after {elapsed:?}, before the {hold:?} hold ended"
    );
    assert_ne!(
        table_status(&s.db).await.as_deref(),
        Some("ACTIVE"),
        "the table was deleted"
    );
    s.cleanup().await;
}

/// A `DeleteTable` of a `DELETING` table that a control-plane pass holds is
/// refused at once with the `DELETING` refusal, not after the pass.
#[tokio::test]
async fn a_deleting_table_held_by_a_pass_is_refused_at_once() {
    if base_conn().is_none() {
        skip("a_deleting_table_held_by_a_pass_is_refused_at_once");
        return;
    }
    let s = scratch().await;
    active_table(&s).await;
    // A delay of a second or more leaves the row DELETING for the poller.
    set_delay(&s.db, 30.0).await;
    s.engine
        .delete_table(ACCOUNT, delete_input())
        .await
        .expect("the first delete");
    assert_eq!(table_status(&s.db).await.as_deref(), Some("DELETING"));
    let mut held = s.db.begin().await.expect("begin the pass's transaction");
    let n = sqlx::query(
        "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 \
         AND table_status = 'DELETING' FOR UPDATE SKIP LOCKED",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_all(&mut *held)
    .await
    .expect("claim the DELETING row")
    .len();
    assert_eq!(n, 1, "the pass's claim takes the row lock");
    let (release_now, releaser) = release_after(held, LONG_HOLD);

    let started = Instant::now();
    let result = tokio::time::timeout(
        LONG_HOLD + Duration::from_secs(20),
        s.engine.delete_table(ACCOUNT, delete_input()),
    )
    .await
    .expect("delete_table returned");
    let elapsed = started.elapsed();
    let _ = release_now.send(());
    releaser.await.expect("the hold was released");
    assert!(
        matches!(result, Err(StorageError::TableBeingDeleted(ref n)) if n == TABLE),
        "expected TableBeingDeleted({TABLE:?}), got {result:?} after {elapsed:?}"
    );
    assert!(
        elapsed < REFUSAL_BUDGET,
        "the refusal took {elapsed:?}, over the {REFUSAL_BUDGET:?} budget"
    );
    assert_eq!(table_status(&s.db).await.as_deref(), Some("DELETING"));
    s.cleanup().await;
}

/// The bound covers the row read only. The synchronous drop first deletes the
/// table's index queue rows, which waits for a claim with no timeout by
/// design; a claim held past the row bound is waited for, and the table is
/// removed in the request rather than left `DELETING`.
#[tokio::test]
async fn the_row_bound_does_not_carry_over_to_the_queue_row_delete() {
    if base_conn().is_none() {
        skip("the_row_bound_does_not_carry_over_to_the_queue_row_delete");
        return;
    }
    let s = scratch().await;
    active_table(&s).await;
    set_delay(&s.db, 0.0).await;
    let table_id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(ACCOUNT)
            .bind(TABLE)
            .fetch_one(&s.db)
            .await
            .expect("read the table id");
    // A queue row no worker claims (due an hour from now), held from a second
    // connection as a worker's claim holds it.
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO gsi_pending (table_id, worker_partition, old_item, new_item, \
         index_context, ready_at) VALUES ($1, 0, NULL, '{}'::jsonb, '{}'::jsonb, \
         NOW() + interval '1 hour') RETURNING id",
    )
    .bind(&table_id)
    .fetch_one(&s.data)
    .await
    .expect("insert a queue row");
    let mut held = s.data.begin().await.expect("begin the claim");
    sqlx::query("SELECT id FROM gsi_pending WHERE id = $1 FOR UPDATE")
        .bind(id)
        .fetch_one(&mut *held)
        .await
        .expect("claim the queue row");
    let hold = ROW_LOCK_TIMEOUT + Duration::from_millis(1500);
    let (_release_now, releaser) = release_after(held, hold);

    let started = Instant::now();
    let desc = tokio::time::timeout(
        hold + Duration::from_secs(20),
        s.engine.delete_table(ACCOUNT, delete_input()),
    )
    .await
    .expect("delete_table returned")
    .expect("the delete succeeds once the claim ends");
    let elapsed = started.elapsed();
    releaser.await.expect("the claim was released");
    assert_eq!(desc.table_status, TableStatus::Deleting);
    assert_eq!(
        table_status(&s.db).await,
        None,
        "the table was left in the catalog after {elapsed:?}: the queue row delete gave up \
         under the row read's bound instead of waiting for the claim"
    );
    assert!(elapsed >= hold - Duration::from_millis(100));
    s.cleanup().await;
}

/// One layout of the test below.
async fn ttl_drop_hold_case(s: &Scratch, split: bool) -> Result<(), String> {
    let case = format!("TTL drop split={split}");
    active_table(s).await;
    MetadataEngine::update_ttl(&s.engine, ACCOUNT, TABLE, "exp", true)
        .await
        .expect("enable TTL");
    MetadataEngine::create_ttl_index(&s.engine, ACCOUNT, TABLE, "exp")
        .await
        .expect("build the TTL index");
    MetadataEngine::update_ttl(&s.engine, ACCOUNT, TABLE, "exp", false)
        .await
        .expect("disable TTL");
    let table_id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(ACCOUNT)
            .bind(TABLE)
            .fetch_one(&s.db)
            .await
            .expect("read the table id");
    // A reader of the data table, as a Scan or a backup's stream holds it, so
    // every `DROP INDEX` attempt waits out its lock_timeout.
    let mut reader = s.data.begin().await.expect("begin the reader");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {} IN ACCESS SHARE MODE",
        extenddb_storage_postgres::data_table_name(&table_id)
    )))
    .execute(&mut *reader)
    .await
    .expect("hold the data table");

    let engine = s.engine.clone();
    let ttl_started = Instant::now();
    let ttl = tokio::spawn(async move {
        let dropped = MetadataEngine::drop_ttl_index(&engine, ACCOUNT, TABLE, "exp").await;
        (dropped, ttl_started.elapsed())
    });
    // The drop takes the row first.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    let result = tokio::time::timeout(
        ROW_LOCK_TIMEOUT + Duration::from_secs(30),
        s.engine.delete_table(ACCOUNT, delete_input()),
    )
    .await;
    let elapsed = started.elapsed();
    let (dropped, ttl_elapsed) = ttl.await.expect("the TTL drop task");
    reader.rollback().await.expect("release the data table");
    let result = result.map_err(|_| format!("{case}: delete_table did not return"))?;
    eprintln!(
        "{case}: the drop answered {dropped:?} after {ttl_elapsed:?}; the delete answered \
         {:?} after {elapsed:?}",
        result.as_ref().map(|d| &d.table_status)
    );
    if ttl_elapsed <= PREVIOUS_BOUND + Duration::from_millis(200) {
        return Err(format!(
            "{case}: precondition: the TTL drop held the row for {ttl_elapsed:?}, not past \
             {PREVIOUS_BOUND:?}"
        ));
    }
    match result {
        Ok(desc) if desc.table_status == TableStatus::Deleting => {}
        other => {
            return Err(format!(
                "{case}: expected DELETING once the TTL drop let the row go, got {other:?} \
                 after {elapsed:?}"
            ));
        }
    }
    if elapsed <= PREVIOUS_BOUND {
        return Err(format!(
            "{case}: the delete returned after {elapsed:?}, before the TTL drop let the row go"
        ));
    }
    let status = table_status(&s.db).await;
    if status.is_some() && status.as_deref() != Some("DELETING") {
        return Err(format!("{case}: the row was left {status:?}"));
    }
    Ok(())
}

/// A TTL index drop (the `UpdateTimeToLive` disable) holds the row
/// `FOR UPDATE` across its retries while a reader holds the data table, about
/// 6 s, longer than the 5 s the bound used to be. A `DeleteTable` sent during
/// it waits for it and answers `DELETING`, as it did when the wait had no
/// bound. Both layouts; every case runs and each failure is reported.
#[tokio::test]
async fn a_ttl_index_drop_holding_the_row_is_waited_for() {
    if base_conn().is_none() {
        skip("a_ttl_index_drop_holding_the_row_is_waited_for");
        return;
    }
    let mut failures = Vec::new();
    for split in [false, true] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = ttl_drop_hold_case(&s, split).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// How many tables the test below deletes at once: more than the engine's
/// ten catalog connections, so every pooled connection serves one of them.
const POOL_COVER: usize = 12;

/// The bound is local to the delete's transaction. After deletes that waited
/// on held rows and committed, on every connection of the catalog pool, an
/// `UpdateTable` (whose own locked read has no bound) waiting on a row held
/// longer than the bound still waits the hold out instead of failing at the
/// bound.
#[tokio::test]
async fn the_row_bound_is_local_to_the_transaction() {
    if base_conn().is_none() {
        skip("the_row_bound_is_local_to_the_transaction");
        return;
    }
    let s = scratch().await;
    let names: Vec<String> = (0..POOL_COVER).map(|i| format!("{TABLE}_{i}")).collect();
    for name in &names {
        active_named(&s, name).await;
    }
    active_table(&s).await;
    // One holder per table, from a pool of its own.
    let holders = sqlx::postgres::PgPoolOptions::new()
        .max_connections(u32::try_from(POOL_COVER + 2).expect("a small count"))
        .connect(&format!(
            "{}/{}",
            base_conn().expect("checked above"),
            s.db_name
        ))
        .await
        .expect("connect the holders");
    let mut releasers = Vec::new();
    for name in &names {
        let held = hold_named(&holders, name, "FOR SHARE").await;
        releasers.push(release_after(held, Duration::from_millis(1500)));
    }
    let deletes = futures::future::join_all(
        names
            .iter()
            .map(|name| s.engine.delete_table(ACCOUNT, delete_named(name))),
    )
    .await;
    for (_now, releaser) in releasers {
        releaser.await.expect("the hold was released");
    }
    for (name, result) in names.iter().zip(&deletes) {
        assert!(
            matches!(result, Ok(desc) if desc.table_status == TableStatus::Deleting),
            "{name}: the delete goes on once the hold ends: {result:?}"
        );
    }

    let held = hold_named(&holders, TABLE, "FOR UPDATE").await;
    let hold = ROW_LOCK_TIMEOUT + Duration::from_secs(2);
    let (_release_now, releaser) = release_after(held, hold);
    let input: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": TABLE,
        "DeletionProtectionEnabled": true,
    }))
    .expect("an UpdateTable input");
    let started = Instant::now();
    let updated = tokio::time::timeout(
        hold + Duration::from_secs(20),
        s.engine.update_table(ACCOUNT, input),
    )
    .await
    .expect("update_table returned");
    let elapsed = started.elapsed();
    releaser.await.expect("the hold was released");
    assert!(
        updated.is_ok(),
        "an UpdateTable on a pooled connection a delete used failed after {elapsed:?}, under \
         the delete's bound: {updated:?}"
    );
    assert!(
        elapsed >= hold - Duration::from_millis(100),
        "the UpdateTable returned after {elapsed:?}, before the {hold:?} hold ended"
    );
    holders.close().await;
    s.cleanup().await;
}
