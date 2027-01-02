// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for two `DeleteTable`s of one table on PostgreSQL.
//!
//! `delete_table` waits at most `DELETE_TABLE_ROW_LOCK_TIMEOUT` (10.25 s) for
//! another session's lock on the table's catalog row. A first `DeleteTable`
//! can hold the row longer than that: its synchronous drop deletes the
//! table's index queue rows, which waits for a worker's claim with no
//! timeout. A second `DeleteTable` of the same table waits for the first on
//! a transaction-scoped advisory lock with no bound, then answers from what
//! the first committed: `TableNotFound` on the shared layout (the row is
//! gone) and `TableBeingDeleted` on the separate data database layout (the
//! row is `DELETING` until the data commit lands). Those are the answers the
//! unbounded row wait gave before the bound.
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

use extenddb_core::types::{DeleteTableInput, TableStatus};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_postgres::DELETE_TABLE_ROW_LOCK_TIMEOUT as ROW_LOCK_TIMEOUT;
use extenddb_storage_postgres::RESTORE_LOCK_SEED;
use fixture::{ACCOUNT, Scratch, base_conn, scratch, scratch_split, table_input};
use sqlx::PgPool;

const TABLE: &str = "t_delete_table_concurrent";

/// How long the queue row claim outlasts the row bound.
const PAST_BOUND: Duration = Duration::from_secs(3);

/// How long after the first delete the second one is sent.
const SECOND_AFTER: Duration = Duration::from_millis(300);

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

fn delete_input() -> DeleteTableInput {
    DeleteTableInput {
        table_name: TABLE.to_owned(),
    }
}

async fn table_status(db: &PgPool) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(ACCOUNT)
        .bind(TABLE)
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

/// One layout of the test below.
async fn second_delete_case(s: &Scratch, split: bool) -> Result<(), String> {
    let case = format!("split={split}");
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    set_delay(&s.db, 0.0).await;
    let table_id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(ACCOUNT)
            .bind(TABLE)
            .fetch_one(&s.db)
            .await
            .expect("read the table id");
    // A queue row no worker claims (due an hour from now), held from a second
    // connection as a worker's claim holds it, past the row bound.
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO gsi_pending (table_id, worker_partition, old_item, new_item, \
         index_context, ready_at) VALUES ($1, 0, NULL, '{}'::jsonb, '{}'::jsonb, \
         NOW() + interval '1 hour') RETURNING id",
    )
    .bind(&table_id)
    .fetch_one(&s.data)
    .await
    .expect("insert a queue row");
    let mut claim = s.data.begin().await.expect("begin the claim");
    sqlx::query("SELECT id FROM gsi_pending WHERE id = $1 FOR UPDATE")
        .bind(id)
        .fetch_one(&mut *claim)
        .await
        .expect("claim the queue row");
    let hold = ROW_LOCK_TIMEOUT + PAST_BOUND;
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(hold).await;
        claim.rollback().await.expect("release the claim");
    });

    let engine = s.engine.clone();
    let first = tokio::spawn(async move {
        tokio::time::timeout(
            hold + Duration::from_secs(30),
            engine.delete_table(ACCOUNT, delete_input()),
        )
        .await
    });
    tokio::time::sleep(SECOND_AFTER).await;
    let started = Instant::now();
    let second = tokio::time::timeout(
        hold + Duration::from_secs(30),
        s.engine.delete_table(ACCOUNT, delete_input()),
    )
    .await;
    let elapsed = started.elapsed();
    let first = first.await.expect("the first delete's task");
    releaser.await.expect("the claim was released");

    let first = first.map_err(|_| format!("{case}: the first delete did not return"))?;
    let second = second.map_err(|_| format!("{case}: the second delete did not return"))?;
    eprintln!(
        "{case}: the first delete answered {:?}; the second answered {second:?} after \
         {elapsed:?}",
        first.as_ref().map(|d| &d.table_status)
    );
    match first {
        Ok(desc) if desc.table_status == TableStatus::Deleting => {}
        other => return Err(format!("{case}: the first delete answered {other:?}")),
    }
    let expected = if split {
        "TableBeingDeleted"
    } else {
        "TableNotFound"
    };
    let as_expected = if split {
        matches!(second, Err(StorageError::TableBeingDeleted(ref n)) if n == TABLE)
    } else {
        matches!(second, Err(StorageError::TableNotFound(ref n)) if n == TABLE)
    };
    if !as_expected {
        return Err(format!(
            "{case}: expected {expected}({TABLE:?}) from the second delete once the first \
             committed, got {second:?} after {elapsed:?}"
        ));
    }
    if elapsed + SECOND_AFTER < hold - Duration::from_millis(100) {
        return Err(format!(
            "{case}: the second delete answered after {elapsed:?}, before the first delete's \
             {hold:?} wait for the claim ended"
        ));
    }
    let status = table_status(&s.db).await;
    if status.is_some() && status.as_deref() != Some("DELETING") {
        return Err(format!("{case}: the row was left {status:?}"));
    }
    Ok(())
}

/// A first `DeleteTable` whose synchronous drop waits on a queue row claim
/// held past the row bound: a second `DeleteTable` of the same table sent
/// during it waits for it and answers `TableNotFound` (shared layout) or
/// `TableBeingDeleted` (separate data database), not `Transient` at the
/// bound. Both layouts; every case runs and each failure is reported.
#[tokio::test]
async fn a_second_delete_waits_for_the_first_past_the_row_bound() {
    if base_conn().is_none() {
        skip("a_second_delete_waits_for_the_first_past_the_row_bound");
        return;
    }
    let mut failures = Vec::new();
    for split in [false, true] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = second_delete_case(&s, split).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Whether another session holds the advisory lock a `DeleteTable` of
/// `TABLE` takes, tried from a connection of its own.
async fn delete_lock_taken(db: &PgPool) -> bool {
    let key = format!("delete_table:{ACCOUNT}/{TABLE}");
    let mut conn = db.acquire().await.expect("a probe connection");
    let free: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1, $2))")
        .bind(&key)
        .bind(RESTORE_LOCK_SEED)
        .fetch_one(&mut *conn)
        .await
        .expect("try the delete lock");
    if free {
        sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, $2))")
            .bind(&key)
            .bind(RESTORE_LOCK_SEED)
            .execute(&mut *conn)
            .await
            .expect("release the probe's lock");
    }
    !free
}

/// A `DeleteTable` refused after it took the advisory lock (deletion
/// protection, an early return that drops the transaction) leaves the lock
/// free, so the next `DeleteTable` of the table does not wait behind it.
#[tokio::test]
async fn a_refused_delete_leaves_the_delete_lock_free() {
    if base_conn().is_none() {
        skip("a_refused_delete_leaves_the_delete_lock_free");
        return;
    }
    let s = scratch().await;
    let mut input = table_input(TABLE, false);
    input.deletion_protection_enabled = Some(true);
    s.engine
        .create_table(ACCOUNT, input)
        .await
        .expect("create the table");
    for attempt in 0..3 {
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            s.engine.delete_table(ACCOUNT, delete_input()),
        )
        .await
        .unwrap_or_else(|_| panic!("delete {attempt} waited behind a lock an earlier one kept"));
        assert!(
            matches!(result, Err(StorageError::DeletionProtected(_))),
            "delete {attempt}: expected DeletionProtected, got {result:?}"
        );
        // The pool runs the dropped transaction's rollback when the
        // connection comes back, just after the request returns.
        let started = Instant::now();
        while delete_lock_taken(&s.db).await {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "delete {attempt}: the delete lock was still held {:?} after the refusal",
                started.elapsed()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    assert_eq!(table_status(&s.db).await.as_deref(), Some("ACTIVE"));
    s.cleanup().await;
}

/// Insert a queue row no worker claims (due an hour from now) for `name` in
/// `account`, and hold it from a second connection, as a worker's claim
/// holds it, for `hold`.
async fn hold_queue_claim(
    s: &Scratch,
    account: &str,
    name: &str,
    hold: Duration,
) -> tokio::task::JoinHandle<()> {
    let table_id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(account)
            .bind(name)
            .fetch_one(&s.db)
            .await
            .expect("read the table id");
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO gsi_pending (table_id, worker_partition, old_item, new_item, \
         index_context, ready_at) VALUES ($1, 0, NULL, '{}'::jsonb, '{}'::jsonb, \
         NOW() + interval '1 hour') RETURNING id",
    )
    .bind(&table_id)
    .fetch_one(&s.data)
    .await
    .expect("insert a queue row");
    let mut claim = s.data.begin().await.expect("begin the claim");
    sqlx::query("SELECT id FROM gsi_pending WHERE id = $1 FOR UPDATE")
        .bind(id)
        .fetch_one(&mut *claim)
        .await
        .expect("claim the queue row");
    tokio::spawn(async move {
        tokio::time::sleep(hold).await;
        claim.rollback().await.expect("release the claim");
    })
}

/// How long the first delete waits on its queue row claim in the test below.
const SHORT_CLAIM: Duration = Duration::from_secs(2);

/// Separate data database layout. A first `DeleteTable` waits on a queue row
/// claim while a second one queues behind it and a third session queues on
/// the table's row, `FOR UPDATE`, as a control-plane pass claims a `DELETING`
/// row. Once the first commits the row `DELETING`, that session holds it past
/// the bound. The second delete answers `TableBeingDeleted` at once, from the
/// committed status, rather than `Transient` after waiting out the bound on
/// the row.
#[tokio::test]
async fn a_queued_delete_refuses_a_deleting_row_a_pass_holds() {
    if base_conn().is_none() {
        skip("a_queued_delete_refuses_a_deleting_row_a_pass_holds");
        return;
    }
    let s = scratch_split().await;
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    set_delay(&s.db, 0.0).await;
    let releaser = hold_queue_claim(&s, ACCOUNT, TABLE, SHORT_CLAIM).await;
    let limit = SHORT_CLAIM + ROW_LOCK_TIMEOUT + Duration::from_secs(30);

    let engine = s.engine.clone();
    let first = tokio::spawn(async move {
        tokio::time::timeout(limit, engine.delete_table(ACCOUNT, delete_input())).await
    });
    tokio::time::sleep(SECOND_AFTER).await;
    let engine = s.engine.clone();
    let second = tokio::spawn(async move {
        let started = Instant::now();
        let answer =
            tokio::time::timeout(limit, engine.delete_table(ACCOUNT, delete_input())).await;
        (answer, started.elapsed())
    });
    tokio::time::sleep(SECOND_AFTER).await;
    let catalog = s.db.clone();
    let pass_hold = ROW_LOCK_TIMEOUT + Duration::from_secs(2);
    let pass = tokio::spawn(async move {
        let mut tx = catalog.begin().await.expect("begin the pass's claim");
        let status: String = sqlx::query_scalar(
            "SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2 \
             FOR UPDATE",
        )
        .bind(ACCOUNT)
        .bind(TABLE)
        .fetch_one(&mut *tx)
        .await
        .expect("claim the row");
        tokio::time::sleep(pass_hold).await;
        tx.rollback().await.expect("release the pass's claim");
        status
    });

    let first = first.await.expect("the first delete's task");
    let (second, elapsed) = second.await.expect("the second delete's task");
    releaser.await.expect("the claim was released");
    let claimed = pass.await.expect("the pass's task");
    eprintln!(
        "the first delete answered {:?}; the pass claimed the row {claimed}; the second \
         answered {second:?} after {elapsed:?}",
        first.as_ref().map(|r| r.as_ref().map(|d| &d.table_status))
    );
    assert!(
        matches!(&first, Ok(Ok(desc)) if desc.table_status == TableStatus::Deleting),
        "the first delete answered {first:?}"
    );
    assert_eq!(
        claimed, "DELETING",
        "the pass claimed the row once it was DELETING"
    );
    assert!(
        matches!(&second, Ok(Err(StorageError::TableBeingDeleted(n))) if n == TABLE),
        "expected TableBeingDeleted({TABLE:?}) from the queued delete, got {second:?} after \
         {elapsed:?}"
    );
    assert!(
        elapsed < SHORT_CLAIM + Duration::from_secs(2),
        "the queued delete answered after {elapsed:?}, not at once after the first delete's \
         {SHORT_CLAIM:?} wait"
    );
    s.cleanup().await;
}

/// An account other than `ACCOUNT` (an example id), for the test below.
const OTHER_ACCOUNT: &str = "210987654321";
const OTHER_TABLE: &str = "t_delete_table_concurrent_other";

/// How long the held delete waits on its claim in the test below, and how
/// long the other deletes may take.
const HELD_CLAIM: Duration = Duration::from_secs(6);
const UNRELATED_LIMIT: Duration = Duration::from_secs(3);

/// While a `DeleteTable` waits on a queue row claim holding its advisory
/// lock, a `DeleteTable` of another table in the same account and one of the
/// same table name in another account each answer `DELETING` without waiting
/// for it: the lock is keyed on the account and the table name.
#[tokio::test]
async fn deletes_of_other_tables_do_not_wait_for_a_held_delete() {
    if base_conn().is_none() {
        skip("deletes_of_other_tables_do_not_wait_for_a_held_delete");
        return;
    }
    let s = scratch().await;
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ($1, $2)")
        .bind(OTHER_ACCOUNT)
        .bind(format!("acct2-{}", s.db_name))
        .execute(&s.db)
        .await
        .expect("seed the second account");
    for (account, name) in [
        (ACCOUNT, TABLE),
        (ACCOUNT, OTHER_TABLE),
        (OTHER_ACCOUNT, TABLE),
    ] {
        s.engine
            .create_table(account, table_input(name, false))
            .await
            .expect("create a table");
    }
    set_delay(&s.db, 0.0).await;
    let releaser = hold_queue_claim(&s, ACCOUNT, TABLE, HELD_CLAIM).await;
    let engine = s.engine.clone();
    let held = tokio::spawn(async move {
        tokio::time::timeout(
            HELD_CLAIM + Duration::from_secs(30),
            engine.delete_table(ACCOUNT, delete_input()),
        )
        .await
    });
    tokio::time::sleep(SECOND_AFTER).await;
    let mut failures = Vec::new();
    for (case, account, name) in [
        ("another table in the same account", ACCOUNT, OTHER_TABLE),
        (
            "the same table name in another account",
            OTHER_ACCOUNT,
            TABLE,
        ),
    ] {
        let started = Instant::now();
        let answer = tokio::time::timeout(
            UNRELATED_LIMIT,
            s.engine.delete_table(
                account,
                DeleteTableInput {
                    table_name: name.to_owned(),
                },
            ),
        )
        .await;
        eprintln!(
            "{case}: {:?} after {:?}",
            answer.as_ref().map(|r| r.as_ref().map(|d| &d.table_status)),
            started.elapsed()
        );
        if !matches!(&answer, Ok(Ok(desc)) if desc.table_status == TableStatus::Deleting) {
            failures.push(format!(
                "{case}: expected DELETING within {UNRELATED_LIMIT:?} while \
                 the first table was held, got {answer:?}"
            ));
        }
    }
    let held = held.await.expect("the held delete's task");
    releaser.await.expect("the claim was released");
    if !matches!(&held, Ok(Ok(desc)) if desc.table_status == TableStatus::Deleting) {
        failures.push(format!("the held delete answered {held:?}"));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    s.cleanup().await;
}
