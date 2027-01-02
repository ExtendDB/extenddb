// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for several `DeleteTable`s of one table queued on
//! PostgreSQL.
//!
//! `DeleteTable`s of one table are serialized on an advisory lock, and each
//! waits for another session's lock on the table's catalog row at most what
//! is left of `DELETE_TABLE_ROW_LOCK_TIMEOUT` (10.25 s) since it started.
//! Deletes queued behind a backup's `FOR SHARE` hold therefore each answer
//! `Transient` about one bound after their own start, and deletes queued
//! behind a `DeleteTable` that commits answer from what it committed.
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

use extenddb_core::types::{DeleteTableInput, TableDescription, TableStatus};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_postgres::DELETE_TABLE_ROW_LOCK_TIMEOUT as ROW_LOCK_TIMEOUT;
use extenddb_storage_postgres::RESTORE_LOCK_SEED;
use fixture::{ACCOUNT, Scratch, base_conn, scratch, scratch_split, table_input};
use sqlx::PgPool;

const TABLE: &str = "t_delete_table_queued";

/// How long the backup-like hold lasts at most: past four bounds.
const BACKUP_HOLD: Duration = Duration::from_secs(45);

/// How many deletes queue behind the hold, and how far apart they are sent.
const QUEUED: usize = 4;
const APART: Duration = Duration::from_millis(100);

/// What a queued delete may take above the bound, for the statements around
/// its waits and a loaded runner.
const ANSWER_MARGIN: Duration = Duration::from_millis(1500);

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

type Answer = (Result<TableDescription, StorageError>, Duration);

/// Send `n` deletes of `TABLE`, `apart` from each other, each under a timeout
/// of `limit`; each answer comes with the time from its own start.
async fn queued_deletes(
    s: &Scratch,
    n: usize,
    apart: Duration,
    limit: Duration,
) -> Vec<tokio::task::JoinHandle<Option<Answer>>> {
    let mut tasks = Vec::new();
    for _ in 0..n {
        let engine = s.engine.clone();
        tasks.push(tokio::spawn(async move {
            let started = Instant::now();
            let answer =
                tokio::time::timeout(limit, engine.delete_table(ACCOUNT, delete_input())).await;
            answer.ok().map(|a| (a, started.elapsed()))
        }));
        tokio::time::sleep(apart).await;
    }
    tasks
}

/// One layout of the test below.
async fn backup_hold_case(s: &Scratch, split: bool) -> Result<(), String> {
    let case = format!("split={split}");
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    set_delay(&s.db, 0.0).await;
    // The row held FOR SHARE from another connection, as CreateBackup holds
    // it until its data snapshot is pinned.
    let mut held = s.db.begin().await.expect("begin the hold");
    sqlx::query("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 FOR SHARE")
        .bind(ACCOUNT)
        .bind(TABLE)
        .fetch_one(&mut *held)
        .await
        .expect("hold the row");
    let hold_started = Instant::now();

    let tasks = queued_deletes(s, QUEUED, APART, BACKUP_HOLD + Duration::from_secs(30)).await;
    let mut answers = Vec::new();
    for task in tasks {
        answers.push(task.await.expect("a delete's task"));
    }
    let hold_lasted = hold_started.elapsed();
    held.rollback().await.expect("release the hold");

    let mut failures = Vec::new();
    for (i, answer) in answers.iter().enumerate() {
        let Some((answer, elapsed)) = answer else {
            failures.push(format!("{case}: delete {i} did not return"));
            continue;
        };
        eprintln!("{case}: delete {i} answered {answer:?} after {elapsed:?}");
        if !matches!(answer, Err(StorageError::Transient(m)) if m.contains(TABLE)) {
            failures.push(format!(
                "{case}: delete {i}: expected Transient naming the table, got {answer:?} after \
                 {elapsed:?}"
            ));
        } else if *elapsed + Duration::from_millis(50) < ROW_LOCK_TIMEOUT
            || *elapsed > ROW_LOCK_TIMEOUT + ANSWER_MARGIN
        {
            failures.push(format!(
                "{case}: delete {i} answered after {elapsed:?}, not within {ANSWER_MARGIN:?} \
                 above the {ROW_LOCK_TIMEOUT:?} bound"
            ));
        }
    }
    if hold_lasted >= BACKUP_HOLD {
        failures.push(format!(
            "{case}: the deletes outlasted the {BACKUP_HOLD:?} hold"
        ));
    }
    let status = table_status(&s.db).await;
    if status.as_deref() != Some("ACTIVE") {
        failures.push(format!(
            "{case}: the row was left {status:?} by the refused deletes"
        ));
    }
    let after = s.engine.delete_table(ACCOUNT, delete_input()).await;
    if !matches!(&after, Ok(desc) if desc.table_status == TableStatus::Deleting) {
        failures.push(format!(
            "{case}: the delete after the hold answered {after:?}"
        ));
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n"))
    }
}

/// Four `DeleteTable`s of a table whose row a backup-like session holds
/// `FOR SHARE` far past the bound, sent 100 ms apart: each answers
/// `Transient` within the bound plus a margin of its own start, rather than
/// one bound after the delete ahead of it, and the table is left `ACTIVE`.
/// Both layouts; every case runs and each failure is reported.
#[tokio::test]
async fn deletes_queued_behind_a_backup_hold_each_answer_within_the_bound() {
    if base_conn().is_none() {
        skip("deletes_queued_behind_a_backup_hold_each_answer_within_the_bound");
        return;
    }
    let mut failures = Vec::new();
    for split in [false, true] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = backup_hold_case(&s, split).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// How many deletes queue behind the first one, how long the first one's
/// wait on a queue row claim lasts, and how soon the others follow it.
const BEHIND_FIRST: usize = 6;
const CLAIM_HOLD: Duration = Duration::from_secs(3);
const FOLLOW_AFTER: Duration = Duration::from_millis(300);
const SLOW_AHEAD: Duration = Duration::from_secs(1);

/// One layout of the test below.
async fn behind_a_delete_case(s: &Scratch, split: bool) -> Result<(), String> {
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
    // A queue row no worker claims, held as a worker's claim holds it, so the
    // first delete holds the row and the advisory lock while the others
    // queue.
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
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(CLAIM_HOLD).await;
        claim.rollback().await.expect("release the claim");
    });

    let limit = CLAIM_HOLD + Duration::from_secs(30);
    let first = queued_deletes(s, 1, FOLLOW_AFTER / 2, limit).await;
    // A session queued on the delete lock ahead of the other deletes, which
    // keeps it for SLOW_AHEAD once the first delete commits, as a slow
    // request ahead in the queue would: the first delete's own work after
    // its commit (on the separate layout, the data commit and the removal of
    // the DELETING row) has that long to finish before the queued deletes
    // read the row.
    let catalog = s.db.clone();
    let ahead = tokio::spawn(async move {
        let key = format!("delete_table:{ACCOUNT}/{TABLE}");
        let mut conn = catalog.acquire().await.expect("a connection for the queue");
        sqlx::query("SELECT pg_advisory_lock(hashtextextended($1, $2))")
            .bind(&key)
            .bind(RESTORE_LOCK_SEED)
            .execute(&mut *conn)
            .await
            .expect("queue on the delete lock");
        tokio::time::sleep(SLOW_AHEAD).await;
        sqlx::query("SELECT pg_advisory_unlock(hashtextextended($1, $2))")
            .bind(&key)
            .bind(RESTORE_LOCK_SEED)
            .execute(&mut *conn)
            .await
            .expect("leave the delete lock");
    });
    tokio::time::sleep(FOLLOW_AFTER / 2).await;
    let others = queued_deletes(s, BEHIND_FIRST, Duration::from_millis(50), limit).await;
    let mut failures = Vec::new();
    for task in first {
        match task.await.expect("the first delete's task") {
            Some((Ok(desc), _)) if desc.table_status == TableStatus::Deleting => {}
            other => failures.push(format!("{case}: the first delete answered {other:?}")),
        }
    }
    releaser.await.expect("the claim was released");
    ahead.await.expect("the session ahead in the queue");
    // The service answers a DeleteTable of a table being deleted with
    // ResourceInUseException; main answers every queued delete this way on
    // the separate layout, where the row stays DELETING until the data
    // commit, and with ResourceNotFoundException on the shared layout, where
    // the first delete removes the row in its commit.
    for (i, task) in others.into_iter().enumerate() {
        let answer = task.await.expect("a queued delete's task");
        eprintln!("{case}: queued delete {i} answered {answer:?}");
        let as_expected = match &answer {
            Some((Err(StorageError::TableBeingDeleted(n)), _)) => split && n == TABLE,
            Some((Err(StorageError::TableNotFound(n)), _)) => !split && n == TABLE,
            _ => false,
        };
        if !as_expected {
            failures.push(format!(
                "{case}: queued delete {i}: expected {}, got {answer:?}",
                if split {
                    "TableBeingDeleted"
                } else {
                    "TableNotFound"
                }
            ));
        }
    }
    // The row is removed once the queued deletes are done.
    let removed_by = Instant::now() + Duration::from_secs(5);
    while table_status(&s.db).await.is_some() {
        if Instant::now() > removed_by {
            failures.push(format!(
                "{case}: the row was still there 5 s after the answers"
            ));
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n"))
    }
}

/// A first `DeleteTable` that waits on a queue row claim while six more
/// `DeleteTable`s of the table queue behind it, behind a session that keeps
/// the delete lock 1 s after the first one commits: every
/// queued delete answers `TableBeingDeleted` on the separate data database
/// layout and `TableNotFound` on the shared layout. Both layouts; every case
/// runs and each failure is reported.
#[tokio::test]
async fn deletes_queued_behind_a_delete_answer_from_what_it_committed() {
    if base_conn().is_none() {
        skip("deletes_queued_behind_a_delete_answer_from_what_it_committed");
        return;
    }
    let mut failures = Vec::new();
    for split in [false, true] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = behind_a_delete_case(&s, split).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// How long the other row waiter in the test below waits before it gives up,
/// and how long after it the delete is sent.
const OTHER_WAITER_GIVES_UP: Duration = Duration::from_secs(3);
const DELETE_AFTER: Duration = Duration::from_millis(500);

/// One layout of the test below.
async fn behind_a_row_waiter_case(s: &Scratch, split: bool) -> Result<(), String> {
    let case = format!("split={split}");
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    set_delay(&s.db, 0.0).await;
    let mut held = s.db.begin().await.expect("begin the hold");
    sqlx::query("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 FOR SHARE")
        .bind(ACCOUNT)
        .bind(TABLE)
        .fetch_one(&mut *held)
        .await
        .expect("hold the row");
    // A session that waits for the row FOR UPDATE, as an UpdateTable does,
    // and gives up after OTHER_WAITER_GIVES_UP. While it waits it holds the
    // row's tuple lock, which the delete then waits for first.
    let base = base_conn().expect("checked by the caller");
    let other = tokio::spawn({
        let url = format!("{base}/{}", s.db_name);
        async move {
            use sqlx::Connection;
            let mut conn = sqlx::PgConnection::connect(&url)
                .await
                .expect("connect the other waiter");
            let mut tx = conn.begin().await.expect("begin the other waiter");
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SET LOCAL lock_timeout = '{}ms'",
                OTHER_WAITER_GIVES_UP.as_millis()
            )))
            .execute(&mut *tx)
            .await
            .expect("bound the other waiter");
            sqlx::query(
                "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 \
                 FOR UPDATE",
            )
            .bind(ACCOUNT)
            .bind(TABLE)
            .fetch_one(&mut *tx)
            .await
            .is_err()
        }
    });
    tokio::time::sleep(DELETE_AFTER).await;
    let started = Instant::now();
    let answer =
        tokio::time::timeout(BACKUP_HOLD, s.engine.delete_table(ACCOUNT, delete_input())).await;
    let elapsed = started.elapsed();
    let other_gave_up = other.await.expect("the other waiter's task");
    held.rollback().await.expect("release the hold");
    eprintln!("{case}: the delete answered {answer:?} after {elapsed:?}");
    let mut failures = Vec::new();
    if !other_gave_up {
        failures.push(format!("{case}: the other waiter got the row"));
    }
    if !matches!(&answer, Ok(Err(StorageError::Transient(m))) if m.contains(TABLE)) {
        failures.push(format!(
            "{case}: expected Transient naming the table, got {answer:?} after {elapsed:?}"
        ));
    } else if elapsed > ROW_LOCK_TIMEOUT + ANSWER_MARGIN {
        failures.push(format!(
            "{case}: the delete answered after {elapsed:?}, not within {ANSWER_MARGIN:?} above \
             the {ROW_LOCK_TIMEOUT:?} bound"
        ));
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n"))
    }
}

/// A `DeleteTable` of a table whose row a backup-like session holds
/// `FOR SHARE` far past the bound, sent while another session waits for the
/// row `FOR UPDATE` and gives up 2.5 s later: the delete first waits for that
/// session's tuple lock and then for the holder, and still answers
/// `Transient` within the bound plus a margin of its start. Both layouts;
/// every case runs and each failure is reported.
#[tokio::test]
async fn a_delete_behind_another_row_waiter_answers_within_the_bound() {
    if base_conn().is_none() {
        skip("a_delete_behind_another_row_waiter_answers_within_the_bound");
        return;
    }
    let mut failures = Vec::new();
    for split in [false, true] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = behind_a_row_waiter_case(&s, split).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
