// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for how the catalog row read that starts a PostgreSQL
//! `DeleteTable` ends: an operator's cancel of the read, a refusal from it,
//! and a read whose wait budget the advisory wait has used up.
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

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_postgres::DELETE_TABLE_ROW_LOCK_TIMEOUT as ROW_LOCK_TIMEOUT;
use extenddb_storage_postgres::RESTORE_LOCK_SEED;
use fixture::{ACCOUNT, Scratch, base_conn, scratch, scratch_split, table_input};
use sqlx::PgPool;

const TABLE: &str = "t_delete_table_row_read";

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

/// The advisory-lock key text the `DeleteTable`s of `TABLE` take.
fn delete_key() -> String {
    format!("delete_table:{ACCOUNT}/{TABLE}")
}

/// Hold `TABLE`'s catalog row `FOR SHARE` from another connection, as
/// `CreateBackup` holds it until its data snapshot is pinned.
async fn hold_row_for_share(db: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut held = db.begin().await.expect("begin the hold");
    sqlx::query("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2 FOR SHARE")
        .bind(ACCOUNT)
        .bind(TABLE)
        .fetch_one(&mut *held)
        .await
        .expect("hold the row");
    held
}

/// How long after the delete is sent its row read is cancelled, and how long
/// the cancelled delete may take to answer.
const CANCEL_AFTER: Duration = Duration::from_secs(2);
const CANCEL_ANSWER_BY: Duration = Duration::from_secs(5);

/// One layout of the test below.
async fn operator_cancel_case(s: &Scratch, split: bool) -> Result<(), String> {
    let case = format!("split={split}");
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    let held = hold_row_for_share(&s.db).await;
    let engine = s.engine.clone();
    let started = Instant::now();
    let delete = tokio::spawn(async move {
        let answer = tokio::time::timeout(
            ROW_LOCK_TIMEOUT * 2,
            engine.delete_table(ACCOUNT, delete_input()),
        )
        .await;
        (answer, started.elapsed())
    });
    tokio::time::sleep(CANCEL_AFTER).await;
    // The delete's row read, waiting for the row lock. The advisory statement
    // names no FOR UPDATE, and the hold is idle in its transaction.
    let waiting: Vec<i32> = sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
         AND pid <> pg_backend_pid() AND wait_event_type = 'Lock' \
         AND query LIKE '%FOR UPDATE%'",
    )
    .fetch_all(&s.db)
    .await
    .expect("find the waiting read");
    let mut failures = Vec::new();
    if waiting.len() == 1 {
        let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
            .bind(waiting[0])
            .fetch_one(&s.db)
            .await
            .expect("cancel the read");
        if !cancelled {
            failures.push(format!("{case}: pg_cancel_backend answered false"));
        }
    } else {
        failures.push(format!(
            "{case}: expected one waiting row read, found {waiting:?}"
        ));
    }
    let (answer, elapsed) = delete.await.expect("the delete's task");
    held.rollback().await.expect("release the hold");
    eprintln!("{case}: the cancelled delete answered {answer:?} after {elapsed:?}");
    if !matches!(&answer, Ok(Err(StorageError::Internal(_)))) {
        failures.push(format!(
            "{case}: expected Internal from the cancelled read, got {answer:?} after {elapsed:?}"
        ));
    } else if elapsed > CANCEL_ANSWER_BY {
        failures.push(format!(
            "{case}: the cancelled delete answered after {elapsed:?}"
        ));
    }
    let status = table_status(&s.db).await;
    if status.as_deref() != Some("ACTIVE") {
        failures.push(format!(
            "{case}: the row was left {status:?} by the cancelled delete"
        ));
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("\n"))
    }
}

/// A `DeleteTable` whose row read waits behind a backup-like `FOR SHARE`
/// hold and is cancelled with `pg_cancel_backend` 2 s later answers
/// `Internal`, as it did before the row read was bounded: the cancel raises
/// the SQLSTATE the read's own `statement_timeout` raises, and only the
/// timeout answers `Transient` (`a_delete_behind_another_row_waiter_answers_within_the_bound`
/// pins that side). The row stays `ACTIVE`. Both layouts; every case runs
/// and each failure is reported.
#[tokio::test]
async fn an_operator_cancel_of_the_row_read_answers_internal() {
    if base_conn().is_none() {
        skip("an_operator_cancel_of_the_row_read_answers_internal");
        return;
    }
    let mut failures = Vec::new();
    for split in [false, true] {
        let s = if split {
            scratch_split().await
        } else {
            scratch().await
        };
        if let Err(failure) = operator_cancel_case(&s, split).await {
            failures.push(failure);
        }
        s.cleanup().await;
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// How many refused deletes the test below sends.
const REFUSALS: usize = 20;

/// A `DeleteTable` refused by the row read (here a `DELETING` row, refused
/// after the advisory wait) has released the advisory lock by the time it
/// answers: a lock attempt sent right after the answer, before the request's
/// connection goes back to the pool, gets it. Twenty refusals in a row.
#[tokio::test]
async fn a_refused_delete_has_released_the_delete_lock_when_it_answers() {
    if base_conn().is_none() {
        skip("a_refused_delete_has_released_the_delete_lock_when_it_answers");
        return;
    }
    let s = scratch().await;
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    sqlx::query(
        "UPDATE tables SET table_status = 'DELETING', status_transition_at = NULL \
         WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .execute(&s.db)
    .await
    .expect("mark the row DELETING");
    let mut probe =
        s.db.acquire()
            .await
            .expect("a connection for the lock attempts");
    let mut failures = Vec::new();
    for i in 0..REFUSALS {
        let answer = s.engine.delete_table(ACCOUNT, delete_input()).await;
        // No await between the answer and this attempt's send.
        let free: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, $2))")
                .bind(delete_key())
                .bind(RESTORE_LOCK_SEED)
                .fetch_one(&mut *probe)
                .await
                .expect("try the delete lock");
        if !matches!(&answer, Err(StorageError::TableBeingDeleted(n)) if n == TABLE) {
            failures.push(format!(
                "refusal {i}: expected TableBeingDeleted, got {answer:?}"
            ));
        }
        if !free {
            failures.push(format!(
                "refusal {i}: the delete lock was still held after the answer"
            ));
        }
    }
    drop(probe);
    s.cleanup().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// How long the outside session in the test below holds the delete lock (past
/// the whole budget), how much longer the row stays held, and how soon after
/// the lock is free the delete is to answer.
const KEY_HOLD: Duration = Duration::from_millis(11_750);
const ROW_HOLD_AFTER_KEY: Duration = Duration::from_secs(5);
const ANSWER_AFTER_KEY: Duration = Duration::from_millis(250);

/// A `DeleteTable` queued on the delete lock behind a session that keeps it
/// past the whole 10.25 s budget, while a backup-like session holds the row
/// `FOR SHARE` longer still: with nothing left of the budget the row read
/// runs with a 1 ms `lock_timeout`, so the delete answers `Transient` within
/// 250 ms of the lock coming free, rather than when the 500 ms least
/// `statement_timeout` runs out, and the table is left `ACTIVE`.
#[tokio::test]
async fn a_delete_with_its_budget_spent_answers_once_the_delete_lock_is_free() {
    if base_conn().is_none() {
        skip("a_delete_with_its_budget_spent_answers_once_the_delete_lock_is_free");
        return;
    }
    assert!(KEY_HOLD > ROW_LOCK_TIMEOUT + Duration::from_secs(1));
    let s = scratch().await;
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    let mut key = s.db.begin().await.expect("begin the key hold");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
        .bind(delete_key())
        .bind(RESTORE_LOCK_SEED)
        .execute(&mut *key)
        .await
        .expect("take the delete lock");
    let held = hold_row_for_share(&s.db).await;
    let key_taken = Instant::now();
    let engine = s.engine.clone();
    let delete = tokio::spawn(async move {
        let answer = tokio::time::timeout(
            KEY_HOLD + ROW_HOLD_AFTER_KEY,
            engine.delete_table(ACCOUNT, delete_input()),
        )
        .await;
        (answer, Instant::now())
    });
    tokio::time::sleep_until((key_taken + KEY_HOLD).into()).await;
    let key_freed = Instant::now();
    key.rollback().await.expect("release the delete lock");
    let (answer, answered) = delete.await.expect("the delete's task");
    held.rollback().await.expect("release the hold");
    let after_key = answered.saturating_duration_since(key_freed);
    eprintln!("the delete answered {answer:?}, {after_key:?} after the delete lock was freed");
    let mut failures = Vec::new();
    if !matches!(&answer, Ok(Err(StorageError::Transient(m))) if m.contains(TABLE)) {
        failures.push(format!(
            "expected Transient naming the table, got {answer:?} {after_key:?} after the lock \
             was freed"
        ));
    } else if after_key > ANSWER_AFTER_KEY {
        failures.push(format!(
            "the delete answered {after_key:?} after the delete lock was freed, not within \
             {ANSWER_AFTER_KEY:?}"
        ));
    }
    let status = table_status(&s.db).await;
    if status.as_deref() != Some("ACTIVE") {
        failures.push(format!("the row was left {status:?} by the refused delete"));
    }
    s.cleanup().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
