// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token check of a TransactWriteItems while a concurrent send of the
//! same token is open (#1718). The check answers TransactionInProgress, or
//! IdempotentMismatch for another fingerprint, without waiting for the
//! concurrent send; once that send commits a send replays, and once it
//! rolls back a send runs. The token statement alone, which the check runs
//! only when no open send holds the token, waits on the row's lock, and a
//! send whose statement waited on a commit must answer as a replay, not
//! insert the token and apply the transaction again.

use std::time::Duration;

use extenddb_storage::error::StorageError;
use sqlx::postgres::PgPoolOptions;

use super::tx_token::{
    TOKEN_LOCK_SEED, check_idempotency_token_in_tx, check_idempotency_token_passes, test_pause,
    token_holder, token_lock_keys,
};

/// A pool on the server's maintenance database whose sessions use the
/// schema `schema`, or `None` to skip. With `EXTENDDB_TEST_PG_REQUIRED` set
/// to any value but `0`, a job that must reach a server fails here instead.
async fn pool(schema: &str) -> Option<sqlx::PgPool> {
    let base = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").unwrap_or_default();
    if base.trim().is_empty() {
        let required =
            std::env::var("EXTENDDB_TEST_PG_REQUIRED").is_ok_and(|v| !v.is_empty() && v != "0");
        assert!(
            !required,
            "EXTENDDB_TEST_PG_CONNECTION_STRING is not set, and EXTENDDB_TEST_PG_REQUIRED \
             says this job must reach a PostgreSQL server"
        );
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return None;
    }
    let url = format!("{}/postgres", base.trim().trim_end_matches('/'));
    let set_path = format!("SET search_path TO {schema}");
    Some(
        PgPoolOptions::new()
            .max_connections(10)
            .after_connect(move |conn, _| {
                let set_path = set_path.clone();
                Box::pin(async move {
                    sqlx::query(sqlx::AssertSqlSafe(set_path))
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .expect("connect to the server"),
    )
}

/// A schema of the test's own with the catalog's `idempotency_tokens` table.
pub(super) async fn scratch(tag: &str) -> Option<(sqlx::PgPool, String)> {
    let schema = format!("token_{tag}_{}", uuid::Uuid::new_v4().simple());
    let pool = pool(&schema).await?;
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .expect("create schema");
    sqlx::query(
        "CREATE TABLE idempotency_tokens (account_id TEXT NOT NULL, token TEXT NOT NULL, \
         fingerprint TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), \
         PRIMARY KEY (account_id, token))",
    )
    .execute(&pool)
    .await
    .expect("create table");
    Some((pool, schema))
}

/// The answer of a send whose token statement waits on a concurrent send's
/// uncommitted row, with `passes` runs of the statement, once the
/// concurrent send commits.
async fn answer_after_a_concurrent_commit(
    pool: &sqlx::PgPool,
    passes: usize,
) -> Result<(), StorageError> {
    let mut holder = pool.begin().await.expect("begin the concurrent send");
    check_idempotency_token_passes(&mut holder, "111111111111", "tok", "fp", passes)
        .await
        .expect("the concurrent send inserts the token");
    let (pid_tx, pid_rx) = tokio::sync::oneshot::channel::<i32>();
    let waiter = {
        let pool = pool.clone();
        tokio::spawn(async move {
            let mut tx = pool.begin().await.expect("begin the tested send");
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *tx)
                .await
                .expect("backend pid");
            pid_tx.send(pid).expect("send pid");
            let answer =
                check_idempotency_token_passes(&mut tx, "111111111111", "tok", "fp", passes).await;
            tx.rollback().await.expect("rollback");
            answer
        })
    };
    // The tested send's statement is waiting on the row's lock once its
    // backend shows a lock wait in pg_stat_activity.
    let pid = pid_rx.await.expect("the tested send's pid");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE pid = $1 AND wait_event_type = 'Lock')",
        )
        .bind(pid)
        .fetch_one(pool)
        .await
        .expect("read pg_stat_activity");
        if waiting {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tested send never waited"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    holder.commit().await.expect("commit the concurrent send");
    waiter.await.expect("join")
}

pub(super) async fn drop_schema(pool: sqlx::PgPool, schema: &str) {
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await
        .expect("drop schema");
    pool.close().await;
}

#[tokio::test]
async fn a_send_that_waited_on_a_committed_token_replays() {
    let Some((pool, schema)) = scratch("replay").await else {
        return;
    };
    let answer = answer_after_a_concurrent_commit(&pool, 3).await;
    assert!(
        matches!(
            answer,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "{answer:?}"
    );
    drop_schema(pool, &schema).await;
}

/// With one pass, the statement that waited neither inserts nor reads a
/// row, and the send answers Transient instead of applying the transaction.
#[tokio::test]
async fn a_send_whose_passes_end_without_a_row_answers_transient() {
    let Some((pool, schema)) = scratch("transient").await else {
        return;
    };
    let answer = answer_after_a_concurrent_commit(&pool, 1).await;
    assert!(
        matches!(answer, Err(StorageError::Transient(_))),
        "{answer:?}"
    );
    drop_schema(pool, &schema).await;
}

/// A fingerprint as the engine computes one: 16 hex characters.
pub(super) const FP_A: &str = "0123456789abcdef";
/// Another fingerprint of the same length.
pub(super) const FP_B: &str = "fedcba9876543210";
/// The account of the tests.
pub(super) const ACCOUNT: &str = "111111111111";

/// The answer of the token check of a send of `token` and `fingerprint` in
/// `account`, in a transaction of its own that stays open `hold` after the
/// check, as a send's does while it writes, and then rolls back. Fails the
/// test when the check waits longer than 10 s, as it waits on an open
/// holder without the advisory locks.
pub(super) async fn send(
    pool: &sqlx::PgPool,
    account: &str,
    token: &str,
    fingerprint: &str,
    hold: Duration,
) -> Result<(), StorageError> {
    let mut tx = pool.begin().await.expect("begin");
    let answer = tokio::time::timeout(
        Duration::from_secs(10),
        check_idempotency_token_in_tx(&mut tx, account, token, fingerprint),
    )
    .await
    .expect("the check waited on the open send");
    tokio::time::sleep(hold).await;
    tx.rollback().await.expect("rollback");
    answer
}

async fn check(pool: &sqlx::PgPool, token: &str, fingerprint: &str) -> Result<(), StorageError> {
    send(pool, ACCOUNT, token, fingerprint, Duration::ZERO).await
}

/// A send while another holds the token answers TransactionInProgress at
/// once, a send with another fingerprint IdempotentMismatch; after the
/// holder commits, the same request replays.
#[tokio::test]
async fn a_send_while_the_token_is_held_answers_in_progress() {
    let Some((pool, schema)) = scratch("held").await else {
        return;
    };
    // Advisory locks span the database, so each test has a token of its own.
    let token = format!("tok-{schema}");
    let mut holder = pool.begin().await.expect("begin the holder");
    check_idempotency_token_in_tx(&mut holder, ACCOUNT, &token, FP_A)
        .await
        .expect("the holder inserts the token");
    let same = check(&pool, &token, FP_A).await;
    assert!(
        matches!(same, Err(StorageError::TransactionInProgress)),
        "same request: {same:?}"
    );
    let other = check(&pool, &token, FP_B).await;
    assert!(
        matches!(other, Err(StorageError::IdempotentMismatch)),
        "other request: {other:?}"
    );
    holder.commit().await.expect("commit the holder");
    let replay = check(&pool, &token, FP_A).await;
    assert!(
        matches!(
            replay,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "after the commit: {replay:?}"
    );
    drop_schema(pool, &schema).await;
}

/// After the holder rolls back, the token is free: a send inserts it.
#[tokio::test]
async fn a_send_after_the_holder_rolled_back_runs() {
    let Some((pool, schema)) = scratch("rolled").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let mut holder = pool.begin().await.expect("begin the holder");
    check_idempotency_token_in_tx(&mut holder, ACCOUNT, &token, FP_A)
        .await
        .expect("the holder inserts the token");
    holder.rollback().await.expect("roll the holder back");
    let after = check(&pool, &token, FP_A).await;
    assert!(after.is_ok(), "after the rollback: {after:?}");
    drop_schema(pool, &schema).await;
}

/// The locks are per account: while a send holds a token in one account, a
/// send of the same token in another account takes it and runs.
#[tokio::test]
async fn a_token_held_in_another_account_does_not_hold_this_one() {
    let Some((pool, schema)) = scratch("account").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let mut holder = pool.begin().await.expect("begin the holder");
    check_idempotency_token_in_tx(&mut holder, ACCOUNT, &token, FP_A)
        .await
        .expect("the holder inserts the token");
    let other = send(&pool, "222222222222", &token, FP_A, Duration::ZERO).await;
    assert!(other.is_ok(), "the other account: {other:?}");
    holder.rollback().await.expect("roll the holder back");
    drop_schema(pool, &schema).await;
}

/// A backend whose transaction is ending can show the token lock after it
/// released its request lock. Here a backend holds the token lock and no
/// request lock. A send of any fingerprint then answers
/// TransactionInProgress, never IdempotentMismatch: a holder without a
/// request lock carries no request to compare.
#[tokio::test]
async fn a_holder_seen_without_a_request_lock_answers_in_progress() {
    let Some((pool, schema)) = scratch("ending").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let (_, token_key) = token_lock_keys(ACCOUNT, &token, FP_A);
    let mut ending = pool.begin().await.expect("begin the ending holder");
    let taken: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(&token_key)
            .bind(TOKEN_LOCK_SEED)
            .fetch_one(&mut *ending)
            .await
            .expect("take the token lock");
    assert!(taken);
    for fingerprint in [FP_A, FP_B] {
        let answer = check(&pool, &token, fingerprint).await;
        assert!(
            matches!(answer, Err(StorageError::TransactionInProgress)),
            "{fingerprint}: {answer:?}"
        );
    }
    ending.rollback().await.expect("roll the holder back");
    drop_schema(pool, &schema).await;
}

/// Advisory locks are per database, and so is the holder lookup: a backend
/// in another database of the server that holds the same token and request
/// keys is no holder here.
#[tokio::test]
async fn a_holder_in_another_database_is_no_holder_here() {
    let Some((pool, schema)) = scratch("otherdb").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let other_db = format!("token_other_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {other_db}")))
        .execute(&pool)
        .await
        .expect("create the other database");
    let base = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").expect("connection string");
    let other = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{}/{other_db}", base.trim().trim_end_matches('/')))
        .await
        .expect("connect to the other database");
    let (request_b, token_key) = token_lock_keys(ACCOUNT, &token, FP_B);
    let (request_a, _) = token_lock_keys(ACCOUNT, &token, FP_A);
    let mut there = other.begin().await.expect("begin in the other database");
    for (key, lock) in [
        (&request_b, "pg_advisory_xact_lock_shared"),
        (&token_key, "pg_advisory_xact_lock"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {lock}(hashtextextended($1, $2))"
        )))
        .bind(key)
        .bind(TOKEN_LOCK_SEED)
        .execute(&mut *there)
        .await
        .expect("lock in the other database");
    }
    let mut here = pool.begin().await.expect("begin here");
    let holder = token_holder(&mut here, &token_key, &request_a)
        .await
        .expect("read pg_locks");
    assert_eq!(holder, None);
    here.rollback().await.expect("rollback here");
    there.rollback().await.expect("rollback there");
    other.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {other_db}")))
        .execute(&pool)
        .await
        .expect("drop the other database");
    drop_schema(pool, &schema).await;
}

/// The answer of a send of `paused_fp` that read no committed row while a
/// first send of `first_fp` held the token, after the first send committed
/// and a later send of `later_fp` took the token only to read the committed
/// row: its own request lock, then the token lock.
async fn answer_after_the_commit_with_a_later_holder(
    tag: &str,
    first_fp: &'static str,
    paused_fp: &'static str,
    later_fp: &'static str,
) -> Option<Result<(), StorageError>> {
    let (pool, schema) = scratch(tag).await?;
    let token = format!("tok-{schema}");
    let mut first = pool.begin().await.expect("begin the first send");
    check_idempotency_token_in_tx(&mut first, ACCOUNT, &token, first_fp)
        .await
        .expect("the first send takes the token");
    let pause = test_pause::arm(&token);
    // The send's deadline also covers its pause, the first send's commit and
    // the later send's locks, so it is wider than `send`'s: the test pins the
    // order of the answers, and a send that waits on the later holder, which
    // stays open until the send answers, still fails at it.
    let paused = {
        let (pool, token) = (pool.clone(), token.clone());
        tokio::spawn(async move {
            let mut tx = pool.begin().await.expect("begin the paused send");
            let answer = tokio::time::timeout(
                Duration::from_secs(60),
                check_idempotency_token_in_tx(&mut tx, ACCOUNT, &token, paused_fp),
            )
            .await
            .expect("the paused send waited on the later send");
            tx.rollback().await.expect("rollback the paused send");
            answer
        })
    };
    tokio::time::timeout(Duration::from_secs(10), pause.reached.notified())
        .await
        .expect("the send reached its pause");
    first.commit().await.expect("commit the first send");
    let (request_key, token_key) = token_lock_keys(ACCOUNT, &token, later_fp);
    let mut later = pool.begin().await.expect("begin the later send");
    for (key, lock) in [
        (&request_key, "pg_advisory_xact_lock_shared"),
        (&token_key, "pg_advisory_xact_lock"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {lock}(hashtextextended($1, $2))"
        )))
        .bind(key)
        .bind(TOKEN_LOCK_SEED)
        .execute(&mut *later)
        .await
        .expect("lock as the later send");
    }
    pause.release.notify_one();
    let answer = paused.await.expect("join");
    later.rollback().await.expect("rollback the later send");
    drop_schema(pool, &schema).await;
    Some(answer)
}

/// A send of another request that finds such a later holder of its own
/// request answers IdempotentMismatch from the committed row, not
/// TransactionInProgress.
#[tokio::test]
async fn a_send_after_the_commit_answers_from_the_row_not_from_a_later_holder() {
    let Some(answer) = answer_after_the_commit_with_a_later_holder("later", FP_A, FP_B, FP_B).await
    else {
        return;
    };
    assert!(
        matches!(answer, Err(StorageError::IdempotentMismatch)),
        "{answer:?}"
    );
}

/// A send of the committed request that finds a later holder of the same
/// request replays from the committed row.
#[tokio::test]
async fn a_send_of_the_committed_request_after_the_commit_replays() {
    let Some(answer) = answer_after_the_commit_with_a_later_holder("same", FP_B, FP_B, FP_B).await
    else {
        return;
    };
    assert!(
        matches!(
            answer,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "{answer:?}"
    );
}

/// A replay and a mismatch of a committed token answer from the row and
/// take no advisory lock.
#[tokio::test]
async fn a_committed_token_answers_without_an_advisory_lock() {
    let Some((pool, schema)) = scratch("nolock").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let mut first = pool.begin().await.expect("begin the first send");
    check_idempotency_token_in_tx(&mut first, ACCOUNT, &token, FP_A)
        .await
        .expect("the first send takes the token");
    first.commit().await.expect("commit the first send");
    for (fingerprint, expected) in [(FP_A, "replay"), (FP_B, "mismatch")] {
        let mut tx = pool.begin().await.expect("begin");
        let answer = check_idempotency_token_in_tx(&mut tx, ACCOUNT, &token, fingerprint).await;
        let held: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("read pg_locks");
        tx.rollback().await.expect("rollback");
        let answered = match expected {
            "replay" => matches!(
                answer,
                Err(StorageError::IdempotentReplay {
                    created_at: Some(_)
                })
            ),
            _ => matches!(answer, Err(StorageError::IdempotentMismatch)),
        };
        assert!(answered, "{expected}: {answer:?}");
        assert_eq!(held, 0, "{expected}: advisory locks held {held}");
    }
    drop_schema(pool, &schema).await;
}
