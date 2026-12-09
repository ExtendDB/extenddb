// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token statement of a TransactWriteItems that waits on a concurrent
//! send of the same token (#1718). The concurrent send holds its token row
//! in an open transaction; the tested send's statement waits on the row's
//! lock, the concurrent send commits, and the tested send must answer as a
//! replay, not insert the token and apply the transaction again.

use std::time::Duration;

use extenddb_storage::error::StorageError;
use sqlx::postgres::PgPoolOptions;

use super::tx_helpers::check_idempotency_token_passes;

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
            .max_connections(4)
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
async fn scratch(tag: &str) -> Option<(sqlx::PgPool, String)> {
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

async fn drop_schema(pool: sqlx::PgPool, schema: &str) {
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
        matches!(answer, Err(StorageError::IdempotentReplay)),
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
