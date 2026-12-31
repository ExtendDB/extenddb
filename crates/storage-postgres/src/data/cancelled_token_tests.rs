// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The record and the check of a cancelled token on a scratch database.

use std::time::Duration;

use extenddb_storage::error::StorageError;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use super::super::tx_helpers::check_idempotency_token_in_tx;
use super::record_cancelled;

const ACCOUNT: &str = "000000000000";
const TOKEN: &str = "tok";

/// A scratch database with the token table, or `None` to skip. With
/// `EXTENDDB_TEST_PG_REQUIRED` set to any value but `0`, a job that must reach
/// a server fails here instead.
struct Scratch {
    pool: PgPool,
    admin: PgPool,
    name: String,
}

impl Scratch {
    async fn new() -> Option<Self> {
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
        let base = base.trim().trim_end_matches('/').to_owned();
        let admin = PgPoolOptions::new()
            .max_connections(1)
            .connect(&format!("{base}/postgres"))
            .await
            .expect("connect to the server");
        let name = format!("t1758_{}", uuid::Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&admin)
            .await
            .expect("create the database");
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&format!("{base}/{name}"))
            .await
            .expect("connect to the database");
        sqlx::query(
            "CREATE TABLE idempotency_tokens (account_id TEXT NOT NULL, token TEXT NOT NULL, \
             fingerprint TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), \
             PRIMARY KEY (account_id, token))",
        )
        .execute(&pool)
        .await
        .expect("create the table");
        Some(Self { pool, admin, name })
    }

    async fn drop_database(self) {
        self.pool.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS {} WITH (FORCE)",
            self.name
        )))
        .execute(&self.admin)
        .await
        .expect("drop the database");
    }

    async fn row(&self) -> (String, f64) {
        sqlx::query_as(
            "SELECT fingerprint, EXTRACT(EPOCH FROM created_at)::FLOAT8 \
             FROM idempotency_tokens WHERE token = $1",
        )
        .bind(TOKEN)
        .fetch_one(&self.pool)
        .await
        .expect("the token row")
    }

    async fn age(&self, seconds: i32) {
        sqlx::query(
            "UPDATE idempotency_tokens SET created_at = NOW() - make_interval(secs => $1) \
             WHERE token = $2",
        )
        .bind(seconds)
        .bind(TOKEN)
        .execute(&self.pool)
        .await
        .expect("age the row");
    }

    async fn record(&self, fingerprint: &str) {
        record_cancelled(&self.pool, ACCOUNT, TOKEN, fingerprint)
            .await
            .expect("record");
    }

    async fn check(&self, fingerprint: &str, commit: bool) -> Result<(), StorageError> {
        let mut tx = self.pool.begin().await.expect("begin");
        let r = check_idempotency_token_in_tx(&mut tx, ACCOUNT, TOKEN, fingerprint).await;
        if commit {
            tx.commit().await.expect("commit");
        } else {
            tx.rollback().await.expect("rollback");
        }
        r
    }
}

#[tokio::test]
async fn a_record_keeps_a_live_row_and_restarts_only_its_own_window() {
    let Some(db) = Scratch::new().await else {
        return;
    };
    db.record("fpA").await;
    let first = db.row().await;
    assert_eq!(first.0, "cancelled:fpA");

    // A live row of other parameters stays, with its time.
    db.record("fpB").await;
    assert_eq!(db.row().await, first);

    // The same parameters cancelled again start the window again.
    tokio::time::sleep(Duration::from_millis(20)).await;
    db.record("fpA").await;
    let again = db.row().await;
    assert_eq!(again.0, "cancelled:fpA");
    assert!(again.1 > first.1, "{again:?} {first:?}");

    // A committed row of the same parameters stays.
    db.check("fpA", true).await.expect("commit takes it");
    assert_eq!(db.row().await.0, "fpA");
    db.record("fpA").await;
    assert_eq!(db.row().await.0, "fpA");

    // A row older than the window gives way to any other parameters.
    db.age(601).await;
    db.record("fpB").await;
    assert_eq!(db.row().await.0, "cancelled:fpB");
    db.drop_database().await;
}

#[tokio::test]
async fn a_cancelled_token_refuses_other_parameters_for_ten_minutes() {
    let Some(db) = Scratch::new().await else {
        return;
    };
    db.record("fpA").await;
    assert!(matches!(
        db.check("fpB", true).await,
        Err(StorageError::IdempotentMismatch)
    ));
    db.age(599).await;
    assert!(matches!(
        db.check("fpB", true).await,
        Err(StorageError::IdempotentMismatch)
    ));
    db.age(601).await;
    db.check("fpB", true).await.expect("the window is over");
    assert_eq!(db.row().await.0, "fpB");
    db.drop_database().await;
}

/// Whether a backend waits on a lock, polled until it does or 10 s pass.
async fn a_backend_waits(db: &Scratch) -> bool {
    for _ in 0..200 {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock')",
        )
        .fetch_one(&db.pool)
        .await
        .expect("read pg_stat_activity");
        if waiting {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

#[tokio::test]
async fn a_send_that_waited_on_a_cancelled_send_never_commits_without_its_token() {
    let Some(db) = Scratch::new().await else {
        return;
    };
    // Send A holds the new token in its transaction. Send B, with other
    // parameters, waits on it, and so does A's record of the cancelled token.
    // When A cancels, the record can commit before B's statement continues.
    // B must then answer the mismatch: a B that commits has to hold the token.
    // Which of the two goes first is up to the server, so the round repeats.
    let mut mismatches = 0;
    for round in 0..40 {
        let token = format!("race-{round}");
        let mut a = db.pool.begin().await.expect("begin");
        check_idempotency_token_in_tx(&mut a, ACCOUNT, &token, "fpA")
            .await
            .expect("A takes the token");
        let pool = db.pool.clone();
        let t = token.clone();
        let b = tokio::spawn(async move {
            let mut tx = pool.begin().await.expect("begin");
            let r = check_idempotency_token_in_tx(&mut tx, ACCOUNT, &t, "fpB").await;
            tx.commit().await.expect("commit");
            r
        });
        let pool = db.pool.clone();
        let t = token.clone();
        let record = tokio::spawn(async move {
            record_cancelled(&pool, ACCOUNT, &t, "fpA")
                .await
                .expect("record");
        });
        assert!(a_backend_waits(&db).await, "B did not wait on A");
        a.rollback().await.expect("A cancels");
        record.await.expect("record");
        let answer = b.await.expect("B");
        let stored: String =
            sqlx::query_scalar("SELECT fingerprint FROM idempotency_tokens WHERE token = $1")
                .bind(&token)
                .fetch_one(&db.pool)
                .await
                .expect("the token row");
        match answer {
            Ok(()) => assert_eq!(
                stored, "fpB",
                "round {round}: B committed and lost its token"
            ),
            Err(StorageError::IdempotentMismatch) => {
                assert_eq!(stored, "cancelled:fpA", "round {round}");
                mismatches += 1;
            }
            other => panic!("round {round}: {other:?}"),
        }
    }
    eprintln!("mismatches: {mismatches} of 40");
    db.drop_database().await;
}

#[tokio::test]
async fn a_send_that_waited_on_the_same_parameters_replays_their_commit() {
    let Some(db) = Scratch::new().await else {
        return;
    };
    // Send X takes the cancelled token of its own parameters and holds it.
    // Send Y, with the same parameters, waits on it, and reads the cancelled
    // row in its snapshot. X commits, and Y must replay X's commit.
    db.record("fpA").await;
    let mut x = db.pool.begin().await.expect("begin");
    check_idempotency_token_in_tx(&mut x, ACCOUNT, TOKEN, "fpA")
        .await
        .expect("X takes the token");
    let pool = db.pool.clone();
    let y = tokio::spawn(async move {
        let mut tx = pool.begin().await.expect("begin");
        let r = check_idempotency_token_in_tx(&mut tx, ACCOUNT, TOKEN, "fpA").await;
        tx.rollback().await.expect("rollback");
        r
    });
    assert!(a_backend_waits(&db).await, "Y did not wait on X");
    x.commit().await.expect("X commits");
    let answer = y.await.expect("Y");
    assert!(
        matches!(answer, Err(StorageError::IdempotentReplay { .. })),
        "{answer:?}"
    );
    db.drop_database().await;
}
