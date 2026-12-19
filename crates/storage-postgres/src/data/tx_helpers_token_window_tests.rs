// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The ten minute window of a committed `ClientRequestToken` and the bound
//! of passes a send makes while the token holder it reads is ending
//! (#1718).

use std::time::Duration;

use extenddb_storage::error::StorageError;

use super::tx_helpers_token_tests::{ACCOUNT, FP_A, FP_B, drop_schema, scratch, send};
use super::tx_token::{
    TOKEN_LOCK_SEED, check_idempotency_token_in_tx, delete_expired_tokens, test_pause,
    token_lock_keys,
};
use crate::workers::TOKEN_CLEANUP_AGE_SECS;

/// Set the creation time of the token's committed row to `age` ago.
async fn age_row(pool: &sqlx::PgPool, token: &str, age: &str) {
    let updated = sqlx::query(
        "UPDATE idempotency_tokens SET created_at = NOW() - $3::interval \
         WHERE account_id = $1 AND token = $2",
    )
    .bind(ACCOUNT)
    .bind(token)
    .bind(age)
    .execute(pool)
    .await
    .expect("age the committed row")
    .rows_affected();
    assert_eq!(updated, 1, "{age}");
}

/// A committed token answers from its row for ten minutes: 9 min 50 s
/// after the commit the same request replays and another request answers
/// IdempotentMismatch. 10 min 10 s after it, both run as new requests, and
/// the one that commits holds the token from then on.
#[tokio::test]
async fn a_committed_token_answers_from_its_row_for_ten_minutes() {
    let Some((pool, schema)) = scratch("window").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let mut first = pool.begin().await.expect("begin the first send");
    check_idempotency_token_in_tx(&mut first, ACCOUNT, &token, FP_A)
        .await
        .expect("the first send takes the token");
    first.commit().await.expect("commit the first send");

    age_row(&pool, &token, "9 minutes 50 seconds").await;
    let replay = send(&pool, ACCOUNT, &token, FP_A, Duration::ZERO).await;
    assert!(
        matches!(
            replay,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "same request at 9 min 50 s: {replay:?}"
    );
    let mismatch = send(&pool, ACCOUNT, &token, FP_B, Duration::ZERO).await;
    assert!(
        matches!(mismatch, Err(StorageError::IdempotentMismatch)),
        "other request at 9 min 50 s: {mismatch:?}"
    );

    age_row(&pool, &token, "10 minutes 10 seconds").await;
    for fingerprint in [FP_A, FP_B] {
        let new_run = send(&pool, ACCOUNT, &token, fingerprint, Duration::ZERO).await;
        assert!(new_run.is_ok(), "{fingerprint} at 10 min 10 s: {new_run:?}");
    }
    let mut second = pool.begin().await.expect("begin the second send");
    check_idempotency_token_in_tx(&mut second, ACCOUNT, &token, FP_B)
        .await
        .expect("the second send takes the expired token");
    second.commit().await.expect("commit the second send");
    let after = send(&pool, ACCOUNT, &token, FP_B, Duration::ZERO).await;
    assert!(
        matches!(
            after,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "the second request after its commit: {after:?}"
    );
    drop_schema(pool, &schema).await;
}

/// The cleanup worker keeps a committed row for the token's window: the
/// cleanup at the worker's age leaves a row 9 min 50 s old, which the same
/// request still replays from, and deletes one 10 min 10 s old.
#[tokio::test]
async fn the_cleanup_worker_keeps_a_committed_token_for_its_window() {
    let Some((pool, schema)) = scratch("cleanup").await else {
        return;
    };
    let token = format!("tok-{schema}");
    let mut first = pool.begin().await.expect("begin the first send");
    check_idempotency_token_in_tx(&mut first, ACCOUNT, &token, FP_A)
        .await
        .expect("the first send takes the token");
    first.commit().await.expect("commit the first send");

    age_row(&pool, &token, "9 minutes 50 seconds").await;
    let deleted = delete_expired_tokens(&pool, TOKEN_CLEANUP_AGE_SECS)
        .await
        .expect("cleanup at 9 min 50 s");
    assert_eq!(deleted, 0, "rows deleted at 9 min 50 s");
    let replay = send(&pool, ACCOUNT, &token, FP_A, Duration::ZERO).await;
    assert!(
        matches!(
            replay,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "same request after the cleanup at 9 min 50 s: {replay:?}"
    );

    age_row(&pool, &token, "10 minutes 10 seconds").await;
    let deleted = delete_expired_tokens(&pool, TOKEN_CLEANUP_AGE_SECS)
        .await
        .expect("cleanup at 10 min 10 s");
    assert_eq!(deleted, 1, "rows deleted at 10 min 10 s");
    drop_schema(pool, &schema).await;
}

/// The answer of a send of FP_A while another backend holds the token lock
/// and no request lock, as a holder that is ending shows, until the
/// holder takes the request lock of FP_B before the send's pass
/// `request_pass` (counted from 1). The send pauses after its committed
/// read on every pass, and the holder's locks change only during a pause,
/// so pass `request_pass` is the first to read the holder with a request.
async fn answer_with_a_request_from_pass(request_pass: usize) -> Option<Result<(), StorageError>> {
    let (pool, schema) = scratch(&format!("passes{request_pass}")).await?;
    let token = format!("tok-{schema}");
    let (request_b, token_key) = token_lock_keys(ACCOUNT, &token, FP_B);
    let mut holder = pool.begin().await.expect("begin the holder");
    let taken: bool =
        sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(&token_key)
            .bind(TOKEN_LOCK_SEED)
            .fetch_one(&mut *holder)
            .await
            .expect("take the token lock");
    assert!(taken);
    let mut pause = test_pause::arm(&token);
    let mut paused = {
        let (pool, token) = (pool.clone(), token.clone());
        tokio::spawn(async move { send(&pool, ACCOUNT, &token, FP_A, Duration::ZERO).await })
    };
    let mut pass = 1;
    let answer = loop {
        let reached = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                () = pause.reached.notified() => None,
                answer = &mut paused => Some(answer.expect("join")),
            }
        })
        .await
        .expect("the send reached its pause or answered");
        if let Some(answer) = reached {
            break answer;
        }
        if pass == request_pass {
            sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, $2))")
                .bind(&request_b)
                .bind(TOKEN_LOCK_SEED)
                .execute(&mut *holder)
                .await
                .expect("take the request lock of FP_B as the holder");
        }
        let next = test_pause::arm(&token);
        pause.release.notify_one();
        pause = next;
        pass += 1;
    };
    test_pause::disarm(&token);
    holder.rollback().await.expect("roll the holder back");
    drop_schema(pool, &schema).await;
    Some(answer)
}

/// A send reads the holder on four passes: a holder that shows the request
/// lock of another request on the fourth read answers IdempotentMismatch.
#[tokio::test]
async fn a_holder_that_shows_its_request_on_the_fourth_pass_is_read() {
    let Some(answer) = answer_with_a_request_from_pass(4).await else {
        return;
    };
    assert!(
        matches!(answer, Err(StorageError::IdempotentMismatch)),
        "{answer:?}"
    );
}

/// After four passes that read a holder without a request lock, a send
/// answers TransactionInProgress and reads the holder no more.
#[tokio::test]
async fn a_send_stops_after_four_passes_of_an_ending_holder() {
    let Some(answer) = answer_with_a_request_from_pass(5).await else {
        return;
    };
    assert!(
        matches!(answer, Err(StorageError::TransactionInProgress)),
        "{answer:?}"
    );
}
