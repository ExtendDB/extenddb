// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Concurrent token checks of a TransactWriteItems (#1718). Each round
//! starts its sends at one barrier, and each send keeps its transaction
//! open until every send of the round has its answer and 100 ms more, as
//! a send does while it writes. The answers are the service's (measured in
//! us-east-1 on 2026-12-10, 8 sends released together, client retries
//! off): sends of a committed token replay, or answer a mismatch for other
//! parameters; while a send runs, a send of the same request answers
//! TransactionInProgress and one of another request a mismatch.

use std::sync::Arc;
use std::time::Duration;

use extenddb_storage::error::StorageError;

use super::tx_helpers_token_tests::{ACCOUNT, FP_A, FP_B, drop_schema, scratch};
use super::tx_token::check_idempotency_token_in_tx;

const HOLD: Duration = Duration::from_millis(100);

/// How long a send of a round whose sends end at once may take for its
/// check. Such a send waits on no open holder, so its deadline only stops a
/// hang; it is wide so that a loaded host does not fail it.
const ENDING_DEADLINE: Duration = Duration::from_secs(60);

/// The answers of sends of `fingerprints` with `token`, started together.
async fn burst(
    pool: &sqlx::PgPool,
    token: &str,
    fingerprints: &[&'static str],
) -> Vec<Result<(), StorageError>> {
    burst_holding(pool, token, fingerprints, HOLD).await
}

/// [`burst`] with each send open `hold` after every send of the round has
/// its answer. With a `hold` of zero each send ends as soon as its own
/// check answers, without waiting for the others.
async fn burst_holding(
    pool: &sqlx::PgPool,
    token: &str,
    fingerprints: &[&'static str],
    hold: Duration,
) -> Vec<Result<(), StorageError>> {
    let start = Arc::new(tokio::sync::Barrier::new(fingerprints.len()));
    // Every send has its answer before any send's transaction ends, so a
    // slow send cannot find the winner rolled back and take the token a
    // second time.
    let answered = Arc::new(tokio::sync::Barrier::new(fingerprints.len()));
    let sends: Vec<_> = fingerprints
        .iter()
        .map(|fingerprint| {
            let (pool, token, start, answered, fingerprint) = (
                pool.clone(),
                token.to_owned(),
                start.clone(),
                answered.clone(),
                *fingerprint,
            );
            tokio::spawn(async move {
                // The transaction opens before the barrier, so a send that
                // opens a new connection does not start after the others
                // ended.
                let mut tx = pool.begin().await.expect("begin");
                start.wait().await;
                // With a hold, a send that waits on an open holder fails at
                // 10 s, as no send of the round ends before every send
                // answered.
                let deadline = if hold.is_zero() {
                    ENDING_DEADLINE
                } else {
                    Duration::from_secs(10)
                };
                let answer = tokio::time::timeout(
                    deadline,
                    check_idempotency_token_in_tx(&mut tx, ACCOUNT, &token, fingerprint),
                )
                .await
                .expect("the check waited on another send");
                if !hold.is_zero() {
                    // A send that never answers fails its round here, at a
                    // deadline, in place of holding the others.
                    tokio::time::timeout(Duration::from_secs(20), answered.wait())
                        .await
                        .expect("every send of the round answered");
                    tokio::time::sleep(hold).await;
                }
                tx.rollback().await.expect("rollback");
                answer
            })
        })
        .collect();
    let mut answers = Vec::new();
    for send in sends {
        answers.push(send.await.expect("join"));
    }
    answers
}

/// Commit the token with `fingerprint`, as a send that wrote its items.
async fn commit(pool: &sqlx::PgPool, token: &str, fingerprint: &str) {
    let mut tx = pool.begin().await.expect("begin");
    check_idempotency_token_in_tx(&mut tx, ACCOUNT, token, fingerprint)
        .await
        .expect("the first send takes the token");
    tx.commit().await.expect("commit");
}

/// Eight sends of one request at once, 200 times: one send takes the token
/// and the seven others answer TransactionInProgress.
#[tokio::test]
async fn concurrent_sends_of_one_request_take_the_token_once() {
    let Some((pool, schema)) = scratch("eight").await else {
        return;
    };
    for round in 0..200 {
        let token = format!("tok-{schema}-{round}");
        let answers = burst(&pool, &token, &[FP_A; 8]).await;
        let taken = answers.iter().filter(|a| a.is_ok()).count();
        let in_progress = answers
            .iter()
            .filter(|a| matches!(a, Err(StorageError::TransactionInProgress)))
            .count();
        assert_eq!((taken, in_progress), (1, 7), "round {round}: {answers:?}");
    }
    drop_schema(pool, &schema).await;
}

/// After the first send committed, eight sends of the same request at once
/// all replay, 100 times (the service replayed 160 of 160).
#[tokio::test]
async fn concurrent_replays_of_a_committed_token_all_replay() {
    let Some((pool, schema)) = scratch("replays").await else {
        return;
    };
    for round in 0..100 {
        let token = format!("tok-{schema}-{round}");
        commit(&pool, &token, FP_A).await;
        let answers = burst(&pool, &token, &[FP_A; 8]).await;
        assert!(
            answers.iter().all(|a| matches!(
                a,
                Err(StorageError::IdempotentReplay {
                    created_at: Some(_)
                })
            )),
            "round {round}: {answers:?}"
        );
    }
    drop_schema(pool, &schema).await;
}

/// Seven sends with another fingerprint at once all answer a mismatch,
/// while the first send holds the token and after it committed, 100 times
/// each. After the commit, sends of the first request at the same time
/// replay (the service: 80 of 80 mismatch, 80 of 80 replay).
#[tokio::test]
async fn concurrent_sends_of_another_request_all_answer_mismatch() {
    let Some((pool, schema)) = scratch("others").await else {
        return;
    };
    for round in 0..100 {
        let token = format!("tok-{schema}-{round}");
        let mut holder = pool.begin().await.expect("begin the holder");
        check_idempotency_token_in_tx(&mut holder, ACCOUNT, &token, FP_A)
            .await
            .expect("the holder takes the token");
        let answers = burst(&pool, &token, &[FP_B; 7]).await;
        assert!(
            answers
                .iter()
                .all(|a| matches!(a, Err(StorageError::IdempotentMismatch))),
            "round {round}, while held: {answers:?}"
        );
        holder.commit().await.expect("commit the holder");
        let answers = burst(
            &pool,
            &token,
            &[FP_B, FP_A, FP_B, FP_A, FP_B, FP_A, FP_B, FP_A],
        )
        .await;
        for (i, answer) in answers.iter().enumerate() {
            if i % 2 == 0 {
                assert!(
                    matches!(answer, Err(StorageError::IdempotentMismatch)),
                    "round {round}, send {i} after the commit: {answer:?}"
                );
            } else {
                assert!(
                    matches!(
                        answer,
                        Err(StorageError::IdempotentReplay {
                            created_at: Some(_)
                        })
                    ),
                    "round {round}, send {i} after the commit: {answer:?}"
                );
            }
        }
    }
    drop_schema(pool, &schema).await;
}

/// Two sends of one request and one of another, at once on a fresh token,
/// 200 times: one takes the token, a send of the winner's request answers
/// TransactionInProgress, and a send of the other request a mismatch (the
/// service: 60 of 60 answers by this rule).
#[tokio::test]
async fn a_race_of_two_requests_answers_by_the_winner() {
    let Some((pool, schema)) = scratch("race").await else {
        return;
    };
    let fingerprints = [FP_A, FP_B, FP_A];
    for round in 0..200 {
        let token = format!("tok-{schema}-{round}");
        let answers = burst(&pool, &token, &fingerprints).await;
        let winners: Vec<usize> = (0..3).filter(|&i| answers[i].is_ok()).collect();
        assert_eq!(winners.len(), 1, "round {round}: {answers:?}");
        let winner = fingerprints[winners[0]];
        for (i, answer) in answers.iter().enumerate() {
            if i == winners[0] {
                continue;
            }
            let expected = if fingerprints[i] == winner {
                matches!(answer, Err(StorageError::TransactionInProgress))
            } else {
                matches!(answer, Err(StorageError::IdempotentMismatch))
            };
            assert!(
                expected,
                "round {round}, send {i}, winner {winner}: {answers:?}"
            );
        }
    }
    drop_schema(pool, &schema).await;
}

/// Eight sends of one request at once whose transactions end as soon as
/// their check answers, as a cancelled send's does, 2000 times. Senders that
/// lose the token read `pg_locks` while holders end around them; none
/// answers a mismatch, which only another request earns.
#[tokio::test]
async fn sends_of_one_request_never_answer_mismatch_while_holders_end() {
    let Some((pool, schema)) = scratch("ending").await else {
        return;
    };
    for round in 0..2000 {
        let token = format!("tok-{schema}-{round}");
        let answers = burst_holding(&pool, &token, &[FP_A; 8], Duration::ZERO).await;
        assert!(
            !answers
                .iter()
                .any(|a| matches!(a, Err(StorageError::IdempotentMismatch))),
            "round {round}: {answers:?}"
        );
    }
    drop_schema(pool, &schema).await;
}

/// Seven sends of another request start while the first send holds the
/// token and commits, 1000 times. Each answers IdempotentMismatch, never
/// TransactionInProgress: before the commit the holder carries the first
/// request, and after it the committed row does. A send of the other
/// request that takes the token after the commit only reads that row; it
/// carries no request in flight.
#[tokio::test]
async fn sends_of_another_request_around_the_commit_answer_mismatch() {
    let Some((pool, schema)) = scratch("commit").await else {
        return;
    };
    for round in 0..1000 {
        let token = format!("tok-{schema}-{round}");
        let mut holder = pool.begin().await.expect("begin the holder");
        check_idempotency_token_in_tx(&mut holder, ACCOUNT, &token, FP_A)
            .await
            .expect("the holder takes the token");
        let start = Arc::new(tokio::sync::Barrier::new(8));
        let sends: Vec<_> = (0..7u64)
            .map(|i| {
                let (pool, token, start) = (pool.clone(), token.clone(), start.clone());
                tokio::spawn(async move {
                    let mut tx = pool.begin().await.expect("begin");
                    start.wait().await;
                    // Spread the sends over the moment of the commit.
                    tokio::time::sleep(Duration::from_micros(300 * i)).await;
                    let answer = tokio::time::timeout(
                        Duration::from_secs(10),
                        check_idempotency_token_in_tx(&mut tx, ACCOUNT, &token, FP_B),
                    )
                    .await
                    .expect("the check waited on another send");
                    tx.rollback().await.expect("rollback");
                    answer
                })
            })
            .collect();
        start.wait().await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        holder.commit().await.expect("commit the holder");
        for (i, send) in sends.into_iter().enumerate() {
            let answer = send.await.expect("join");
            assert!(
                matches!(answer, Err(StorageError::IdempotentMismatch)),
                "round {round}, send {i}: {answer:?}"
            );
        }
    }
    drop_schema(pool, &schema).await;
}
