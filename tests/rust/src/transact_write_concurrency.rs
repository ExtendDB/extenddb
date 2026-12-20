// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Same-item write contention through `TransactWriteItems`.
//!
//! DynamoDB serialises transactional writes to one item: when N transactions
//! race a conditional Put (`attribute_not_exists`) on a key that does not
//! exist yet, exactly one wins and every other cancels, with
//! `ConditionalCheckFailed` or, when it overlaps the winner's transaction,
//! `TransactionConflict`. No racer may 500, silently overwrite the winner,
//! or leave a secondary index inconsistent with the base table.
//!
//! These tests guard the loss modes of that race on backends where a locking
//! read cannot lock a row that does not exist yet:
//! - a loser overwriting the winner without its condition ever failing;
//! - a loser's synchronous index maintenance colliding with the winner's
//!   committed index row and surfacing as `InternalServerError`;
//! - a loser whose condition PASSES against the winner cancelling with
//!   `ConditionalCheckFailed` instead of overwriting (the condition must be
//!   re-evaluated, not assumed failed);
//! - a transactional Update losing its expression instead of re-applying it
//!   on top of the winner's item. Four writers setting four different
//!   attributes on a new key must yield an item holding the attribute of
//!   each writer that succeeds, the merge semantics measured against the
//!   real service on the non-transactional UpdateItem path (see the
//!   rationale comment in `crates/storage-postgres/src/data/update_item.rs`).
//!
//! Measured against the real service (us-east-1, 2026-08-31: 8
//! barrier-synchronized writers, 6 rounds): exactly one `attribute_not_exists`
//! Put wins every round, and losers split by timing. Those overlapping the
//! winner's in-flight transaction cancel with a `TransactionConflict` reason
//! ("Transaction is ongoing for the item", no Item); those arriving after the
//! winner committed cancel with `ConditionalCheckFailed` ("The conditional
//! request failed", ALL_OLD Item = the winner's item). Measured again
//! (us-east-1, 2026-12-19) for the race of each test below: the conditional
//! Puts and Updates split the same way (6 rounds each). Of the 8 Puts whose
//! condition passes, one to five a round succeed (16 rounds), and of the 4
//! unconditional Updates, one to three (one or two in 6 rounds, three in 1 of
//! 40 rounds of a later run). Every other racer cancels with the same
//! `TransactionConflict` reason. The stored item is the item of a Put that
//! succeeded, or holds the attributes of exactly the Updates that succeeded.
//!
//! ExtendDB makes an overlapping racer wait for the transaction in flight, so
//! its losers usually take the post-commit CCF shape, and racers whose
//! condition passes, or that have no condition, usually all succeed. The
//! wait is bounded: on the Cassandra backend each wait reads the row at most
//! 20 times, 50 ms apart, and a racer tries to plant its PREPARE marker at
//! most five times. A racer that reaches a bound cancels with the service's
//! `TransactionConflict` reason, so the assertions below accept that
//! cancellation from any racer. Each create race still requires at least one
//! `ConditionalCheckFailed` loser over its rounds, because only such a loser
//! carries the winner's item. The tests skip on real DynamoDB. They turn
//! client retries off, so an HTTP 500 fails them, and the service's error
//! handling guide says to expect `InternalServerError` (HTTP 500) while
//! working with items and to retry the request. A transactional Delete of a
//! nonexistent item is a measured no-op success on the real service.

use std::sync::Arc;

use crate::test_base::*;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::retry::RetryConfig;
use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::operation::transact_write_items::{
    TransactWriteItemsError, TransactWriteItemsOutput,
};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType,
    LocalSecondaryIndex, Projection, ProjectionType, Put, ReturnValuesOnConditionCheckFailure,
    ScalarAttributeType, TransactWriteItem, Update,
};
use std::collections::HashMap;
use tokio::sync::Barrier;

const WRITERS: usize = 8;
const ROUNDS: usize = 20;

/// A client with SDK retries disabled: a 500 surfaced by any racer must fail
/// the test, not be laundered into a clean retry that lands after the winner
/// commits.
fn no_retry_client() -> Client {
    let conf = client()
        .config()
        .to_builder()
        .retry_config(RetryConfig::disabled())
        .build();
    Client::from_conf(conf)
}

async fn make_hash_table(c: &Client, name: &str) {
    let _ = c
        .create_table()
        .table_name(name)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .send()
        .await;
    wait_for_active(c, name).await;
}

/// Composite-key table with an LSI, so index maintenance runs synchronously
/// inside the write transaction on every backend and configuration.
async fn make_lsi_table(c: &Client, name: &str) {
    let _ = c
        .create_table()
        .table_name(name)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("sk")
                .key_type(KeyType::Range)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("sk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("lsk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .local_secondary_indexes(
            LocalSecondaryIndex::builder()
                .index_name("by_lsk")
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name("pk")
                        .key_type(KeyType::Hash)
                        .build()
                        .unwrap(),
                )
                .key_schema(
                    KeySchemaElement::builder()
                        .attribute_name("lsk")
                        .key_type(KeyType::Range)
                        .build()
                        .unwrap(),
                )
                .projection(
                    Projection::builder()
                        .projection_type(ProjectionType::All)
                        .build(),
                )
                .build()
                .unwrap(),
        )
        .send()
        .await;
    wait_for_active(c, name).await;
}

/// A loser's typed cancellation, asserted: single-op TransactionCanceled with
/// a `ConditionalCheckFailed` reason carrying the service's message and the
/// ALL_OLD item. Returns that item so callers can prove the condition was
/// re-evaluated against the committed winner rather than assumed failed.
fn assert_ccf_cancellation(
    err: SdkError<TransactWriteItemsError>,
) -> HashMap<String, AttributeValue> {
    let msg = err_msg(&err);
    let service_err = err.into_service_error();
    let TransactWriteItemsError::TransactionCanceledException(tce) = &service_err else {
        panic!("loser must cancel with TransactionCanceledException, got: {msg}");
    };
    let reasons = tce.cancellation_reasons();
    assert_eq!(reasons.len(), 1, "single-op transaction has one reason");
    assert_eq!(
        reasons[0].code(),
        Some("ConditionalCheckFailed"),
        "loser's reason must be ConditionalCheckFailed: {msg}"
    );
    assert_eq!(
        reasons[0].message(),
        Some("The conditional request failed"),
        "loser's reason must carry the service's message: {msg}"
    );
    reasons[0]
        .item()
        .cloned()
        .expect("ReturnValuesOnConditionCheckFailure=ALL_OLD must carry the winner's item")
}

/// Whether a racer's error is the cancellation the service answers a racer
/// that overlaps another transaction in flight on the item: single-op
/// TransactionCanceled with one `TransactionConflict` reason, the message
/// "Transaction is ongoing for the item" and no item (module docs).
fn is_conflict_cancellation(err: &SdkError<TransactWriteItemsError>) -> bool {
    match err.as_service_error() {
        Some(TransactWriteItemsError::TransactionCanceledException(tce)) => {
            let reasons = tce.cancellation_reasons();
            reasons.len() == 1
                && reasons[0].code() == Some("TransactionConflict")
                && reasons[0].message() == Some("Transaction is ongoing for the item")
                && reasons[0].item().is_none()
        }
        _ => false,
    }
}

/// One round of the create race: `WRITERS` concurrent single-Put transactions,
/// all `attribute_not_exists(pk)` with RVOCCF ALL_OLD, all targeting the same
/// nonexistent key. Returns (winner task ids, ALL_OLD items from the losers
/// that cancelled with ConditionalCheckFailed).
async fn race_conditional_puts(
    c: &Client,
    table: &str,
    key: &str,
    with_sort_key: bool,
) -> (Vec<usize>, Vec<HashMap<String, AttributeValue>>) {
    let barrier = Arc::new(Barrier::new(WRITERS));
    let mut handles = Vec::new();
    for i in 0..WRITERS {
        let c = c.clone();
        let table = table.to_owned();
        let key = key.to_owned();
        let barrier = barrier.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut put = Put::builder()
                .table_name(&table)
                .item("pk", s(&key))
                .item("writer", n(i as i64))
                .condition_expression("attribute_not_exists(pk)")
                .return_values_on_condition_check_failure(
                    ReturnValuesOnConditionCheckFailure::AllOld,
                );
            if with_sort_key {
                // Fixed sort and index keys: every racer targets the same row.
                put = put.item("sk", s("row")).item("lsk", s("idx"));
            }
            let res: Result<TransactWriteItemsOutput, _> = c
                .transact_write_items()
                .transact_items(
                    TransactWriteItem::builder()
                        .put(put.build().unwrap())
                        .build(),
                )
                .send()
                .await;
            (i, res)
        }));
    }
    let mut winners = Vec::new();
    let mut loser_items = Vec::new();
    for h in handles {
        let (i, res) = h.await.unwrap();
        match res {
            Ok(_) => winners.push(i),
            Err(e) if is_conflict_cancellation(&e) => {}
            Err(e) => loser_items.push(assert_ccf_cancellation(e)),
        }
    }
    (winners, loser_items)
}

/// Exactly one racer wins, and the ALL_OLD item of every loser that cancelled
/// with ConditionalCheckFailed must be the winner's committed item: the proof
/// that the condition was re-evaluated against real state, not assumed failed.
fn assert_losers_saw_winner(
    round: usize,
    winners: &[usize],
    loser_items: &[HashMap<String, AttributeValue>],
) {
    assert_eq!(
        winners.len(),
        1,
        "round {round}: exactly one attribute_not_exists put may succeed, got {winners:?}"
    );
    for item in loser_items {
        assert_eq!(
            item.get("writer"),
            Some(&n(winners[0] as i64)),
            "round {round}: loser's ALL_OLD item must be the winner's committed item"
        );
    }
}

/// Over the rounds of a create race, at least one loser cancelled with
/// ConditionalCheckFailed. `assert_losers_saw_winner` checks the ALL_OLD item
/// of those losers only, so a server that answered every loser with
/// TransactionConflict would pass each round.
fn assert_some_ccf_loser(ccf_losers: usize) {
    assert!(
        ccf_losers > 0,
        "no loser cancelled with ConditionalCheckFailed in {ROUNDS} rounds"
    );
}

/// The stored item of the raced key is the winner's: a loser's write that
/// landed after the winner's fails this, whatever the loser answered.
async fn assert_stored_winner(
    c: &Client,
    table: &str,
    key: &str,
    with_sort_key: bool,
    round: usize,
    winner: usize,
) {
    let mut get = c
        .get_item()
        .table_name(table)
        .key("pk", s(key))
        .consistent_read(true);
    if with_sort_key {
        get = get.key("sk", s("row"));
    }
    let got = get.send().await.unwrap();
    let item = got.item().expect("winner's item must exist");
    assert_eq!(
        item.get("writer"),
        Some(&n(winner as i64)),
        "round {round}: stored item must be the winner's, not a silent overwrite"
    );
}

/// Conditional transactional puts racing on a fresh key of a plain table:
/// exactly one winner per round, losers cancel having seen the winner's item
/// or with TransactionConflict, and the stored item is the winner's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_conditional_transact_puts_one_winner() {
    if is_real_dynamodb() {
        return; // See module docs.
    }
    let c = no_retry_client();
    let table = format!("TxPutCreateRace_{}", ts());
    make_hash_table(&c, &table).await;

    let mut ccf_losers = 0;
    for round in 0..ROUNDS {
        let key = format!("k{round}");
        let (winners, loser_items) = race_conditional_puts(&c, &table, &key, false).await;
        assert_losers_saw_winner(round, &winners, &loser_items);
        ccf_losers += loser_items.len();
        assert_stored_winner(&c, &table, &key, false, round, winners[0]).await;
    }
    assert_some_ccf_loser(ccf_losers);

    let _ = c.delete_table().table_name(&table).send().await;
}

/// The same race on a table with an LSI: synchronous index maintenance must
/// not collide on the winner's committed index row (no 500), and the index
/// must hold exactly the winner's row afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_conditional_transact_puts_index_stays_consistent() {
    if is_real_dynamodb() {
        return; // See module docs.
    }
    let c = no_retry_client();
    let table = format!("TxPutCreateRaceLsi_{}", ts());
    make_lsi_table(&c, &table).await;

    let mut ccf_losers = 0;
    for round in 0..ROUNDS {
        let key = format!("k{round}");
        let (winners, loser_items) = race_conditional_puts(&c, &table, &key, true).await;
        assert_losers_saw_winner(round, &winners, &loser_items);
        ccf_losers += loser_items.len();
        // The base row is the winner's.
        assert_stored_winner(&c, &table, &key, true, round, winners[0]).await;
        // The LSI holds exactly one row for the key, and it is the winner's.
        let q = c
            .query()
            .table_name(&table)
            .index_name("by_lsk")
            .key_condition_expression("pk = :p")
            .expression_attribute_values(":p", s(&key))
            .consistent_read(true)
            .send()
            .await
            .unwrap();
        assert_eq!(
            q.count(),
            1,
            "round {round}: index must hold exactly the winner's row"
        );
        assert_eq!(q.items()[0].get("writer"), Some(&n(winners[0] as i64)));
    }
    assert_some_ccf_loser(ccf_losers);

    let _ = c.delete_table().table_name(&table).send().await;
}

/// A condition that PASSES against the winner must overwrite, not cancel:
/// racers guard on an attribute no writer ever sets, so the condition holds
/// against both the empty pre-image and any winner's item. Every racer must
/// succeed or cancel with TransactionConflict; a fix that maps a lost create
/// race straight to ConditionalCheckFailed without re-evaluating would cancel
/// the losers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_transact_puts_condition_passing_against_winner_overwrites() {
    if is_real_dynamodb() {
        return; // See module docs.
    }
    let c = no_retry_client();
    let table = format!("TxPutCreateRacePass_{}", ts());
    make_hash_table(&c, &table).await;

    for round in 0..ROUNDS {
        let key = format!("k{round}");
        let barrier = Arc::new(Barrier::new(WRITERS));
        let mut handles = Vec::new();
        for i in 0..WRITERS {
            let c = c.clone();
            let table = table.clone();
            let key = key.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let res = c
                    .transact_write_items()
                    .transact_items(
                        TransactWriteItem::builder()
                            .put(
                                Put::builder()
                                    .table_name(&table)
                                    .item("pk", s(&key))
                                    .item("writer", n(i as i64))
                                    .condition_expression("attribute_not_exists(never_set)")
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .send()
                    .await;
                (i, res)
            }));
        }
        let mut succeeded = Vec::new();
        for h in handles {
            let (i, res) = h.await.unwrap();
            match res {
                Ok(_) => succeeded.push(i),
                Err(e) => assert!(
                    is_conflict_cancellation(&e),
                    "round {round}: a condition passing against the winner must overwrite, \
                     or cancel with TransactionConflict: {}",
                    err_msg(&e)
                ),
            }
        }
        // The stored item is one of the succeeding racers' (last committer wins).
        let got = c
            .get_item()
            .table_name(&table)
            .key("pk", s(&key))
            .consistent_read(true)
            .send()
            .await
            .unwrap();
        let writer = got.item().expect("item must exist").get("writer").cloned();
        let is_valid = succeeded.iter().any(|&i| writer == Some(n(i as i64)));
        assert!(
            is_valid,
            "round {round}: stored writer must be one of the succeeding racers"
        );
    }

    let _ = c.delete_table().table_name(&table).send().await;
}

/// Conditional transactional Updates racing to create: same one-winner
/// contract as the Put arm, through the Update arm's re-evaluation path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_conditional_transact_updates_one_winner() {
    if is_real_dynamodb() {
        return; // See module docs.
    }
    let c = no_retry_client();
    let table = format!("TxUpdCondCreateRace_{}", ts());
    make_hash_table(&c, &table).await;

    let mut ccf_losers = 0;
    for round in 0..ROUNDS {
        let key = format!("k{round}");
        let barrier = Arc::new(Barrier::new(WRITERS));
        let mut handles = Vec::new();
        for i in 0..WRITERS {
            let c = c.clone();
            let table = table.clone();
            let key = key.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let res = c
                    .transact_write_items()
                    .transact_items(
                        TransactWriteItem::builder()
                            .update(
                                Update::builder()
                                    .table_name(&table)
                                    .key("pk", s(&key))
                                    .update_expression("SET writer = :v")
                                    .condition_expression("attribute_not_exists(pk)")
                                    .expression_attribute_values(":v", n(i as i64))
                                    .return_values_on_condition_check_failure(
                                        ReturnValuesOnConditionCheckFailure::AllOld,
                                    )
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .send()
                    .await;
                (i, res)
            }));
        }
        let mut winners = Vec::new();
        let mut loser_items = Vec::new();
        for h in handles {
            let (i, res) = h.await.unwrap();
            match res {
                Ok(_) => winners.push(i),
                Err(e) if is_conflict_cancellation(&e) => {}
                Err(e) => loser_items.push(assert_ccf_cancellation(e)),
            }
        }
        assert_losers_saw_winner(round, &winners, &loser_items);
        ccf_losers += loser_items.len();
        assert_stored_winner(&c, &table, &key, false, round, winners[0]).await;
    }
    assert_some_ccf_loser(ccf_losers);

    let _ = c.delete_table().table_name(&table).send().await;
}

/// Unconditional transactional Updates racing on a fresh key must succeed or
/// cancel with TransactionConflict, and merge: each loser re-applies its
/// expression on top of the winner's item, so four writers setting four
/// different attributes yield an item holding the attribute of each writer
/// that succeeds (the merge semantics measured against the real service on
/// the non-transactional UpdateItem path).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_transact_updates_on_new_item_merge_attributes() {
    if is_real_dynamodb() {
        return; // See module docs.
    }
    const UPDATERS: usize = 4;
    let c = no_retry_client();
    let table = format!("TxUpdateCreateRace_{}", ts());
    make_hash_table(&c, &table).await;

    for round in 0..ROUNDS {
        let key = format!("k{round}");
        let barrier = Arc::new(Barrier::new(UPDATERS));
        let mut handles = Vec::new();
        for i in 0..UPDATERS {
            let c = c.clone();
            let table = table.clone();
            let key = key.clone();
            let barrier = barrier.clone();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let res = c
                    .transact_write_items()
                    .transact_items(
                        TransactWriteItem::builder()
                            .update(
                                Update::builder()
                                    .table_name(&table)
                                    .key("pk", s(&key))
                                    .update_expression(format!("SET a{i} = :v"))
                                    .expression_attribute_values(":v", n(i as i64))
                                    .build()
                                    .unwrap(),
                            )
                            .build(),
                    )
                    .send()
                    .await;
                (i, res)
            }));
        }
        let mut succeeded = Vec::new();
        for h in handles {
            let (i, res) = h.await.unwrap();
            match res {
                Ok(_) => succeeded.push(i),
                Err(e) => assert!(
                    is_conflict_cancellation(&e),
                    "unconditional transactional update must succeed or cancel with \
                     TransactionConflict: {}",
                    err_msg(&e)
                ),
            }
        }
        let got = c
            .get_item()
            .table_name(&table)
            .key("pk", s(&key))
            .consistent_read(true)
            .send()
            .await
            .unwrap();
        let item = got.item().expect("item must exist");
        for i in 0..UPDATERS {
            let want = succeeded.contains(&i).then(|| n(i as i64));
            assert_eq!(
                item.get(&format!("a{i}")),
                want.as_ref(),
                "round {round}: the item must hold a{i} exactly when updater {i} succeeded; \
                 losers must re-apply on the winner's item"
            );
        }
    }

    let _ = c.delete_table().table_name(&table).send().await;
}
