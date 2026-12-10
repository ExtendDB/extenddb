// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a large item's held delete leaves when its hold expires part way, and
//! when the clock that stamps its batches runs ahead of a later write's.
//!
//! A test hook shortens the hold to 2 seconds and pauses the delete for 3, so
//! another request can take the key while the delete still runs.

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{Item, ProjectionType, TableKeyInfo};
use extenddb_storage::{DataEngine, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    pause_split_write_before, set_hold_seconds, set_host_clock_behind,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{key_of, keyspace, reached, set_n_two, within_deadline};
use crate::large_item_support::{
    Shape, create, future_expiry, query_index, s, sized_item, stream_capture,
};

/// A table with a synchronous GSI on `g`, an LSI that projects every
/// attribute, a stream, and TTL when `ttl`.
fn indexed(ttl: bool) -> Shape {
    Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl,
    }
}

/// A 100,000-byte item with `n`, and an expiry on a TTL table.
fn item(ttl: bool, n: &str) -> Item {
    let expiry = future_expiry();
    let mut item = sized_item(
        "p1",
        100_000,
        Some("g1"),
        Some("l1"),
        ttl.then_some(expiry.as_str()),
    );
    item.insert("n".to_owned(), s(n));
    item
}

async fn put(engine: &CassandraEngine, key_info: &TableKeyInfo, shape: Shape, item: &Item) {
    engine
        .put_item(
            key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        )
        .await
        .unwrap();
}

async fn delete(engine: &CassandraEngine, key_info: &TableKeyInfo, shape: Shape, item: &Item) {
    engine
        .delete_item(
            key_info,
            &key_of(item),
            false,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        )
        .await
        .expect("the delete");
}

/// The item stored under `item`'s key and its gsi1 and lsi1 row counts.
async fn state(engine: &CassandraEngine, key_info: &TableKeyInfo) -> (Option<Item>, usize, usize) {
    let key: Item = [
        ("pk".to_owned(), s("p1")),
        (
            "sk".to_owned(),
            extenddb_core::types::AttributeValue::N("1".to_owned()),
        ),
    ]
    .into_iter()
    .collect();
    (
        engine.get_item(key_info, &key).await.unwrap(),
        query_index(engine, key_info, "gsi1", "g", "g1").await.len(),
        query_index(engine, key_info, "lsi1", "pk", "p1")
            .await
            .len(),
    )
}

/// A delete paused before its batch `step` until its 2-second hold has
/// expired, while `others` runs; then released. Answers what `others` did.
async fn expire_before<F, T>(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    shape: Shape,
    item: &Item,
    step: usize,
    others: F,
) -> T
where
    F: std::future::Future<Output = T>,
{
    let pause = pause_split_write_before(&keyspace(key_info), step);
    let deleted = delete(engine, key_info, shape, item);
    let rest = async {
        reached(&pause).await;
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let result = others.await;
        pause.release();
        result
    };
    let ((), result) = tokio::join!(deleted, rest);
    result
}

/// The hold expires before the delete's first batch, and an UpdateItem lands
/// in the meantime. The resumed delete leaves the updated item stored with
/// both index rows.
async fn an_update_after_the_hold_expired_before_the_first_batch(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    set_hold_seconds(&keyspace(&key_info), 2);
    let item = item(ttl, "1");
    put(&engine, &key_info, shape, &item).await;
    let (actions, maps) = set_n_two();
    let updated = expire_before(&engine, &key_info, shape, &item, 0, async {
        engine
            .update_item(
                &key_info,
                &key_of(&item),
                &actions,
                false,
                false,
                None,
                &maps,
                stream_capture(shape).as_ref(),
            )
            .await
    })
    .await;
    updated.expect("the update after the hold expired");
    let mut want = item.clone();
    want.insert("n".to_owned(), s("2"));
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(want), 1, 1),
        "the updated item, its gsi1 rows and its lsi1 rows"
    );
}

#[tokio::test]
async fn test_an_update_after_a_hold_expired_before_the_first_batch_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_an_update_after_a_hold_expired_before_the_first_batch_is_kept",
        an_update_after_the_hold_expired_before_the_first_batch("LargeExpireFirst", false),
    )
    .await;
}

/// An item created by TransactWriteItems and grown to 100,000 bytes, whose
/// delete's hold expires before the row's delete with no other writer. The
/// key then takes a TransactWriteItems Put.
async fn a_transaction_created_row_after_a_hold_expired_at_the_row_delete(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    set_hold_seconds(&keyspace(&key_info), 2);
    let small = sized_item("p1", 1_000, Some("g1"), Some("l1"), None);
    let maps = ExpressionMaps::default();
    let ops = [TransactWriteOp::Put {
        key_info: &key_info,
        item: &small,
        condition: None,
        maps: &maps,
        return_values_on_ccf: Default::default(),
        stream: None,
    }];
    engine.transact_write_items(&ops, None).await.unwrap();
    let mut grow = ExpressionMaps::default();
    grow.values.insert(":d".to_owned(), s(&"x".repeat(100_000)));
    let action = UpdateAction::Set {
        path: vec![PathElement::Attribute("data".to_owned())],
        value: Expr::Placeholder(":d".to_owned()),
    };
    engine
        .update_item(
            &key_info,
            &key_of(&small),
            &[action],
            false,
            false,
            None,
            &grow,
            None,
        )
        .await
        .unwrap();
    let grown = state(&engine, &key_info).await.0.expect("the grown item");
    expire_before(&engine, &key_info, shape, &grown, 2, async {}).await;
    assert_eq!(state(&engine, &key_info).await, (None, 0, 0), "deleted");
    engine
        .transact_write_items(&ops, None)
        .await
        .expect("a TransactWriteItems Put of the key");
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(small), 1, 1),
        "the transaction's item, its gsi1 rows and its lsi1 rows"
    );
}

#[tokio::test]
async fn test_a_transaction_created_row_takes_a_transaction_after_a_hold_expired() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_transaction_created_row_takes_a_transaction_after_a_hold_expired",
        a_transaction_created_row_after_a_hold_expired_at_the_row_delete(
            "LargeExpireTxnRow",
            false,
        ),
    )
    .await;
}

#[tokio::test]
async fn test_a_claimed_transaction_created_row_takes_a_transaction_after_a_claim_expired() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_transaction_created_row_takes_a_transaction_after_a_claim_expired",
        a_transaction_created_row_after_a_hold_expired_at_the_row_delete(
            "LargeExpireTxnRowTtl",
            true,
        ),
    )
    .await;
}

/// The hold expires before the row's delete and a PutItem lands in the
/// meantime. The resumed delete leaves the put's item stored with both index
/// rows.
async fn a_put_after_the_hold_expired_at_the_row_delete(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    set_hold_seconds(&keyspace(&key_info), 2);
    let first = item(ttl, "1");
    let second = item(ttl, "2");
    put(&engine, &key_info, shape, &first).await;
    expire_before(&engine, &key_info, shape, &first, 2, async {
        put(&engine, &key_info, shape, &second).await;
    })
    .await;
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(second), 1, 1),
        "the put's item, its gsi1 rows and its lsi1 rows"
    );
}

#[tokio::test]
async fn test_a_put_after_a_hold_expired_at_the_row_delete_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_put_after_a_hold_expired_at_the_row_delete_is_kept",
        a_put_after_the_hold_expired_at_the_row_delete("LargeExpireRowPut", false),
    )
    .await;
}

/// A PutItem sent right after a large delete is stored with both index rows.
/// On a TTL table the host clock runs 50 ms ahead of the nodes'. A delete
/// whose batches were stamped with a clock ahead of the put's ballot (that
/// host clock, or a coordinator's) would hide the put's item.
async fn a_put_right_after_a_delete_stamped_ahead(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    if ttl {
        set_host_clock_behind(&keyspace(&key_info), -50_000);
    }
    let first = item(ttl, "1");
    let second = item(ttl, "2");
    put(&engine, &key_info, shape, &first).await;
    delete(&engine, &key_info, shape, &first).await;
    put(&engine, &key_info, shape, &second).await;
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(second), 1, 1),
        "the put's item, its gsi1 rows and its lsi1 rows"
    );
}

#[tokio::test]
async fn test_a_put_right_after_a_delete_stamped_ahead_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_put_right_after_a_delete_stamped_ahead_is_kept",
        a_put_right_after_a_delete_stamped_ahead("LargeDeleteAhead", false),
    )
    .await;
}

#[tokio::test]
async fn test_a_put_right_after_a_claimed_delete_stamped_ahead_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_put_right_after_a_claimed_delete_stamped_ahead_is_kept",
        a_put_right_after_a_delete_stamped_ahead("LargeClaimedDeleteAhead", true),
    )
    .await;
}
