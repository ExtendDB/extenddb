// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a large item's held delete leaves when its hold expires part way, and
//! when the clock that stamps its batches runs ahead of a later write's.
//!
//! A test hook shortens the hold to 2 seconds and pauses the delete for 3, so
//! another request can take the key while the delete still runs.

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{Item, ProjectionType, TableKeyInfo};
use extenddb_storage::ReadOptions;
use extenddb_storage::{DataEngine, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    pause_delete_after_hold, pause_split_write_before, set_hold_seconds, stop_split_write_before,
    with_host_clock_behind,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{
    base_row_cells, key_of, keyspace, reached, set_n_two, within_deadline,
};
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
    item_of(ttl, n, 100_000)
}

/// An item of `size` bytes with `n`, and an expiry on a TTL table.
fn item_of(ttl: bool, n: &str, size: usize) -> Item {
    let expiry = future_expiry();
    let mut item = sized_item(
        "p1",
        size,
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
        engine
            .get_item(key_info, &key, ReadOptions::default())
            .await
            .unwrap(),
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
async fn an_update_after_the_hold_expired_before_the_first_batch(
    name: &str,
    ttl: bool,
    version_ahead: bool,
) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    set_hold_seconds(&keyspace(&key_info), 2);
    let item = item(ttl, "1");
    put(&engine, &key_info, shape, &item).await;
    if version_ahead {
        crate::large_item_fence_race::set_version_ahead(&engine, &key_info).await;
    }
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
        an_update_after_the_hold_expired_before_the_first_batch("LargeExpireFirst", false, false),
    )
    .await;
}

/// The same with the stored version an hour ahead of the clock, so the update
/// stores the version read plus one. The delete's tombstones, at the version
/// read, sit below the update's index rows, which stay.
#[tokio::test]
async fn test_an_update_after_a_hold_expired_with_the_version_ahead_keeps_its_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_an_update_after_a_hold_expired_with_the_version_ahead_keeps_its_index_rows",
        an_update_after_the_hold_expired_before_the_first_batch("LargeExpireAhead", false, true),
    )
    .await;
}

/// The index of a large delete's last step on `shape`: the row's delete on a
/// table without TTL; on a TTL table the record, after which the claimed
/// delete releases its claim.
fn last_step(ttl: bool) -> usize {
    if ttl { 1 } else { 2 }
}

/// An item created by TransactWriteItems and grown to 100,000 bytes, whose
/// delete's hold expires before the delete's last step with no other
/// writer. The key then takes a TransactWriteItems Put.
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
    expire_before(&engine, &key_info, shape, &grown, last_step(ttl), async {}).await;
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

/// A delete of a 100,000-byte item that a TransactWriteItems Put created and
/// an UpdateItem grew stops before its last step, as when its process
/// stops. Once its 2-second hold has expired, a TransactWriteItems Put of the
/// key commits, and the item and both index rows are the transaction's.
async fn a_transaction_after_a_delete_stopped_before_its_row_delete(name: &str, ttl: bool) {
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
    stop_split_write_before(&keyspace(&key_info), last_step(ttl));
    let stopped = engine
        .delete_item(
            &key_info,
            &key_of(&small),
            false,
            None,
            &maps,
            stream_capture(shape).as_ref(),
        )
        .await;
    assert!(stopped.is_err(), "the stopped delete answers with an error");
    assert_eq!(state(&engine, &key_info).await, (None, 0, 0), "deleted");
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    // The first batch removed the row marker and every cell written before
    // the hold, and the hold has expired or was released, so no row is left.
    assert_eq!(
        base_row_cells(&engine, &key_info).await,
        Vec::<String>::new(),
        "the base row after the stopped delete's hold expired"
    );
    engine
        .transact_write_items(&ops, None)
        .await
        .expect("a TransactWriteItems Put of the key after the hold expired");
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(small), 1, 1),
        "the transaction's item, its gsi1 rows and its lsi1 rows"
    );
}

#[tokio::test]
async fn test_a_transaction_commits_after_a_delete_stopped_before_its_row_delete() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_transaction_commits_after_a_delete_stopped_before_its_row_delete",
        a_transaction_after_a_delete_stopped_before_its_row_delete("LargeStopTxnRow", false),
    )
    .await;
}

#[tokio::test]
async fn test_a_transaction_commits_after_a_claimed_delete_stopped_before_its_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_transaction_commits_after_a_claimed_delete_stopped_before_its_record",
        a_transaction_after_a_delete_stopped_before_its_row_delete("LargeStopTxnRowTtl", true),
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

/// A PutItem sent right after a large delete on a table without TTL, run
/// with the host clock 5 s ahead, is stored with both index rows: the put's
/// ballot is later than the hold's write time. A delete whose batches were
/// stamped with a clock ahead (that host clock, or a coordinator's) would
/// hide the put's item.
async fn a_put_right_after_a_delete_stamped_ahead(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let first = item(ttl, "1");
    let second = item(ttl, "2");
    put(&engine, &key_info, shape, &first).await;
    with_host_clock_behind(-5_000_000, delete(&engine, &key_info, shape, &first)).await;
    put(&engine, &key_info, shape, &second).await;
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(second), 1, 1),
        "the put's item, its gsi1 rows and its lsi1 rows"
    );
}

/// What a PutItem sent right after a claimed delete of an item of `size`
/// bytes, run with the host clock 5 s ahead, leaves: the stored item's `n`,
/// its gsi1 rows and its lsi1 rows.
async fn a_put_right_after_a_claimed_delete_stamped_ahead(
    name: &str,
    size: usize,
) -> (Option<String>, usize, usize) {
    let shape = indexed(true);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let (first, second) = (item_of(true, "1", size), item_of(true, "2", size));
    put(&engine, &key_info, shape, &first).await;
    with_host_clock_behind(-5_000_000, delete(&engine, &key_info, shape, &first)).await;
    put(&engine, &key_info, shape, &second).await;
    let (stored, gsi, lsi) = state(&engine, &key_info).await;
    let n = stored.and_then(|stored| match stored.get("n") {
        Some(extenddb_core::types::AttributeValue::S(n)) => Some(n.clone()),
        _ => None,
    });
    (n, gsi, lsi)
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

/// A claimed delete stamps its base row's cells and its effects no lower
/// than the time it pins from its host clock, so a PutItem from a host that
/// agrees with the nodes, sent within 5 s, lands below them. A delete of a
/// 1,000-byte item, one batch, and of a 100,000-byte item, past the batch
/// budget, leave the same item and index rows.
#[tokio::test]
async fn test_a_put_right_after_a_claimed_delete_stamped_ahead_does_not_depend_on_the_size() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_put_right_after_a_claimed_delete_stamped_ahead_does_not_depend_on_the_size",
        async {
            let small =
                a_put_right_after_a_claimed_delete_stamped_ahead("SmallClaimedDeleteAhead", 1_000)
                    .await;
            let large = a_put_right_after_a_claimed_delete_stamped_ahead(
                "LargeClaimedDeleteAhead",
                100_000,
            )
            .await;
            assert_eq!(
                large, small,
                "the put's item, gsi1 rows and lsi1 rows after a large and a small delete"
            );
        },
    )
    .await;
}

/// A delete whose 2-second hold expired before it read the hold's write
/// time, while a transaction's PREPARE took the row in the meantime. The
/// delete writes nothing: it does not stamp its steps at the PREPARE's write
/// time, and the item, its index rows and the PREPARE stay.
async fn a_delete_whose_hold_passed_to_another_owner() {
    use crate::large_item_delete_claim::{TXN, lwt, prepare, rollback, row_of};
    use cdrs_tokio::types::IntoRustByName as _;
    let shape = indexed(false);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeHoldPassed", shape).await;
    set_hold_seconds(&keyspace(&key_info), 2);
    let item = item(false, "1");
    put(&engine, &key_info, shape, &item).await;
    let pause = pause_delete_after_hold(&keyspace(&key_info));
    let deleted = engine.delete_item(
        &key_info,
        &key_of(&item),
        false,
        None,
        &ExpressionMaps::default(),
        stream_capture(shape).as_ref(),
    );
    let others = async {
        reached(&pause).await;
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        let prepared = lwt(&engine, prepare(&key_info)).await;
        pause.release();
        prepared
    };
    let (deleted, prepared) = tokio::join!(deleted, others);
    assert!(prepared, "the PREPARE takes the row once the hold expired");
    assert!(
        deleted.is_err(),
        "the delete meets the PREPARE: {deleted:?}"
    );
    let rows = engine
        .session_arc()
        .query(format!("SELECT prepared_txn_id FROM {}", row_of(&key_info)))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap();
    let owner: Option<uuid::Uuid> = rows[0].get_by_name("prepared_txn_id").ok().flatten();
    assert_eq!(
        owner.map(|owner| owner.to_string()),
        Some(TXN.to_owned()),
        "the PREPARE still owns the row"
    );
    assert!(lwt(&engine, rollback(&key_info)).await, "the rollback");
    assert_eq!(
        state(&engine, &key_info).await,
        (Some(item), 1, 1),
        "the item, its gsi1 rows and its lsi1 rows"
    );
}

#[tokio::test]
async fn test_a_delete_whose_hold_passed_to_another_owner_writes_nothing() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_delete_whose_hold_passed_to_another_owner_writes_nothing",
        a_delete_whose_hold_passed_to_another_owner(),
    )
    .await;
}

/// A delete past the budget whose GSI queue read fails after its first write,
/// its hold (or, with TTL, its claim). The delete reaches the read only after
/// the hold, which a pause there shows, and answers with the read's own
/// retryable class, since the item has not changed: it is still stored with
/// its LSI row, the delete released the hold, and a later write lands.
async fn a_queue_read_that_fails_after_the_hold(name: &str, ttl: bool) {
    let shape = Shape {
        gsi_queued: true,
        ..indexed(ttl)
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let item = item(ttl, "1");
    put(&engine, &key_info, shape, &item).await;
    let keyspace = engine.account_keyspace(&key_info.account_id);
    extenddb_storage_cassandra::test_hooks::fail_reads_after_write(&keyspace, 1);
    let pause = (!ttl).then(|| pause_delete_after_hold(&keyspace));
    let deleted = engine.delete_item(
        &key_info,
        &key_of(&item),
        false,
        None,
        &ExpressionMaps::default(),
        stream_capture(shape).as_ref(),
    );
    let released = async {
        if let Some(pause) = &pause {
            reached(pause).await;
            pause.release();
        }
    };
    let (deleted, ()) = tokio::join!(deleted, released);
    extenddb_storage_cassandra::test_hooks::fail_reads_after_write(&keyspace, 0);
    assert!(
        matches!(
            deleted,
            Err(extenddb_storage::error::StorageError::Transient(_))
        ),
        "the delete answers the read's retryable class: {deleted:?}"
    );
    assert!(
        engine
            .get_item(&key_info, &key_of(&item), ReadOptions::default())
            .await
            .unwrap()
            .as_ref()
            == Some(&item),
        "the item is still stored"
    );
    assert_eq!(
        query_index(&engine, &key_info, "lsi1", "pk", "p1")
            .await
            .len(),
        1,
        "its lsi1 row"
    );
    put(&engine, &key_info, shape, &item).await;
}

#[tokio::test]
async fn test_a_large_delete_whose_queue_read_fails_after_its_hold_can_be_retried() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_whose_queue_read_fails_after_its_hold_can_be_retried",
        a_queue_read_that_fails_after_the_hold("LargeQueueReadFails", false),
    )
    .await;
}
