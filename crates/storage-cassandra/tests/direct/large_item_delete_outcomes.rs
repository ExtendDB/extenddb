// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a large item's delete leaves when the ExtendDB host's clock trails the
//! Cassandra nodes', and when the item's version is null.
//!
//! On a table without TTL the item's cells carry the write time of the
//! lightweight transaction that stored them, from a node's clock; on a TTL
//! table, the claimed write's clock. A test hook makes every host clock read
//! on the delete's task 5 s behind, and the delete runs right after the
//! item's write, so a delete stamped with that clock would sit below the
//! item's cells.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{Item, ProjectionType, TableKeyInfo};
use extenddb_storage::DataEngine;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    stop_split_write_before, with_host_clock_behind,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{key_of, keyspace, set_version, within_deadline};
use crate::large_item_support::{
    Shape, assert_deleted, create, future_expiry, sized_item, stream_capture,
};

/// How far behind the host clock runs in these tests, in microseconds. A
/// delete stamped from that clock sits below the item's cells even when its
/// steps start seconds after the item's write.
const CLOCK_BEHIND: i64 = 5_000_000;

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

/// Put a 100,000-byte item and delete it at once with the host clock 5 s
/// behind: the item is gone from the table and both indexes, with one REMOVE
/// record, and a later write of the key lands.
async fn a_delete_behind_the_nodes_clock(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    let item = sized_item(
        "p1",
        100_000,
        Some("g1"),
        Some("l1"),
        ttl.then_some(expiry.as_str()),
    );
    put(&engine, &key_info, shape, &item).await;
    let deleted = with_host_clock_behind(
        CLOCK_BEHIND,
        engine.delete_item(
            &key_info,
            &key_of(&item),
            true,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        ),
    )
    .await
    .unwrap();
    assert!(
        deleted.as_ref() == Some(&item),
        "the delete returns the item"
    );
    let insert = ("Insert", Some(&item), None);
    let remove = ("Remove", None, Some(&item));
    assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
    put(&engine, &key_info, shape, &item).await;
}

#[tokio::test]
async fn test_a_large_delete_behind_the_nodes_clock_deletes_the_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_behind_the_nodes_clock_deletes_the_item",
        a_delete_behind_the_nodes_clock("LargeDeleteClockBehind", false),
    )
    .await;
}

#[tokio::test]
async fn test_a_claimed_large_delete_behind_the_nodes_clock_deletes_the_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_large_delete_behind_the_nodes_clock_deletes_the_item",
        a_delete_behind_the_nodes_clock("LargeClaimedDeleteClockBehind", true),
    )
    .await;
}

/// A large delete of an item whose version is null, as a transaction created
/// it under the earlier scheme, removes it from the table and both indexes
/// with one REMOVE record.
#[tokio::test]
async fn test_a_large_delete_of_a_null_version_removes_its_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_of_a_null_version_removes_its_index_rows",
        async {
            let shape = indexed(false);
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, "LargeNullDelete", shape).await;
            let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
            put(&engine, &key_info, shape, &item).await;
            set_version(&engine, &key_info, None).await;
            let deleted = engine
                .delete_item(
                    &key_info,
                    &key_of(&item),
                    true,
                    None,
                    &ExpressionMaps::default(),
                    stream_capture(shape).as_ref(),
                )
                .await
                .unwrap();
            assert!(
                deleted.as_ref() == Some(&item),
                "the delete returns the item"
            );
            let insert = ("Insert", Some(&item), None);
            let remove = ("Remove", None, Some(&item));
            assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
        },
    )
    .await;
}

/// A large delete with the host clock 5 s behind, stopped before the row's
/// delete: the item is gone from the table and both indexes with its REMOVE
/// record, the delete released its hold, and a later write of the key lands.
async fn a_delete_stopped_before_its_row_delete(name: &str, ttl: bool) {
    let shape = indexed(ttl);
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    let item = sized_item(
        "p1",
        100_000,
        Some("g1"),
        Some("l1"),
        ttl.then_some(expiry.as_str()),
    );
    put(&engine, &key_info, shape, &item).await;
    // Batch 0 removes the image and its index rows, 1 writes the record and
    // 2 deletes the row.
    stop_split_write_before(&keyspace(&key_info), 2);
    let stopped = with_host_clock_behind(
        CLOCK_BEHIND,
        engine.delete_item(
            &key_info,
            &key_of(&item),
            false,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        ),
    )
    .await;
    assert!(stopped.is_err(), "the stopped delete answers with an error");
    let insert = ("Insert", Some(&item), None);
    let remove = ("Remove", None, Some(&item));
    assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
    put(&engine, &key_info, shape, &item).await;
}

#[tokio::test]
async fn test_a_large_delete_stopped_before_its_row_delete_is_done_with_its_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_stopped_before_its_row_delete_is_done_with_its_record",
        a_delete_stopped_before_its_row_delete("LargeStopBeforeRow", false),
    )
    .await;
}

#[tokio::test]
async fn test_a_claimed_large_delete_stopped_before_its_row_delete_is_done_with_its_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_large_delete_stopped_before_its_row_delete_is_done_with_its_record",
        a_delete_stopped_before_its_row_delete("LargeClaimedStopBeforeRow", true),
    )
    .await;
}
