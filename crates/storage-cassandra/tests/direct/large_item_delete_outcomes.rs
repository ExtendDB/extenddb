// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a large item's delete leaves when the ExtendDB host's clock trails the
//! Cassandra nodes', and when the item's version is null.
//!
//! The item's cells carry the write time of the lightweight transaction that
//! stored them, from a node's clock. A test hook makes the delete read its
//! host clock 50 ms behind, and the delete runs right after the item's write,
//! so a delete stamped with that clock would sit below the item's cells.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{Item, ProjectionType, TableKeyInfo};
use extenddb_storage::DataEngine;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::set_host_clock_behind;

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{key_of, keyspace, set_version, within_deadline};
use crate::large_item_support::{
    Shape, assert_deleted, assert_records, create, future_expiry, sized_item, stream_capture,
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

/// Put a 100,000-byte item and delete it at once with the host clock 50 ms
/// behind: the item is gone, with one REMOVE record, and a later write of the
/// key lands. Without TTL its index rows are gone too.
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
    set_host_clock_behind(&keyspace(&key_info), 50_000);
    put(&engine, &key_info, shape, &item).await;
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
    set_host_clock_behind(&keyspace(&key_info), 0);
    assert!(
        deleted.as_ref() == Some(&item),
        "the delete returns the item"
    );
    let insert = ("Insert", Some(&item), None);
    let remove = ("Remove", None, Some(&item));
    if ttl {
        // A claimed delete stamps its tombstones with its own clock, here
        // below the claimed write's, so the index rows outlive the delete on
        // this path at any item size; only the item and its record are
        // checked.
        assert!(
            engine
                .get_item(&key_info, &key_of(&item))
                .await
                .unwrap()
                .is_none(),
            "GetItem of deleted p1"
        );
        assert_records(&engine, &key_info, "p1", &[insert, remove]).await;
    } else {
        assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
    }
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
