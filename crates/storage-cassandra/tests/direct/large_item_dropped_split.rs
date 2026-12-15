// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A large item's write or delete whose request is dropped between two of its
//! batches, as when its client disconnects, on a table without a stream. The
//! write holds no stream record's number, and its remaining batches still
//! run.

use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{ProjectionType, TableKeyInfo};
use extenddb_storage::DataEngine;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    disarm, pause_delete_after_hold, pause_split_write_before,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{base_row_cells, key_of, keyspace, within_deadline};
use crate::large_item_support::{
    NO_INDEX, Shape, assert_deleted, assert_written, create, query_index, sized_item,
};

/// A synchronous GSI and an ALL LSI, with no stream and no TTL.
fn indexed() -> Shape {
    Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        ..NO_INDEX
    }
}

/// Run `request` with the split write hook armed before batch `index` of the
/// next split write to the table's keyspace. When the request reaches the
/// pause it is dropped, and only then is the pause released. Answers whether
/// the request reached the pause; a request that finished first answered
/// with no split at `index`.
async fn dropped_at<F: std::future::Future>(
    key_info: &TableKeyInfo,
    index: usize,
    request: F,
) -> bool {
    let pause = pause_split_write_before(&keyspace(key_info), index);
    let reached = tokio::select! {
        _ = request => false,
        () = pause.reached() => true,
    };
    if reached {
        pause.release();
    } else {
        disarm(&keyspace(key_info));
    }
    reached
}

/// Poll until the LSI holds `rows` rows for `pk`, at most 10 s, so a batch
/// that runs after its request was dropped has landed.
async fn settle_lsi(engine: &CassandraEngine, key_info: &TableKeyInfo, pk: &str, rows: usize) {
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    while query_index(engine, key_info, "lsi1", "pk", pk).await.len() != rows
        && tokio::time::Instant::now() < until
    {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A 100,000-byte PutItem dropped before each of its batches after the
/// first: the GSI row, then the LSI row. After the release the item is
/// stored in both indexes.
#[tokio::test]
async fn test_a_put_dropped_between_its_batches_writes_every_index_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline("test_a_put_dropped_between_its_batches", async {
        let shape = indexed();
        let engine = setup_engine().await;
        let (key_info, _guard) = create(&engine, "LargeDroppedPut", shape).await;
        let maps = ExpressionMaps::default();
        let mut reached = Vec::new();
        for index in 1..=3 {
            let pk = format!("p{index}");
            let item = sized_item(&pk, 100_000, Some(&pk), Some("l1"), None);
            let put = engine.put_item(&key_info, item.clone(), false, None, &maps, None);
            if dropped_at(&key_info, index, put).await {
                reached.push(index);
            }
            settle_lsi(&engine, &key_info, &pk, 1).await;
            assert_written(&engine, &key_info, shape, &item, &[]).await;
        }
        assert_eq!(reached, [1], "the put runs two batches after its base row");
    })
    .await;
}

/// A 100,000-byte PutItem that moves the GSI and LSI keys of a stored item,
/// dropped before each of its batches after the first, then a DeleteItem of
/// the key. After the release the new image is in both indexes and the old
/// GSI key holds no row; after the delete neither GSI key nor the LSI holds
/// a row.
#[tokio::test]
async fn test_a_key_move_dropped_between_its_batches_leaves_no_old_index_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline("test_a_key_move_dropped_between_its_batches", async {
        let shape = indexed();
        let engine = setup_engine().await;
        let (key_info, _guard) = create(&engine, "LargeDroppedMove", shape).await;
        let maps = ExpressionMaps::default();
        let mut reached = Vec::new();
        for index in 1..=4 {
            let pk = format!("p{index}");
            let (old_g, new_g) = (format!("a{index}"), format!("b{index}"));
            let before = sized_item(&pk, 100_000, Some(&old_g), Some("l1"), None);
            engine
                .put_item(&key_info, before, false, None, &maps, None)
                .await
                .unwrap();
            let after = sized_item(&pk, 100_000, Some(&new_g), Some("l2"), None);
            let put = engine.put_item(&key_info, after.clone(), false, None, &maps, None);
            if dropped_at(&key_info, index, put).await {
                reached.push(index);
            }
            let until = tokio::time::Instant::now() + Duration::from_secs(10);
            while query_index(&engine, &key_info, "lsi1", "pk", &pk).await != vec![after.clone()]
                && tokio::time::Instant::now() < until
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            assert_written(&engine, &key_info, shape, &after, &[]).await;
            let old_rows = query_index(&engine, &key_info, "gsi1", "g", &old_g).await;
            assert!(
                old_rows.is_empty(),
                "dropped at batch {index}: gsi1 holds the old key {old_g}: {} rows",
                old_rows.len()
            );

            engine
                .delete_item(&key_info, &key_of(&after), false, None, &maps, None)
                .await
                .unwrap();
            assert_deleted(&engine, &key_info, shape, &after, &[]).await;
            let old_rows = query_index(&engine, &key_info, "gsi1", "g", &old_g).await;
            assert!(
                old_rows.is_empty(),
                "dropped at batch {index}, then deleted: gsi1 holds the old key {old_g}: {} rows",
                old_rows.len()
            );
        }
        assert!(
            reached.contains(&1),
            "the move runs more than one batch after its base row: {reached:?}"
        );
    })
    .await;
}

/// A DeleteItem of a 100,000-byte item on a table whose GSI is queued, which
/// holds the row (the GSI queue row carries the image), dropped before its
/// row's delete. After the release the row is gone, so the hold does not
/// stand until it expires, and a PutItem of the key lands at once.
#[tokio::test]
async fn test_a_held_delete_dropped_before_its_row_delete_ends_its_hold() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline("test_a_held_delete_dropped_before_its_row_delete", async {
        let shape = Shape {
            gsi_queued: true,
            ..indexed()
        };
        let engine = setup_engine().await;
        let (key_info, _guard) = create(&engine, "LargeDroppedDelete", shape).await;
        let maps = ExpressionMaps::default();
        let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
        engine
            .put_item(&key_info, item.clone(), false, None, &maps, None)
            .await
            .unwrap();
        // Without a stream the delete runs its effects, then its row's delete.
        let delete = engine.delete_item(&key_info, &key_of(&item), false, None, &maps, None);
        assert!(
            dropped_at(&key_info, 1, delete).await,
            "the delete reached its row's delete"
        );
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        while !base_row_cells(&engine, &key_info).await.is_empty()
            && tokio::time::Instant::now() < until
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            base_row_cells(&engine, &key_info).await,
            Vec::<String>::new(),
            "the dropped delete left its base row"
        );
        assert_deleted(&engine, &key_info, shape, &item, &[]).await;
        let small = sized_item("p1", 1_000, Some("g2"), Some("l2"), None);
        let put = tokio::time::timeout(
            Duration::from_secs(2),
            engine.put_item(&key_info, small.clone(), false, None, &maps, None),
        )
        .await;
        assert!(
            matches!(put, Ok(Ok(_))),
            "a PutItem after the dropped delete: {put:?}"
        );
        assert_written(&engine, &key_info, shape, &small, &[]).await;
    })
    .await;
}

/// A DeleteItem of a 100,000-byte item on a table without TTL, which holds
/// the row past the batch budget, dropped right after its hold answers and
/// before it writes anything: with a queued GSI and no stream, and with a
/// synchronous GSI and a stream. The drop releases the hold, so a PutItem of
/// the key lands within 5 s, where a hold left in place answers
/// TransactionConflict until it expires after 120 s.
#[tokio::test]
async fn test_a_held_delete_dropped_after_its_hold_releases_it() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_held_delete_dropped_after_its_hold_releases_it",
        async {
            for (name, shape) in [
                (
                    "LargeDroppedAfterHold",
                    Shape {
                        gsi_queued: true,
                        ..indexed()
                    },
                ),
                (
                    "LargeDroppedAfterHoldStream",
                    Shape {
                        stream: true,
                        ..indexed()
                    },
                ),
            ] {
                let engine = setup_engine().await;
                let (key_info, _guard) = create(&engine, name, shape).await;
                let maps = ExpressionMaps::default();
                let capture = crate::large_item_support::stream_capture(shape);
                let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
                engine
                    .put_item(
                        &key_info,
                        item.clone(),
                        false,
                        None,
                        &maps,
                        capture.as_ref(),
                    )
                    .await
                    .unwrap();
                let pause = pause_delete_after_hold(&keyspace(&key_info));
                let delete = engine.delete_item(
                    &key_info,
                    &key_of(&item),
                    false,
                    None,
                    &maps,
                    capture.as_ref(),
                );
                let reached = tokio::select! {
                    _ = delete => false,
                    () = pause.reached() => true,
                };
                pause.release();
                assert!(reached, "{name}: the delete reached its hold");
                let small = sized_item("p1", 1_000, Some("g2"), Some("l2"), None);
                let put = tokio::time::timeout(
                    Duration::from_secs(5),
                    engine.put_item(
                        &key_info,
                        small.clone(),
                        false,
                        None,
                        &maps,
                        capture.as_ref(),
                    ),
                )
                .await;
                assert!(
                    matches!(put, Ok(Ok(_))),
                    "{name}: a PutItem after the dropped delete: {put:?}"
                );
                assert_eq!(
                    engine.get_item(&key_info, &key_of(&small)).await.unwrap(),
                    Some(small),
                    "{name}: the PutItem's item"
                );
            }
        },
    )
    .await;
}
