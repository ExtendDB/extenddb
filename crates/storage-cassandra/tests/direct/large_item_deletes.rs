// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for deleting, expiring and moving the GSI key of
//! large items.
//!
//! Each GSI queue row and the stream record of a delete carry the old image,
//! and the GSI queue worker's move of an item writes the new row on another
//! partition than the old one's tombstone, so these paths reach Cassandra's
//! batch size threshold as the writes do. The service deletes these items,
//! records one REMOVE with the old image, and moves their GSI rows (measured
//! in us-east-1 on 2026-12-09, twice for each shape).

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::metrics::MetricsCollector;
use extenddb_core::types::{AttributeValue, Item, ProjectionType};
use extenddb_storage::DataEngine;
use extenddb_storage::ReadOptions;

use crate::helpers::setup_engine;
use crate::large_item_support::{
    NO_INDEX, Shape, assert_deleted, assert_written, create, future_expiry, query_index, s,
    sized_item, sizes, stream_capture,
};

fn key_of(item: &Item) -> Item {
    ["pk", "sk"]
        .iter()
        .map(|name| ((*name).to_owned(), item[*name].clone()))
        .collect()
}

fn item_for(shape: Shape, size: usize, expiry: Option<&str>) -> Item {
    sized_item(
        &format!("p{size}"),
        size,
        shape.gsi.then_some(format!("g{size}").as_str()),
        shape.lsi.is_some().then_some(format!("l{size}").as_str()),
        expiry,
    )
}

/// Put an item of each size with the stream on, delete it, and check it is
/// gone from the table and both indexes with one INSERT and one REMOVE.
async fn delete_each_size(name: &str, shape: Shape) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    for size in sizes(shape) {
        let item = item_for(shape, size, shape.ttl.then_some(expiry.as_str()));
        engine
            .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
            .await
            .unwrap();
        let insert = ("Insert", Some(&item), None);
        assert_written(&engine, &key_info, shape, &item, &[insert]).await;
        let old = engine
            .delete_item(
                &key_info,
                &key_of(&item),
                true,
                None,
                &maps,
                stream.as_ref(),
            )
            .await;
        assert!(
            old.as_ref().is_ok_and(|old| old.as_ref() == Some(&item)),
            "DeleteItem of a {size}-byte item on {name}: {:?}",
            old.map(|old| old.is_some())
        );
        let remove = ("Remove", None, Some(&item));
        assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
    }
}

#[tokio::test]
async fn test_large_delete_with_a_gsi_and_an_lsi() {
    let shape = Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        ..NO_INDEX
    };
    delete_each_size("LargeDelGsiLsi", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_a_gsi_and_a_stream() {
    let shape = Shape {
        gsi: true,
        stream: true,
        ..NO_INDEX
    };
    delete_each_size("LargeDelGsiStream", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_a_queued_gsi_an_lsi_and_a_stream() {
    let shape = Shape {
        gsi: true,
        gsi_queued: true,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    delete_each_size("LargeDelQueued", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_an_lsi_and_a_stream() {
    let shape = Shape {
        lsi: Some(ProjectionType::All),
        stream: true,
        ..NO_INDEX
    };
    delete_each_size("LargeDelLsiStream", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_a_stream_and_ttl() {
    let shape = Shape {
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    delete_each_size("LargeDelStreamTtl", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_a_gsi_and_ttl() {
    let shape = Shape {
        gsi: true,
        ttl: true,
        ..NO_INDEX
    };
    delete_each_size("LargeDelGsiTtl", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_every_effect_and_a_keys_only_lsi() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::KeysOnly),
        stream: true,
        ttl: true,
    };
    delete_each_size("LargeDelEveryKeysOnly", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_every_effect_and_an_all_lsi() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    delete_each_size("LargeDelEveryAll", shape).await;
}

#[tokio::test]
async fn test_large_delete_with_every_effect_but_ttl() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    delete_each_size("LargeDelEveryNoTtl", shape).await;
}

/// Expired items of each size are deleted by one sweep with their index rows
/// and a REMOVE record, and the key takes a later write.
async fn expire_each_size(name: &str, shape: Shape) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expired = (chrono::Utc::now().timestamp() - 3_600).to_string();
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    let items: Vec<Item> = sizes(shape)
        .into_iter()
        .map(|size| item_for(shape, size, Some(&expired)))
        .collect();
    for item in &items {
        engine
            .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
            .await
            .unwrap();
    }
    for _ in 0..5 {
        extenddb_storage_cassandra::ttl_worker::sweep_once(&engine, &MetricsCollector::new()).await;
        let mut left = 0;
        for item in &items {
            left += usize::from(
                engine
                    .get_item(&key_info, &key_of(item), ReadOptions::default())
                    .await
                    .unwrap()
                    .is_some(),
            );
        }
        if left == 0 {
            break;
        }
    }
    for item in &items {
        let insert = ("Insert", Some(item), None);
        let remove = ("Remove", None, Some(item));
        assert_deleted(&engine, &key_info, shape, item, &[insert, remove]).await;
        let mut again = item.clone();
        again.insert("ttl".to_owned(), AttributeValue::N(future_expiry()));
        let result = engine
            .put_item(&key_info, again, false, None, &maps, None)
            .await;
        assert!(result.is_ok(), "a write of the expired key: {result:?}");
    }
}

#[tokio::test]
async fn test_large_expiry_with_every_effect_and_an_all_lsi() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    expire_each_size("LargeExpireEvery", shape).await;
}

#[tokio::test]
async fn test_large_expiry_with_a_stream() {
    let shape = Shape {
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    expire_each_size("LargeExpireStream", shape).await;
}

/// `SET g = :g` with the value bound.
fn set_g(g: &str) -> (Vec<UpdateAction>, ExpressionMaps) {
    let mut maps = ExpressionMaps::default();
    maps.values.insert(":g".to_owned(), s(g));
    let action = UpdateAction::Set {
        path: vec![PathElement::Attribute("g".to_owned())],
        value: Expr::Placeholder(":g".to_owned()),
    };
    (vec![action], maps)
}

/// A GSI on the default propagation delay, which the queue worker applies:
/// an UpdateItem and a PutItem overwrite that move `g` of a large item leave
/// the item under the new key only.
#[tokio::test]
async fn test_a_queued_gsi_follows_moves_of_a_large_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: true,
        stream: true,
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeQueuedMove", shape).await;
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    for size in sizes(shape) {
        let first = item_for(shape, size, None);
        engine
            .put_item(
                &key_info,
                first.clone(),
                false,
                None,
                &maps,
                stream.as_ref(),
            )
            .await
            .unwrap();
        let insert = ("Insert", Some(&first), None);
        assert_written(&engine, &key_info, shape, &first, &[insert]).await;

        // The same length as `g{size}`, so the item keeps its size.
        let moved_g = format!("h{size}");
        let (actions, update_maps) = set_g(&moved_g);
        let key = key_of(&first);
        engine
            .update_item(
                &key_info,
                &key,
                &actions,
                false,
                true,
                None,
                &update_maps,
                stream.as_ref(),
            )
            .await
            .unwrap();
        let mut moved = first.clone();
        moved.insert("g".to_owned(), s(&moved_g));
        let update = ("Modify", Some(&moved), Some(&first));
        assert_written(&engine, &key_info, shape, &moved, &[insert, update]).await;
        let AttributeValue::S(old_g) = &first["g"] else {
            panic!("g is a string")
        };
        assert!(
            query_index(&engine, &key_info, "gsi1", "g", old_g)
                .await
                .is_empty(),
            "the old gsi1 row of the {size}-byte item"
        );

        let mut over = moved.clone();
        over.insert("g".to_owned(), s(&format!("i{size}")));
        engine
            .put_item(&key_info, over.clone(), false, None, &maps, stream.as_ref())
            .await
            .unwrap();
        let overwrite = ("Modify", Some(&over), Some(&moved));
        assert_written(
            &engine,
            &key_info,
            shape,
            &over,
            &[insert, update, overwrite],
        )
        .await;
        assert!(
            query_index(&engine, &key_info, "gsi1", "g", &moved_g)
                .await
                .is_empty(),
            "the moved gsi1 row of the {size}-byte item after the overwrite"
        );
    }
}
