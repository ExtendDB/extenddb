// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for single-item writes of large items.
//!
//! Cassandra refuses a logged batch whose mutations span more than one
//! partition key once their data passes `batch_size_fail_threshold`, 50 KiB by
//! default, and these tests run on the default. The base row, an index row
//! projecting the item, a GSI queue row and a stream record each carry the
//! item, so every table here holds two or more of them. The service accepts
//! each item and returns it from GetItem, from both indexes and from the
//! stream (`large_item_support` has the sizes).

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{AttributeValue, Item, ProjectionType};
use extenddb_storage::DataEngine;

use crate::helpers::setup_engine;
use crate::large_item_support::{
    NO_INDEX, Shape, assert_written, create, data_len, future_expiry, query_index, s, sized_item,
    sizes, stream_capture,
};

/// Put a new item of each size and check it everywhere.
async fn put_each_size(name: &str, shape: Shape, with_ttl_value: bool) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    for size in sizes(shape) {
        let pk = format!("p{size}");
        let g = format!("g{size}");
        let lk = format!("l{size}");
        let item = sized_item(
            &pk,
            size,
            shape.gsi.then_some(g.as_str()),
            shape.lsi.is_some().then_some(lk.as_str()),
            with_ttl_value.then_some(expiry.as_str()),
        );
        let stream = stream_capture(shape);
        let result = engine
            .put_item(
                &key_info,
                item.clone(),
                false,
                None,
                &ExpressionMaps::default(),
                stream.as_ref(),
            )
            .await;
        assert!(
            result.is_ok(),
            "PutItem of a {size}-byte item on {name}: {result:?}"
        );
        assert_written(
            &engine,
            &key_info,
            shape,
            &item,
            &[("Insert", Some(&item), None)],
        )
        .await;
    }
}

#[tokio::test]
async fn test_large_put_with_a_gsi_and_an_lsi() {
    let shape = Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        ..NO_INDEX
    };
    put_each_size("LargeGsiLsi", shape, false).await;
}

#[tokio::test]
async fn test_large_put_with_a_gsi_and_a_stream() {
    let shape = Shape {
        gsi: true,
        stream: true,
        ..NO_INDEX
    };
    put_each_size("LargeGsiStream", shape, false).await;
}

#[tokio::test]
async fn test_large_put_with_a_queued_gsi_and_a_stream() {
    let shape = Shape {
        gsi: true,
        gsi_queued: true,
        stream: true,
        ..NO_INDEX
    };
    put_each_size("LargeQueuedGsiStream", shape, false).await;
}

#[tokio::test]
async fn test_large_put_with_an_lsi_and_a_stream() {
    let shape = Shape {
        lsi: Some(ProjectionType::All),
        stream: true,
        ..NO_INDEX
    };
    put_each_size("LargeLsiStream", shape, false).await;
}

#[tokio::test]
async fn test_large_put_with_a_stream_and_ttl() {
    let shape = Shape {
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    put_each_size("LargeStreamTtl", shape, true).await;
}

#[tokio::test]
async fn test_large_put_with_a_stream_and_ttl_and_no_expiry_on_the_item() {
    let shape = Shape {
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    put_each_size("LargeStreamTtlNoExpiry", shape, false).await;
}

#[tokio::test]
async fn test_large_put_with_a_gsi_and_ttl() {
    let shape = Shape {
        gsi: true,
        ttl: true,
        ..NO_INDEX
    };
    put_each_size("LargeGsiTtl", shape, true).await;
}

#[tokio::test]
async fn test_large_put_with_every_effect_and_a_keys_only_lsi() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::KeysOnly),
        stream: true,
        ttl: true,
    };
    put_each_size("LargeEveryKeysOnly", shape, true).await;
}

/// TTL cannot be enabled beside a queued GSI on this backend, so the GSI here
/// is synchronous.
#[tokio::test]
async fn test_large_put_with_every_effect_and_an_all_lsi() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    put_each_size("LargeEveryAll", shape, true).await;
}

/// `SET g = :g, lk = :l` with the values bound.
fn move_keys(g: &str, lk: &str) -> (Vec<UpdateAction>, ExpressionMaps) {
    let set = |attr: &str, placeholder: &str| UpdateAction::Set {
        path: vec![PathElement::Attribute(attr.to_owned())],
        value: Expr::Placeholder(placeholder.to_owned()),
    };
    let mut maps = ExpressionMaps::default();
    maps.values.insert(":g".to_owned(), s(g));
    maps.values.insert(":l".to_owned(), s(lk));
    (vec![set("g", ":g"), set("lk", ":l")], maps)
}

/// Overwrite each large item with a PutItem, then move its index keys with an
/// UpdateItem: the old index rows leave both indexes, the new ones appear, and
/// the stream records both images.
async fn overwrite_and_move(name: &str, shape: Shape) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let stream = stream_capture(shape);
    let expiry = future_expiry();
    let ttl = shape.ttl.then_some(expiry.as_str());
    for size in sizes(shape) {
        let pk = format!("p{size}");
        let first = sized_item(&pk, size, Some("g-first"), Some("l-first"), ttl);
        engine
            .put_item(
                &key_info,
                first.clone(),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap();
        let mut second = first.clone();
        second.insert("data".to_owned(), s(&"y".repeat(data_len(&first))));
        let result = engine
            .put_item(
                &key_info,
                second.clone(),
                false,
                None,
                &ExpressionMaps::default(),
                stream.as_ref(),
            )
            .await;
        assert!(
            result.is_ok(),
            "overwrite of a {size}-byte item: {result:?}"
        );
        let overwrite = ("Modify", Some(&second), Some(&first));
        assert_written(&engine, &key_info, shape, &second, &[overwrite]).await;

        let mut key = Item::new();
        key.insert("pk".to_owned(), s(&pk));
        key.insert("sk".to_owned(), AttributeValue::N("1".to_owned()));
        let (g, lk) = (format!("g{size}"), format!("l{size}"));
        let (actions, maps) = move_keys(&g, &lk);
        let result = engine
            .update_item(
                &key_info,
                &key,
                &actions,
                false,
                true,
                None,
                &maps,
                stream.as_ref(),
            )
            .await;
        assert!(
            result.is_ok(),
            "UpdateItem of a {size}-byte item: {result:?}"
        );
        let mut moved = second.clone();
        moved.insert("g".to_owned(), s(&g));
        moved.insert("lk".to_owned(), s(&lk));
        let update = ("Modify", Some(&moved), Some(&second));
        assert_written(&engine, &key_info, shape, &moved, &[overwrite, update]).await;
        assert!(
            query_index(&engine, &key_info, "gsi1", "g", "g-first")
                .await
                .is_empty(),
            "the old GSI row of {pk} is gone"
        );
    }
}

#[tokio::test]
async fn test_large_overwrite_and_update_with_every_effect_but_ttl() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    overwrite_and_move("LargeMoveNoTtl", shape).await;
}

#[tokio::test]
async fn test_large_overwrite_and_update_with_every_effect() {
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    overwrite_and_move("LargeMoveTtl", shape).await;
}

/// `attribute_not_exists(pk)` takes the conditional insert path on a table
/// without TTL; its effects are split the same way.
#[tokio::test]
async fn test_large_conditional_insert_with_a_gsi_an_lsi_and_a_stream() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeIfNotExists", shape).await;
    let condition = Expr::Function {
        name: "attribute_not_exists".to_owned(),
        args: vec![Expr::Path(vec![PathElement::Attribute("pk".to_owned())])],
    };
    let stream = stream_capture(shape);
    for size in sizes(shape) {
        let pk = format!("p{size}");
        let item = sized_item(
            &pk,
            size,
            Some(&format!("g{size}")),
            Some(&format!("l{size}")),
            None,
        );
        let result = engine
            .put_item(
                &key_info,
                item.clone(),
                false,
                Some(&condition),
                &ExpressionMaps::default(),
                stream.as_ref(),
            )
            .await;
        assert!(
            result.is_ok(),
            "conditional insert of a {size}-byte item: {result:?}"
        );
        assert_written(
            &engine,
            &key_info,
            shape,
            &item,
            &[("Insert", Some(&item), None)],
        )
        .await;
    }
}
