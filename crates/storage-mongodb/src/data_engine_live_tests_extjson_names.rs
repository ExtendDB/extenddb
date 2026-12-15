// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests for items whose attribute names or map keys are BSON
//! extended JSON keys, such as `$oid` and `$date`.
//!
//! `DynamoDB` stores and returns such an item unchanged. Measured in
//! us-east-1 on 2026-12-15, two runs: for each of the 18 names below, at the
//! top level, in a map, in a map in a map and in a map in a list, PutItem,
//! GetItem, Query, Scan, TransactGetItems, UpdateItem SET and REMOVE of the
//! name's path, and DeleteItem with ReturnValues ALL_OLD each return the item
//! as it was written. The driver read a document through the extended JSON
//! reading of `bson::Document`, so every read of such a document failed
//! (`crate::data::stored`).
//!
//! Unlike the others of the parent module, the tests are not `#[ignore]`d:
//! they read the replica set URI from `EXTENDDB_TEST_MONGODB_URI` and skip
//! without it, and `EXTENDDB_TEST_MONGODB_REQUIRED` turns the skip into a
//! failure.

use std::collections::BTreeMap;

use bson::{Document, doc};
use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement, UpdateAction};
use extenddb_core::types::{AttributeValue, Item, TableKeyInfo};

use super::{KeyRepairSummary, finish, item_key, s, scratch_engine, table, with};
use crate::MongoEngine;
use crate::data::{data_collection_name, item_to_document, pk_filter};

/// The field names the extended JSON reading of `bson::Document` takes as
/// the start of a typed value.
const NAMES: [&str; 18] = [
    "$oid",
    "$numberLong",
    "$numberInt",
    "$numberDouble",
    "$numberDecimal",
    "$date",
    "$binary",
    "$regularExpression",
    "$minKey",
    "$maxKey",
    "$timestamp",
    "$code",
    "$symbol",
    "$undefined",
    "$uuid",
    "$dbPointer",
    "$scope",
    "$numberDecimalBytes",
];

/// An engine on fresh databases, or `None` when there is no replica set and
/// none is required.
async fn engine() -> Option<MongoEngine> {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not"
    );
    if uri.is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set");
        return None;
    }
    Some(scratch_engine().await)
}

fn m(entries: &[(&str, AttributeValue)]) -> AttributeValue {
    AttributeValue::M(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// The item `pk` = `u1` holding `name` at the top level, in a map, in a map
/// in a map, and in a map in a list.
fn named_item(name: &str) -> Item {
    let item = with(item_key(false), name, s("x"));
    let item = with(
        item,
        "m",
        m(&[
            (name, s("y")),
            ("z", m(&[(name, AttributeValue::N("1".to_owned()))])),
        ]),
    );
    with(
        item,
        "l",
        AttributeValue::L(vec![m(&[(name, AttributeValue::Bool(true))])]),
    )
}

fn attr(name: &str) -> PathElement {
    PathElement::Attribute(name.to_owned())
}

fn value_maps(value: AttributeValue) -> ExpressionMaps {
    ExpressionMaps::new(
        std::collections::HashMap::new(),
        std::collections::HashMap::from([(":v".to_owned(), value)]),
    )
}

async fn update(
    engine: &MongoEngine,
    key_info: &TableKeyInfo,
    actions: &[UpdateAction],
    maps: &ExpressionMaps,
) -> Option<Item> {
    engine
        .update_item_impl(
            key_info,
            &item_key(false),
            actions,
            false,
            true,
            None,
            maps,
            None,
        )
        .await
        .unwrap_or_else(|e| panic!("{}: update: {e:?}", key_info.table_id))
        .1
}

/// Every read and write of one item holding `name` returns the item as it
/// was written.
async fn round_trip(engine: &MongoEngine, name: &str) {
    let table_id = format!("t{}", name.trim_start_matches('$'));
    let key_info = table(engine, &table_id, false);
    let key = item_key(false);
    let item = named_item(name);
    let none = ExpressionMaps::default();

    for (put, return_old) in [(None, false), (Some(item.clone()), true)] {
        let old = engine
            .put_item_impl(&key_info, item.clone(), return_old, None, &none, None)
            .await
            .unwrap_or_else(|e| panic!("{name}: put: {e:?}"));
        assert_eq!(old, put, "{name}: PutItem old image");
    }
    let got = engine.get_item_impl(&key_info, &key).await;
    assert_eq!(got.ok(), Some(Some(item.clone())), "{name}: GetItem");

    let condition = KeyCondition {
        pk_path: vec![attr("pk")],
        pk_value: Expr::Placeholder(":v".to_owned()),
        extra_pk_conditions: Vec::new(),
        sk_condition: None,
        extra_sk_conditions: Vec::new(),
    };
    let query = engine
        .query_impl(
            &key_info,
            &condition,
            &value_maps(s("u1")),
            true,
            None,
            None,
            None,
        )
        .await;
    assert_eq!(
        query.ok().map(|(items, _)| items),
        Some(vec![item.clone()]),
        "{name}: Query"
    );
    let scan = engine
        .scan_impl(&key_info, None, None, None, None, None)
        .await;
    assert_eq!(
        scan.ok().map(|(items, _)| items),
        Some(vec![item.clone()]),
        "{name}: Scan"
    );
    let transact = engine
        .transact_get_items_impl(&[(key_info.clone(), key.clone())])
        .await;
    assert_eq!(
        transact.ok(),
        Some(vec![Some(item.clone())]),
        "{name}: TransactGetItems"
    );

    // SET and REMOVE of `m.<name>`, then SET of a map holding the name.
    let nested = vec![attr("m"), attr(name)];
    let set = [UpdateAction::Set {
        path: nested.clone(),
        value: Expr::Placeholder(":v".to_owned()),
    }];
    let AttributeValue::M(mut inner) = item["m"].clone() else {
        panic!("a map");
    };
    inner.insert(name.to_owned(), s("y2"));
    let after_set = with(item.clone(), "m", AttributeValue::M(inner.clone()));
    let new = update(engine, &key_info, &set, &value_maps(s("y2"))).await;
    assert_eq!(new, Some(after_set), "{name}: SET m.{name}");
    inner.remove(name);
    let after_remove = with(item.clone(), "m", AttributeValue::M(inner));
    let remove = [UpdateAction::Remove { path: nested }];
    let new = update(engine, &key_info, &remove, &none).await;
    assert_eq!(new, Some(after_remove.clone()), "{name}: REMOVE m.{name}");
    let set_map = [UpdateAction::Set {
        path: vec![attr("w")],
        value: Expr::Placeholder(":v".to_owned()),
    }];
    let map_value = m(&[(name, s("in-map"))]);
    let after_map = with(after_remove, "w", map_value.clone());
    let new = update(engine, &key_info, &set_map, &value_maps(map_value)).await;
    assert_eq!(
        new,
        Some(after_map.clone()),
        "{name}: SET w = {{{name}: ..}}"
    );

    let deleted = engine
        .delete_item_impl(&key_info, &key, true, None, &none, None)
        .await;
    assert_eq!(
        deleted.ok(),
        Some(Some(after_map)),
        "{name}: DeleteItem ALL_OLD"
    );
    let got = engine.get_item_impl(&key_info, &key).await;
    assert_eq!(got.ok(), Some(None), "{name}: GetItem after DeleteItem");
}

#[tokio::test]
async fn live_items_named_with_extended_json_keys_round_trip() {
    let Some(engine) = engine().await else {
        return;
    };
    for name in NAMES {
        round_trip(&engine, name).await;
    }
    finish(engine).await;
}

/// A table that holds one item per name, and one with all of the names at
/// the top level: Scan returns every item. A document stored as an earlier
/// release stored it, inserted here without the engine, reads the same way.
#[tokio::test]
async fn live_scan_returns_every_item_named_with_extended_json_keys() {
    let Some(engine) = engine().await else {
        return;
    };
    let key_info = table(&engine, "scan", false);
    let mut want: Vec<Item> = Vec::new();
    let mut all = Item::new();
    for name in NAMES {
        let mut item = named_item(name);
        item.insert("pk".to_owned(), s(name));
        want.push(item);
        all.insert(name.to_owned(), s(name));
    }
    all.insert("pk".to_owned(), s("all"));
    want.push(all);
    let coll = engine
        .data_db
        .collection::<Document>(&data_collection_name(&key_info.table_id));
    for item in &want {
        let doc = item_to_document(item, &key_info.key_schema, &key_info.attribute_definitions)
            .expect("document");
        coll.insert_one(doc).await.expect("insert");
    }
    let (mut items, last) = engine
        .scan_impl(&key_info, None, None, None, None, None)
        .await
        .expect("scan");
    assert_eq!(last, None);
    let pk = |i: &Item| format!("{:?}", i.get("pk"));
    items.sort_by_key(pk);
    want.sort_by_key(pk);
    assert_eq!(items, want, "Scan returns every item as stored");
    finish(engine).await;
}

/// The key repair reads a document stored without its key fields (the shape
/// an earlier release's upsert left) and rewrites it. A document whose
/// attribute holds one of the names is repaired and then reads as written.
#[tokio::test]
async fn live_key_repair_rewrites_documents_named_with_extended_json_keys() {
    let Some(engine) = engine().await else {
        return;
    };
    let key_info = table(&engine, "repair", false);
    let coll = engine
        .data_db
        .collection::<Document>(&data_collection_name(&key_info.table_id));
    let mut want = Vec::new();
    for name in NAMES {
        let key = with(Item::new(), "pk", s(name));
        let item = with(key.clone(), "w", m(&[(name, s("y"))]));
        let stored = item_to_document(&item, &key_info.key_schema, &key_info.attribute_definitions)
            .expect("document");
        let value = stored
            .get_document("item_data")
            .expect("item_data")
            .get("w")
            .expect("the stored value")
            .clone();
        let filter =
            pk_filter(&key, &key_info.key_schema, &key_info.attribute_definitions).expect("filter");
        coll.find_one_and_update(
            filter,
            doc! { "$set": { "item_data.w": value }, "$inc": { "_v": 1_i64 } },
        )
        .upsert(true)
        .await
        .expect("upsert without the key");
        want.push((key, item));
    }
    let mut summary = KeyRepairSummary::default();
    engine
        .repair_table(
            &key_info.table_id,
            &key_info.key_schema,
            &key_info.attribute_definitions,
            &mut summary,
        )
        .await
        .expect("repair");
    assert_eq!(
        summary,
        KeyRepairSummary {
            tables_scanned: 0,
            tables_failed: 0,
            documents_repaired: NAMES.len() as u64,
            documents_failed: 0,
        }
    );
    for (key, item) in want {
        let got = engine.get_item_impl(&key_info, &key).await;
        assert_eq!(
            got.ok(),
            Some(Some(item)),
            "{key:?}: GetItem after the repair"
        );
    }
    finish(engine).await;
}
