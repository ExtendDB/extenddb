// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL sweep over items whose attribute names or map keys are BSON
//! extended JSON keys, such as `$oid`. The sweep's candidate read decodes
//! each stored document, and a document holding such a name read through
//! `bson::Document` failed, so one such item stopped expiry for its whole
//! table (`crate::data::stored`).

use std::collections::BTreeSet;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, Item};
use extenddb_storage::{DataEngine, MetadataEngine};

use super::{ACCOUNT, TABLE, create_table, engine, expired, key, uri};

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

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

/// The item `pk` holding `name` at the top level and in a map, with `ttl`.
fn named(pk: &str, name: &str, ttl: i64) -> Item {
    let mut item = key(pk);
    item.insert(name.to_owned(), s("x"));
    item.insert(
        "m".to_owned(),
        AttributeValue::M([(name.to_owned(), s("y"))].into_iter().collect()),
    );
    item.insert("ttl".to_owned(), AttributeValue::N(ttl.to_string()));
    item
}

/// Every expired item holding one of the names is a candidate, with its
/// names as written; an item that has not expired, holding `$oid`, is not.
#[tokio::test]
async fn expired_items_named_with_extended_json_keys_are_found() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    let maps = ExpressionMaps::default();
    let mut written = Vec::new();
    for name in NAMES {
        let item = named(name, name, now - 3_600);
        engine
            .put_item(&key_info, item.clone(), false, None, &maps, None)
            .await
            .expect("put");
        written.push(item);
    }
    engine
        .put_item(
            &key_info,
            named("future", "$oid", now + 86_400),
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("put the item that has not expired");

    let want: BTreeSet<String> = NAMES.map(str::to_owned).into();
    assert_eq!(expired(&engine, "ttl", 100).await, want);
    let mut found = engine
        .find_expired_items_indexed(ACCOUNT, TABLE, "ttl", 100)
        .await
        .expect("find expired items");
    let pk = |i: &Item| format!("{:?}", i.get("pk"));
    found.sort_by_key(pk);
    written.sort_by_key(pk);
    assert_eq!(found, written, "the items as written");

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}
