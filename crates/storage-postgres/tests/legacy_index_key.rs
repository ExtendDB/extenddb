// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty secondary-index key written through legacy `AttributeUpdates`,
//! judged on the index set PostgreSQL reads for the write rather than on the
//! caller's key info (issue #423).
//!
//! Needs `EXTENDDB_TEST_PG_CONNECTION_STRING` (host-only, e.g.
//! `postgres://user:pass@127.0.0.1:5432`); skips otherwise. Each test builds
//! its own scratch database and drops it afterwards.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::collections::HashMap;

use extenddb_core::expression::{parse_update, tokenize};
use extenddb_core::types::{AttributeValue, Item, TableKeyInfo, UpdateTableInput};
use extenddb_storage::ReadOptions;
use fixture::*;
use serde_json::json;

const TABLE: &str = "legacy_empty_key";

const EMPTY_KEY: &str = "One or more parameter values are not valid. A value specified for a \
                         secondary index key is not supported. The AttributeValue for a key \
                         attribute cannot contain an empty string value. IndexName: gidx, \
                         IndexKey: g";
const TOO_BIG: &str = "Item size to update has exceeded the maximum allowed size";

async fn create(s: &Scratch, gsi: bool) -> TableKeyInfo {
    let mut input = table_input(TABLE, false);
    if gsi {
        input = serde_json::from_value(json!({
            "TableName": TABLE,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gidx",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");
    }
    s.engine
        .create_table(ACCOUNT, input)
        .await
        .expect("create the table");
    activate(s, TABLE).await;
    s.engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("read the key info")
}

async fn update_gsi(s: &Scratch, change: serde_json::Value) {
    let update: UpdateTableInput = serde_json::from_value(change).expect("update input");
    s.engine
        .update_table(ACCOUNT, update)
        .await
        .expect("change the GSI");
}

/// `SET #_an0 = :_au0, ...`, as the engine translates `AttributeUpdates`.
async fn legacy_put(
    s: &Scratch,
    key_info: &TableKeyInfo,
    key: &Item,
    puts: &[(&str, AttributeValue)],
) -> Result<(Option<Item>, Option<Item>), StorageError> {
    let clauses: Vec<String> = (0..puts.len())
        .map(|i| format!("#_an{i} = :_au{i}"))
        .collect();
    let actions = parse_update(&tokenize(&format!("SET {}", clauses.join(", "))).expect("tokens"))
        .expect("actions");
    let names = puts
        .iter()
        .enumerate()
        .map(|(i, (a, _))| (format!("_an{i}"), (*a).to_owned()))
        .collect::<HashMap<_, _>>();
    let values = puts
        .iter()
        .enumerate()
        .map(|(i, (_, v))| (format!("_au{i}"), v.clone()))
        .collect::<HashMap<_, _>>();
    let mut maps = ExpressionMaps::new(names, values);
    maps.legacy_attribute_updates = true;
    s.engine
        .update_item(key_info, key, &actions, false, false, None, &maps, None)
        .await
}

fn key(pk: &str) -> Item {
    serde_json::from_value(json!({"pk": {"S": pk}})).expect("key")
}

fn assert_validation<T: std::fmt::Debug>(
    result: Result<T, StorageError>,
    expected: &str,
    what: &str,
) {
    match result {
        Err(StorageError::Validation(msg)) => assert_eq!(msg, expected, "{what}"),
        other => panic!("{what}: expected a ValidationException {expected:?}, got {other:?}"),
    }
}

/// PostgreSQL runs the check in its UpdateItem, so the engine leaves it there.
#[tokio::test]
async fn postgres_says_it_checks_legacy_index_keys() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    assert!(s.engine.update_item_checks_legacy_index_keys());
    s.cleanup().await;
}

/// The caller's key info predates the GSI, as on a server whose cache was
/// filled before another server added it. The fresh read lists the index.
#[tokio::test]
async fn an_empty_key_for_a_gsi_the_key_info_lacks_names_the_index() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let cached = create(&s, false).await;
    update_gsi(
        &s,
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gidx",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }),
    )
    .await;

    let k = key("a");
    assert_validation(
        legacy_put(&s, &cached, &k, &[("g", AttributeValue::S(String::new()))]).await,
        EMPTY_KEY,
        "empty key",
    );
    let big = AttributeValue::S("x".repeat(409_600));
    assert_validation(
        legacy_put(
            &s,
            &cached,
            &k,
            &[("g", AttributeValue::S(String::new())), ("big", big)],
        )
        .await,
        TOO_BIG,
        "empty key beside an over-limit statement",
    );
    let stored = s
        .engine
        .get_item(&cached, &k, ReadOptions::default())
        .await
        .expect("get");
    assert!(stored.is_none(), "the refused updates wrote nothing");
    s.cleanup().await;
}

/// The caller's key info still lists a GSI that has been deleted, as on a
/// server whose cache was filled before another server deleted it. The
/// fresh read has no index, so the empty value is stored.
#[tokio::test]
async fn an_empty_key_for_a_deleted_gsi_the_key_info_still_lists_is_stored() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let cached = create(&s, true).await;
    assert_eq!(
        cached.global_secondary_indexes.len(),
        1,
        "the GSI is cached"
    );
    update_gsi(
        &s,
        json!({
            "TableName": TABLE,
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gidx"}}]
        }),
    )
    .await;

    let k = key("b");
    legacy_put(&s, &cached, &k, &[("g", AttributeValue::S(String::new()))])
        .await
        .expect("the empty value is stored");
    let stored = s
        .engine
        .get_item(&cached, &k, ReadOptions::default())
        .await
        .expect("get")
        .expect("item");
    assert_eq!(stored.get("g"), Some(&AttributeValue::S(String::new())));
    s.cleanup().await;
}
