// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty secondary-index key written through legacy `AttributeUpdates`,
//! judged on the index set this storage layer reads for the write rather
//! than on the caller's key info (issue #423).

use std::collections::HashMap;

use extenddb_core::expression::{ExpressionMaps, parse_update, tokenize};
use extenddb_core::types::{
    AttributeValue, CreateTableInput, Item, TableKeyInfo, UpdateTableInput,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, ReadOptions, TableEngine};
use serde_json::json;

use crate::SqliteEngine;

const ACCOUNT: &str = "000000000000";

async fn engine() -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    sqlx::query(
        "INSERT OR REPLACE INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')",
    )
    .execute(&engine.pool)
    .await
    .expect("delay");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .expect("account");
    engine
}

async fn table(engine: &SqliteEngine, gsi: bool) {
    let mut input = json!({
        "TableName": "t",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    });
    if gsi {
        input["AttributeDefinitions"] = json!([
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ]);
        input["GlobalSecondaryIndexes"] = json!([{
            "IndexName": "gidx",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]);
    }
    let input: CreateTableInput = serde_json::from_value(input).expect("input");
    engine
        .create_table_impl(ACCOUNT, input, false)
        .await
        .expect("create table");
    sqlx::query("UPDATE tables SET table_status = 'ACTIVE' WHERE table_name = 't'")
        .execute(&engine.pool)
        .await
        .expect("activate the table");
}

async fn update_gsi(engine: &SqliteEngine, change: serde_json::Value) {
    let update: UpdateTableInput = serde_json::from_value(change).expect("update input");
    engine
        .update_table_impl(ACCOUNT, update)
        .await
        .expect("change the GSI");
}

/// `SET #_an0 = :_au0, ...`, as the engine translates `AttributeUpdates`.
async fn legacy_put(
    engine: &SqliteEngine,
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
    engine
        .update_item(key_info, key, &actions, false, false, None, &maps, None)
        .await
}

fn key(pk: &str) -> Item {
    serde_json::from_value(json!({"pk": {"S": pk}})).expect("key")
}

/// SQLite runs the check in its UpdateItem, so the engine leaves it there.
#[tokio::test]
async fn sqlite_says_it_checks_legacy_index_keys() {
    assert!(engine().await.update_item_checks_legacy_index_keys());
}

/// The caller's key info predates the GSI, as on a server whose cache was
/// filled before another server added it. The fresh read lists the index.
#[tokio::test]
async fn an_empty_key_for_a_gsi_the_key_info_lacks_names_the_index() {
    let engine = engine().await;
    table(&engine, false).await;
    let cached = engine.table_key_info(ACCOUNT, "t").await.expect("key info");
    update_gsi(
        &engine,
        json!({
            "TableName": "t",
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
    let result = legacy_put(
        &engine,
        &cached,
        &k,
        &[("g", AttributeValue::S(String::new()))],
    )
    .await;
    let Err(StorageError::Validation(msg)) = result else {
        panic!("an empty index key was not a ValidationException: {result:?}");
    };
    assert_eq!(
        msg,
        "One or more parameter values are not valid. A value specified for a secondary index key is not supported. \
         The AttributeValue for a key attribute cannot contain an empty string value. IndexName: gidx, IndexKey: g"
    );

    let big = AttributeValue::S("x".repeat(409_600));
    let result = legacy_put(
        &engine,
        &cached,
        &k,
        &[("g", AttributeValue::S(String::new())), ("big", big)],
    )
    .await;
    let Err(StorageError::Validation(msg)) = result else {
        panic!("an over-limit statement was not a ValidationException: {result:?}");
    };
    assert_eq!(
        msg,
        "Item size to update has exceeded the maximum allowed size"
    );
    let stored = engine
        .get_item(&cached, &k, ReadOptions::default())
        .await
        .expect("get");
    assert!(stored.is_none(), "the refused updates wrote nothing");
}

/// The caller's key info still lists a GSI that has been deleted, as on a
/// server whose cache was filled before another server deleted it. The
/// fresh read has no index, so the empty value is stored.
#[tokio::test]
async fn an_empty_key_for_a_deleted_gsi_the_key_info_still_lists_is_stored() {
    let engine = engine().await;
    table(&engine, true).await;
    let cached = engine.table_key_info(ACCOUNT, "t").await.expect("key info");
    assert_eq!(
        cached.global_secondary_indexes.len(),
        1,
        "the GSI is cached"
    );
    update_gsi(
        &engine,
        json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gidx"}}]
        }),
    )
    .await;

    let k = key("b");
    legacy_put(
        &engine,
        &cached,
        &k,
        &[("g", AttributeValue::S(String::new()))],
    )
    .await
    .expect("the empty value is stored");
    let stored = engine
        .get_item(&cached, &k, ReadOptions::default())
        .await
        .expect("get")
        .expect("item");
    assert_eq!(stored.get("g"), Some(&AttributeValue::S(String::new())));
}
