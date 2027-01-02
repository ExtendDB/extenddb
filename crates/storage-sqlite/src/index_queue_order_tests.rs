// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A switch from a positive `index_propagation_delay_ms` to 0 while index rows are
//! still queued must not let the queue worker apply an older image over a newer
//! write that was applied in the request.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{CreateTableInput, Item};
use extenddb_storage::{DataEngine, TableEngine};

use crate::SqliteEngine;

const ACCOUNT: &str = "123456789012";

fn item(json: &str) -> Item {
    serde_json::from_str(json).expect("item")
}

async fn set_delay(engine: &SqliteEngine, ms: &str) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', ?) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(ms)
    .execute(&engine.pool)
    .await
    .expect("set delay");
}

async fn engine_with_gsi() -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    sqlx::query("INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')")
        .execute(&engine.pool)
        .await
        .expect("control-plane delay");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ('123456789012', 'a')")
        .execute(&engine.pool)
        .await
        .expect("account");
    let input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "t",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "byg",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]
    }))
    .expect("input");
    engine
        .create_table_impl(ACCOUNT, input, false)
        .await
        .expect("create table");
    engine
}

#[tokio::test]
async fn a_switch_to_zero_queues_behind_rows_already_queued_for_the_key() {
    let _serial = crate::workers::DRAIN_TEST_LOCK.lock().await;
    let engine = engine_with_gsi().await;
    let key_info = engine.table_key_info(ACCOUNT, "t").await.expect("key info");
    let maps = ExpressionMaps::default();

    set_delay(&engine, "6000").await;
    for pk in ["a", "b"] {
        let put = item(&format!(r#"{{"pk":{{"S":"{pk}"}},"g":{{"S":"old"}}}}"#));
        engine
            .put_item(&key_info, put, false, None, &maps, None)
            .await
            .expect("queued put");
    }

    set_delay(&engine, "0").await;
    // Key a: overwritten without `g`, so the index must hold no row for it.
    engine
        .put_item(
            &key_info,
            item(r#"{"pk":{"S":"a"}}"#),
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("put at zero");
    // Key b: deleted, so the index must hold no row for it.
    engine
        .delete_item(
            &key_info,
            &item(r#"{"pk":{"S":"b"}}"#),
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("delete at zero");

    sqlx::query("UPDATE gsi_pending SET ready_at = '2000-01-01T00:00:00.000Z'")
        .execute(&engine.pool)
        .await
        .expect("make rows due");
    while crate::workers::process_gsi_batch(&engine)
        .await
        .expect("drain")
        > 0
    {}

    let (index_id,): (String,) = sqlx::query_as("SELECT index_id FROM indexes")
        .fetch_one(&engine.pool)
        .await
        .expect("index id");
    let (rows,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {}",
        crate::data::index_table_name(&index_id)
    )))
    .fetch_one(&engine.pool)
    .await
    .expect("index rows");
    assert_eq!(rows, 0, "the index must hold no row for either key");
}

#[tokio::test]
async fn a_switch_to_zero_applies_other_keys_inline() {
    let _serial = crate::workers::DRAIN_TEST_LOCK.lock().await;
    let engine = engine_with_gsi().await;
    let key_info = engine.table_key_info(ACCOUNT, "t").await.expect("key info");
    let maps = ExpressionMaps::default();

    set_delay(&engine, "6000").await;
    engine
        .put_item(
            &key_info,
            item(r#"{"pk":{"S":"a"},"g":{"S":"old"}}"#),
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("queued put");

    set_delay(&engine, "0").await;
    // 64 other keys cover every one of the 16 partitions, so one shares key a's.
    for i in 0..64 {
        let put = item(&format!(r#"{{"pk":{{"S":"x{i}"}},"g":{{"S":"new"}}}}"#));
        engine
            .put_item(&key_info, put, false, None, &maps, None)
            .await
            .expect("put at zero");
    }
    let (queued,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM gsi_pending")
        .fetch_one(&engine.pool)
        .await
        .expect("queued");
    assert_eq!(queued, 1, "writes to other keys must not queue");

    engine
        .put_item(
            &key_info,
            item(r#"{"pk":{"S":"a"},"g":{"S":"new"}}"#),
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("put key a at zero");
    let (queued,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM gsi_pending")
        .fetch_one(&engine.pool)
        .await
        .expect("queued");
    assert_eq!(queued, 2, "a write to the queued key must queue behind it");
}

async fn create_composite_table(engine: &SqliteEngine, name: &str) {
    let input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "byg",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]
    }))
    .expect("input");
    engine
        .create_table_impl(ACCOUNT, input, false)
        .await
        .expect("create table");
}

#[tokio::test]
async fn the_queued_row_check_compares_table_hash_key_and_range_key() {
    let _serial = crate::workers::DRAIN_TEST_LOCK.lock().await;
    let engine = engine_with_gsi().await;
    create_composite_table(&engine, "c1").await;
    create_composite_table(&engine, "c2").await;
    let c1 = engine.table_key_info(ACCOUNT, "c1").await.expect("c1");
    let c2 = engine.table_key_info(ACCOUNT, "c2").await.expect("c2");
    let maps = ExpressionMaps::default();
    let queued = || async {
        let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM gsi_pending")
            .fetch_one(&engine.pool)
            .await
            .expect("queued");
        n
    };
    let put = |info: &extenddb_core::types::TableKeyInfo, json: &'static str| {
        let (engine, maps) = (&engine, &maps);
        let info = info.clone();
        async move {
            engine
                .put_item(&info, item(json), false, None, maps, None)
                .await
                .expect("put");
        }
    };

    set_delay(&engine, "6000").await;
    put(&c1, r#"{"pk":{"S":"a"},"sk":{"N":"1"},"g":{"S":"old"}}"#).await;
    assert_eq!(queued().await, 1);

    set_delay(&engine, "0").await;
    // Same key in another table, and same hash key with another range key, apply inline.
    put(&c2, r#"{"pk":{"S":"a"},"sk":{"N":"1"},"g":{"S":"new"}}"#).await;
    put(&c1, r#"{"pk":{"S":"a"},"sk":{"N":"2"},"g":{"S":"new"}}"#).await;
    assert_eq!(queued().await, 1);
    // The same key, sent as 1.0, queues behind the queued row.
    put(&c1, r#"{"pk":{"S":"a"},"sk":{"N":"1.0"},"g":{"S":"new"}}"#).await;
    assert_eq!(queued().await, 2);
}
