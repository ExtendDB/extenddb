// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An in-catalog restore copies into a GSI only the items whose key for it
//! is a non-empty value of the declared type, as the service's restore does
//! (measured on DynamoDB 2026-12-10: an item whose GSI key is an empty string
//! or a number where the index declares a string is left out of the restored
//! index, and the restored table holds every item).

use std::time::Duration;

use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::{DataEngine, JobPermit, LegacyBackupReader, RestoreRequest};
use serde_json::json;

use crate::SqliteEngine;

const ACCOUNT: &str = "000000000000";

async fn engine() -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    for (key, value) in [
        ("control_plane_delay_seconds", "0"),
        ("index_propagation_delay_ms", "0"),
    ] {
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES (?, ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(key)
        .bind(value)
        .execute(&engine.pool)
        .await
        .expect("setting");
    }
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .expect("account");
    engine
}

fn item(v: serde_json::Value) -> Item {
    serde_json::from_value(v).expect("item")
}

/// The base keys of the rows in the index `index_name` of `table_id`, sorted.
async fn index_keys(engine: &SqliteEngine, table_id: &str, index_name: &str) -> Vec<String> {
    let index_id: String =
        sqlx::query_scalar("SELECT index_id FROM indexes WHERE table_id = ? AND index_name = ?")
            .bind(table_id)
            .bind(index_name)
            .fetch_one(&engine.pool)
            .await
            .expect("index id");
    let table = crate::data::index_table_name(&index_id);
    let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT item_data FROM {table}"
    )))
    .fetch_all(&engine.pool)
    .await
    .expect("index rows");
    let mut keys: Vec<String> = rows
        .iter()
        .map(|r| {
            let v: serde_json::Value = serde_json::from_str(r).expect("row");
            v["pk"]["S"].as_str().expect("pk").to_owned()
        })
        .collect();
    keys.sort();
    keys
}

#[tokio::test]
async fn in_catalog_restore_leaves_out_empty_and_wrong_typed_gsi_keys() {
    let engine = engine().await;
    let input: extenddb_core::types::CreateTableInput = serde_json::from_value(json!({
        "TableName": "src",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gi",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }]
    }))
    .expect("input");
    let desc = engine
        .create_table_impl(ACCOUNT, input, false)
        .await
        .expect("create");
    let key_info = TableKeyInfo {
        table_name: "src".to_owned(),
        account_id: ACCOUNT.to_owned(),
        table_id: desc.table_id.clone(),
        key_schema: desc.key_schema.clone(),
        base_key_schema: desc.key_schema.clone(),
        attribute_definitions: desc.attribute_definitions.clone(),
        ..Default::default()
    };
    for v in [
        json!({"pk": {"S": "Q"}, "g": {"S": "plain"}}),
        json!({"pk": {"S": "R"}, "g": {"S": "5"}}),
        json!({"pk": {"S": "M"}}),
    ] {
        engine
            .put_item(
                &key_info,
                item(v),
                false,
                None,
                &extenddb_core::expression::ExpressionMaps::default(),
                None,
            )
            .await
            .expect("put");
    }
    // Items written before the index existed: a write refuses them now, so
    // they go into the base table directly.
    let base = crate::data::data_table_name(&desc.table_id);
    for v in [
        json!({"pk": {"S": "E"}, "g": {"S": ""}}),
        json!({"pk": {"S": "T"}, "g": {"N": "5"}}),
    ] {
        let it = item(v);
        let pk = extenddb_storage::util::composite_pk_to_text(&it, &desc.key_schema).expect("pk");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {base} (pk, item_data) VALUES (?, ?)"
        )))
        .bind(pk)
        .bind(serde_json::to_string(&it).expect("json"))
        .execute(&engine.pool)
        .await
        .expect("raw insert");
    }

    let backup = engine
        .create(ACCOUNT, "src", "bkp", JobPermit::detached())
        .await
        .expect("backup");
    let source = engine
        .restore_source(ACCOUNT, &backup.backup_arn)
        .await
        .expect("source");
    source.ensure_restorable().expect("restorable");
    let request = RestoreRequest {
        backup_arn: backup.backup_arn.clone(),
        source_table_arn: source.source_table_arn.clone(),
        restore_date_time: source.backup_creation_date_time,
        input: source.restore_input("dst", &Default::default()),
    };
    let target = engine
        .restore(ACCOUNT, request, JobPermit::detached())
        .await
        .expect("restore");
    let active = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status: Option<String> =
                sqlx::query_scalar("SELECT table_status FROM tables WHERE table_id = ?")
                    .bind(&target.table_id)
                    .fetch_optional(&engine.pool)
                    .await
                    .expect("status");
            match status.as_deref() {
                Some("CREATING") => tokio::time::sleep(Duration::from_millis(5)).await,
                other => return other == Some("ACTIVE"),
            }
        }
    })
    .await
    .expect("the restore copy finishes within 60 s");
    assert!(active, "the restore failed and removed its target");

    assert_eq!(
        index_keys(&engine, &target.table_id, "gi").await,
        ["Q", "R"]
    );
    let base_count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {}",
        crate::data::data_table_name(&target.table_id)
    )))
    .fetch_one(&engine.pool)
    .await
    .expect("count");
    assert_eq!(base_count, 5, "the restored table holds every item");
}
