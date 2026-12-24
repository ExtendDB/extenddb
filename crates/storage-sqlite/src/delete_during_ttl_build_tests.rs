// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DeleteTable` racing the TTL index build. The build and the delete both
//! hold the engine write lock, so they run one after the other: whichever
//! order they take, the delete answers 200 and the table is not left `ACTIVE`.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::{MetadataEngine, TableEngine};
use serde_json::json;

use crate::SqliteEngine;

const ACCOUNT: &str = "000000000000";

/// The delay is 0 for the create to finish inline, then 600 so the delete
/// marks the row and no worker removes it during the test.
async fn set_delay(engine: &SqliteEngine, seconds: &str) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', ?) \
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    )
    .bind(seconds)
    .execute(&engine.pool)
    .await
    .expect("set the control-plane delay");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_table_during_the_ttl_index_build_answers_and_leaves_no_active_table() {
    // A file engine, found from the test binary's path as the pair test in
    // `deleting_window_data_tests.rs` does: an in-memory one has one connection.
    let exe = std::env::current_exe().expect("the test binary's path");
    let target = exe
        .ancestors()
        .nth(3)
        .expect("<target>/<profile>/deps/<binary>");
    let path = target.join(format!("ttl-race-{}.sqlite", uuid::Uuid::new_v4()));
    let engine = Arc::new(
        SqliteEngine::new(path.to_str().expect("UTF-8 path"), 4, "us-east-1", 409_600)
            .await
            .expect("engine"),
    );
    crate::migrations::apply_for_tests(&engine.pool).await;
    set_delay(&engine, "0").await;
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .expect("account");
    for i in 0..20u64 {
        let table = format!("t_race_{i}");
        let input = serde_json::from_value(json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");
        set_delay(&engine, "0").await;
        engine
            .create_table_impl(ACCOUNT, input, false)
            .await
            .expect("create table");
        engine
            .update_ttl(ACCOUNT, &table, "exp", true)
            .await
            .expect("enable TTL");
        set_delay(&engine, "600").await;
        let build = {
            let (engine, table) = (Arc::clone(&engine), table.clone());
            tokio::spawn(async move { engine.create_ttl_index(ACCOUNT, &table, "exp").await })
        };
        tokio::time::sleep(Duration::from_micros(i * 150)).await;
        engine
            .delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: table.clone(),
                },
            )
            .await
            .unwrap_or_else(|e| panic!("DeleteTable of {table} answered {e:?}"));
        // The build either ran first or found the row already DELETING.
        let _ = build.await.expect("the build task");
        let status: String =
            sqlx::query_scalar("SELECT table_status FROM tables WHERE table_name = ?")
                .bind(&table)
                .fetch_one(&engine.pool)
                .await
                .expect("row");
        assert_eq!(status, "DELETING", "{table}");
    }
}
