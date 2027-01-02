// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Through the engine: a request sent while an UpdateTable change applies
//! gets the text that names that change (#1091, measured in us-east-1 on
//! 2026-12-24, two tables per row).

use extenddb_storage::server_components::ServerComponentsOptions;
use extenddb_storage_sqlite::SqliteConfig;
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::OperationContext;

const PREFIX: &str = "Attempt to change a resource which is still in use: ";

/// A context on a SQLite catalog holding the ACTIVE PROVISIONED 5/5 table
/// `t`, deletion protected when `protected`, with a control-plane delay of
/// 30 s.
async fn context(dir: &TempDir, protected: bool) -> OperationContext {
    let config = SqliteConfig {
        path: dir.path().join("catalog.sqlite").display().to_string(),
        pool_size: 2,
    };
    let mut options = ServerComponentsOptions::default();
    options.bootstrap_if_uninitialized = true;
    options.release = "test";
    let components =
        (extenddb_storage_sqlite::backend().server_components)(&config, "us-east-1", options)
            .await
            .unwrap_or_else(|e| panic!("server components: {e:?}"));
    let account_id = components
        .catalog_store
        .default_account_id()
        .await
        .unwrap()
        .expect("the bootstrapped account");
    let store = components.catalog_store.clone();
    store
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .unwrap();
    let ctx = crate::test_context::context_on(components.engine, &account_id);
    crate::create_table::handle_create_table(
        json!({
            "TableName": "ttt",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "DeletionProtectionEnabled": protected,
        }),
        &ctx,
    )
    .await
    .expect("create");
    store
        .set_setting("control_plane_delay_seconds", "30")
        .await
        .unwrap();
    ctx
}

async fn update(ctx: &OperationContext, members: Value) -> Result<Value, String> {
    let mut body = members;
    body["TableName"] = json!("ttt");
    crate::update_table::handle_update_table(body, ctx)
        .await
        .map_err(|e| format!("{} {}", e.error_type(), e.message()))
}

fn refused(result: Result<Value, String>) -> String {
    let text = result.expect_err("refused");
    text.strip_prefix("ResourceInUseException ")
        .and_then(|t| t.strip_prefix(PREFIX))
        .unwrap_or_else(|| panic!("{text}"))
        .to_owned()
}

fn units(n: i64) -> Value {
    json!({"ProvisionedThroughput": {"ReadCapacityUnits": n, "WriteCapacityUnits": n}})
}

fn gsi() -> Value {
    json!({
        "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gix",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }}]
    })
}

const CLASS: &str = "STANDARD_INFREQUENT_ACCESS";

#[tokio::test]
async fn units_and_an_index_get_the_text_of_a_class_or_stream_change() {
    let in_class = "when a table class update is in progress. Table: ttt \
                    TableClassUpdateInProgress: STANDARD_INFREQUENT_ACCESS";
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir, false).await;
    update(&ctx, json!({"TableClass": CLASS}))
        .await
        .expect("the class change");
    assert_eq!(
        refused(update(&ctx, units(6)).await),
        format!("Can't change table IOPS {in_class}")
    );
    // Units equal to the stored ones too.
    assert_eq!(
        refused(update(&ctx, units(5)).await),
        format!("Can't change table IOPS {in_class}")
    );
    assert_eq!(
        refused(update(&ctx, gsi()).await),
        format!("Can't create or delete an index {in_class}")
    );

    let dir = TempDir::new().unwrap();
    let ctx = context(&dir, false).await;
    let out = update(
        &ctx,
        json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}}),
    )
    .await
    .expect("the enable");
    let label = out["TableDescription"]["LatestStreamLabel"]
        .as_str()
        .expect("a label")
        .to_owned();
    assert_eq!(
        refused(update(&ctx, units(6)).await),
        format!(
            "Can't change table IOPS when stream status is being updated. Table: ttt \
             Stream: {label} Operation: ENABLE"
        )
    );
    assert_eq!(
        refused(update(&ctx, gsi()).await),
        format!(
            "Can't create or delete an index when stream status is being updated. Table: ttt \
             Stream: {label} Operation: ENABLE"
        )
    );
}

#[tokio::test]
async fn a_capacity_change_refuses_units_equal_to_the_stored_ones() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir, false).await;
    update(&ctx, units(6)).await.expect("the first change");
    for n in [6, 5] {
        assert_eq!(
            refused(update(&ctx, units(n)).await),
            "Table IOPS are currently being updated. Table: ttt"
        );
    }
}

/// The window comes ahead of deletion protection.
#[tokio::test]
async fn delete_table_of_a_protected_table_gets_the_window_text() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir, true).await;
    update(&ctx, units(6)).await.expect("the first change");
    let got = crate::delete_table::handle_delete_table(json!({"TableName": "ttt"}), &ctx)
        .await
        .map_err(|e| format!("{} {}", e.error_type(), e.message()));
    assert_eq!(
        refused(got),
        "Table: ttt is in the process of being updated."
    );
}
