// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Requests sent while an UpdateTable change applies get the refusal that
//! names that change (#1091, measured in us-east-1 on 2026-12-24).

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use serde_json::{Value, json};

use crate::SqliteEngine;

const ACCOUNT: &str = "000000000000";
const PREFIX: &str = "Attempt to change a resource which is still in use: ";

/// An engine holding one ACTIVE PROVISIONED 5/5 table `t`, with a stream
/// when `stream`, and a control-plane delay of 30 s.
async fn engine(stream: bool) -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .expect("account");
    sqlx::query("INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')")
        .execute(&engine.pool)
        .await
        .expect("delay");
    let mut input = json!({
        "TableName": "t",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
    });
    if stream {
        input["StreamSpecification"] =
            json!({"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"});
    }
    engine
        .create_table_impl(
            ACCOUNT,
            serde_json::from_value(input).expect("input"),
            false,
        )
        .await
        .expect("create");
    sqlx::query("UPDATE settings SET value = '30' WHERE key = 'control_plane_delay_seconds'")
        .execute(&engine.pool)
        .await
        .expect("delay");
    engine
}

async fn update(engine: &SqliteEngine, members: &Value) -> Result<(), StorageError> {
    let mut body = members.clone();
    body["TableName"] = json!("t");
    let input = serde_json::from_value(body).expect("an UpdateTable input");
    engine.update_table(ACCOUNT, input).await.map(|_| ())
}

async fn delete(engine: &SqliteEngine) -> Result<(), StorageError> {
    let input = DeleteTableInput {
        table_name: "t".to_owned(),
    };
    engine.delete_table(ACCOUNT, input).await.map(|_| ())
}

fn refused(result: Result<(), StorageError>) -> String {
    match result {
        Err(StorageError::IndexesInUse(text)) => text
            .strip_prefix(PREFIX)
            .unwrap_or_else(|| panic!("{text}"))
            .to_owned(),
        other => panic!("{other:?}"),
    }
}

async fn label(engine: &SqliteEngine) -> String {
    sqlx::query_scalar("SELECT stream_label FROM tables WHERE table_name = 't'")
        .fetch_one(&engine.pool)
        .await
        .expect("a label")
}

fn pt(units: i64) -> Value {
    json!({"ProvisionedThroughput": {"ReadCapacityUnits": units, "WriteCapacityUnits": units}})
}

const CLASS: &str = "STANDARD_INFREQUENT_ACCESS";

#[tokio::test]
async fn a_capacity_change_refuses_each_change_and_delete_table() {
    let enable =
        json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}});
    for (second, want) in [
        (pt(7), "Table IOPS are currently being updated. Table: t"),
        (
            json!({"TableClass": CLASS}),
            "Can't update table class while table IOPS are being updated. Table: t",
        ),
        (
            enable,
            "Can't enable or disable stream while table IOPS are being updated. Table: t",
        ),
    ] {
        let engine = engine(false).await;
        update(&engine, &pt(6)).await.expect("the first change");
        assert_eq!(refused(update(&engine, &second).await), want, "{second}");
    }
    let engine = engine(false).await;
    update(&engine, &pt(6)).await.expect("the first change");
    assert_eq!(
        refused(delete(&engine).await),
        "Table: t is in the process of being updated."
    );
    update(&engine, &json!({"DeletionProtectionEnabled": false}))
        .await
        .expect("served inside the window");
}

/// The window check comes ahead of the refusal of units on an on-demand
/// table.
#[tokio::test]
async fn a_switch_to_on_demand_refuses_units_with_the_window_text() {
    let engine = engine(false).await;
    update(&engine, &json!({"BillingMode": "PAY_PER_REQUEST"}))
        .await
        .expect("the switch");
    assert_eq!(
        refused(update(&engine, &pt(7)).await),
        "Table IOPS are currently being updated. Table: t"
    );
}

#[tokio::test]
async fn a_class_change_names_its_class() {
    let engine = engine(false).await;
    update(&engine, &json!({"TableClass": CLASS}))
        .await
        .expect("the class change");
    assert_eq!(
        refused(update(&engine, &pt(6)).await),
        format!(
            "Can't change table IOPS when a table class update is in progress. Table: t \
             TableClassUpdateInProgress: {CLASS}"
        )
    );
    assert_eq!(
        refused(delete(&engine).await),
        "Table: t is in the process of being updated."
    );
}

#[tokio::test]
async fn a_stream_change_names_its_stream_and_operation() {
    let engine = engine(false).await;
    let enable =
        json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}});
    update(&engine, &enable).await.expect("the enable");
    let enabled = label(&engine).await;
    assert_eq!(
        refused(update(&engine, &pt(6)).await),
        format!(
            "Can't change table IOPS when stream status is being updated. Table: t \
             Stream: {enabled} Operation: ENABLE"
        )
    );
    assert_eq!(
        refused(delete(&engine).await),
        "Cannot delete table while stream is being enabled/disabled."
    );

    let engine = self::engine(true).await;
    let disable = json!({"StreamSpecification": {"StreamEnabled": false}});
    update(&engine, &disable).await.expect("the disable");
    let disabled = label(&engine).await;
    assert_eq!(
        refused(update(&engine, &enable).await),
        format!(
            "A stream status change is currently in progress. Table: t Stream: {disabled} \
             Operation: DISABLE"
        )
    );
}

/// A table outside the window serves the request.
#[tokio::test]
async fn after_the_window_the_request_is_served() {
    let engine = engine(false).await;
    update(&engine, &pt(6)).await.expect("the first change");
    sqlx::query("UPDATE tables SET status_transition_at = NULL WHERE table_name = 't'")
        .execute(&engine.pool)
        .await
        .expect("close the window");
    update(&engine, &json!({"TableClass": CLASS}))
        .await
        .expect("served");
}

/// The window comes ahead of deletion protection, and a GSI Create and
/// units equal to the stored ones are refused in it (measured 2026-12-24).
#[tokio::test]
async fn a_protected_table_an_index_and_equal_units_in_the_window() {
    let engine = engine(false).await;
    update(&engine, &json!({"DeletionProtectionEnabled": true}))
        .await
        .expect("protect");
    update(&engine, &pt(6)).await.expect("the first change");
    assert_eq!(
        refused(delete(&engine).await),
        "Table: t is in the process of being updated."
    );
    let gsi = json!({
        "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gix",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }}]
    });
    assert_eq!(
        refused(update(&engine, &gsi).await),
        "Can't create or delete indexes while table IOPS are being updated. Table: t"
    );
    for units in [6, 5] {
        assert_eq!(
            refused(update(&engine, &pt(units)).await),
            "Table IOPS are currently being updated. Table: t"
        );
    }
}

/// A units change that opens a window in the second of an earlier class
/// change is named as the units change: the throughput record dates its
/// window to the instant, where the class change is in whole seconds.
#[tokio::test]
async fn a_units_change_in_the_second_of_a_class_change_names_itself() {
    let engine = engine(false).await;
    update(&engine, &pt(6)).await.expect("the units change");
    let at: String = sqlx::query_scalar("SELECT status_transition_at FROM tables")
        .fetch_one(&engine.pool)
        .await
        .expect("the window");
    let until = crate::table_helpers::parse_transition_at(Some(&at))
        .expect("a time")
        .expect("a window");
    let second = (until - time::Duration::seconds(30)).unix_timestamp();
    sqlx::query("UPDATE tables SET table_class_updates = ?")
        .bind(format!("[{second}]"))
        .execute(&engine.pool)
        .await
        .expect("a class change in that second");
    assert_eq!(
        refused(update(&engine, &json!({"TableClass": CLASS})).await),
        "Can't update table class while table IOPS are being updated. Table: t"
    );
}

/// Close the window of the last change, as the worker does.
async fn activate(engine: &SqliteEngine) {
    sqlx::query("UPDATE tables SET status_transition_at = NULL WHERE table_name = 't'")
        .execute(&engine.pool)
        .await
        .expect("close the window");
}

/// A billing switch made in the second of an earlier class change, at the
/// default delay, is named as the switch (DynamoDB and main answer the
/// throughput text).
#[tokio::test]
async fn a_switch_in_the_second_of_a_class_change_names_itself() {
    let engine = engine(false).await;
    sqlx::query("UPDATE settings SET value = '0.25' WHERE key = 'control_plane_delay_seconds'")
        .execute(&engine.pool)
        .await
        .expect("delay");
    update(&engine, &json!({"TableClass": CLASS}))
        .await
        .expect("the class change");
    activate(&engine).await;
    update(&engine, &json!({"BillingMode": "PAY_PER_REQUEST"}))
        .await
        .expect("the switch");
    assert_eq!(
        refused(update(&engine, &pt(3)).await),
        "Table IOPS are currently being updated. Table: t"
    );
}

/// A stream window is named by its stored end, whatever delay the settings
/// hold when the next request comes.
#[tokio::test]
async fn a_delay_changed_inside_a_stream_window_keeps_its_name() {
    let engine = engine(false).await;
    update(
        &engine,
        &json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}}),
    )
    .await
    .expect("the stream enable");
    sqlx::query("UPDATE settings SET value = '20' WHERE key = 'control_plane_delay_seconds'")
        .execute(&engine.pool)
        .await
        .expect("delay");
    assert_eq!(
        refused(delete(&engine).await),
        "Cannot delete table while stream is being enabled/disabled."
    );
}
