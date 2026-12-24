// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Requests sent while an UpdateTable change applies get the refusal that
//! names that change (#1091, measured in us-east-1 on 2026-12-24).
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component, pointing at a server whose role may create and drop databases.
//! Without it the test reports a skip and passes. With
//! `EXTENDDB_TEST_PG_REQUIRED` set to any value but `0`, the fixture's
//! `base_conn` fails the test instead.

// The fixture re-exports the types the stream disable tests need; this file
// uses its scratch database and table input only.
#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use fixture::{ACCOUNT, Scratch, activate, base_conn, scratch, table_input};
use serde_json::{Value, json};

const PREFIX: &str = "Attempt to change a resource which is still in use: ";
const CLASS: &str = "STANDARD_INFREQUENT_ACCESS";

/// A scratch catalog holding the ACTIVE on-demand table `name`, with a
/// stream when `stream`, and a control-plane delay of 30 s.
async fn table(name: &str, stream: bool) -> Scratch {
    let s = scratch().await;
    s.engine
        .create_table(ACCOUNT, table_input(name, stream))
        .await
        .expect("create the table");
    activate(&s, name).await;
    sqlx::query("UPDATE tables SET status_transition_at = NULL WHERE table_name = $1")
        .bind(name)
        .execute(&s.db)
        .await
        .expect("no window");
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '30') \
         ON CONFLICT (key) DO UPDATE SET value = '30'",
    )
    .execute(&s.db)
    .await
    .expect("delay");
    s
}

async fn update(s: &Scratch, name: &str, members: &Value) -> Result<(), StorageError> {
    let mut body = members.clone();
    body["TableName"] = json!(name);
    let input = serde_json::from_value(body).expect("an UpdateTable input");
    s.engine.update_table(ACCOUNT, input).await.map(|_| ())
}

async fn delete(s: &Scratch, name: &str) -> Result<(), StorageError> {
    let input = DeleteTableInput {
        table_name: name.to_owned(),
    };
    s.engine.delete_table(ACCOUNT, input).await.map(|_| ())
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

async fn label(s: &Scratch, name: &str) -> String {
    sqlx::query_scalar("SELECT stream_label FROM tables WHERE table_name = $1")
        .bind(name)
        .fetch_one(&s.db)
        .await
        .expect("a label")
}

fn skip(test: &str) -> bool {
    if base_conn().is_some() {
        return false;
    }
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no \
         PostgreSQL to build a scratch catalog in."
    );
    true
}

fn provisioned(units: i64) -> Value {
    json!({
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": units, "WriteCapacityUnits": units}
    })
}

fn enable() -> Value {
    json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}})
}

#[tokio::test]
async fn each_change_names_itself_in_its_window() {
    if skip("each_change_names_itself_in_its_window") {
        return;
    }
    const T: &str = "t_update_window";

    let s = table(T, false).await;
    update(&s, T, &provisioned(5)).await.expect("the switch");
    assert_eq!(
        refused(update(&s, T, &json!({"TableClass": CLASS})).await),
        format!("Can't update table class while table IOPS are being updated. Table: {T}")
    );
    assert_eq!(
        refused(update(&s, T, &enable()).await),
        format!("Can't enable or disable stream while table IOPS are being updated. Table: {T}")
    );
    assert_eq!(
        refused(delete(&s, T).await),
        format!("Table: {T} is in the process of being updated.")
    );
    update(&s, T, &json!({"DeletionProtectionEnabled": false}))
        .await
        .expect("served inside the window");
    s.cleanup().await;

    let s = table(T, false).await;
    update(&s, T, &json!({"TableClass": CLASS}))
        .await
        .expect("the class change");
    assert_eq!(
        refused(update(&s, T, &enable()).await),
        format!(
            "Can't change stream status when a table class update is in progress. Table: {T} \
             TableClassUpdateInProgress: {CLASS}"
        )
    );
    s.cleanup().await;

    let s = table(T, false).await;
    update(&s, T, &enable()).await.expect("the enable");
    let enabled = label(&s, T).await;
    assert_eq!(
        refused(update(&s, T, &json!({"TableClass": CLASS})).await),
        format!(
            "Can't update table class when stream status is being updated. Table: {T} \
             Stream: {enabled} Operation: ENABLE"
        )
    );
    assert_eq!(
        refused(delete(&s, T).await),
        "Cannot delete table while stream is being enabled/disabled."
    );
    s.cleanup().await;

    let s = table(T, true).await;
    update(
        &s,
        T,
        &json!({"StreamSpecification": {"StreamEnabled": false}}),
    )
    .await
    .expect("the disable");
    let disabled = label(&s, T).await;
    assert_eq!(
        refused(update(&s, T, &enable()).await),
        format!(
            "A stream status change is currently in progress. Table: {T} Stream: {disabled} \
             Operation: DISABLE"
        )
    );
    s.cleanup().await;
}

/// The window check comes ahead of the refusal of units on an on-demand
/// table.
#[tokio::test]
async fn a_switch_to_on_demand_refuses_units_with_the_window_text() {
    if skip("a_switch_to_on_demand_refuses_units_with_the_window_text") {
        return;
    }
    const T: &str = "t_update_window_switch";
    let s = table(T, false).await;
    update(&s, T, &provisioned(5)).await.expect("the switch");
    sqlx::query("UPDATE tables SET status_transition_at = NULL WHERE table_name = $1")
        .bind(T)
        .execute(&s.db)
        .await
        .expect("close the window");
    update(&s, T, &json!({"BillingMode": "PAY_PER_REQUEST"}))
        .await
        .expect("the switch back");
    let units = json!({"ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 7}});
    assert_eq!(
        refused(update(&s, T, &units).await),
        format!("Table IOPS are currently being updated. Table: {T}")
    );
    s.cleanup().await;
}

/// The pairs the SQLite store tests cover beside the ones above, on
/// PostgreSQL (measured 2026-12-24).
#[tokio::test]
async fn units_index_and_protection_in_each_window() {
    if skip("units_index_and_protection_in_each_window") {
        return;
    }
    const T: &str = "t_update_window_pairs";
    let units = |n: i64| json!({"ProvisionedThroughput": {"ReadCapacityUnits": n, "WriteCapacityUnits": n}});
    let gsi = json!({
        "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gix",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }}]
    });

    let s = table(T, false).await;
    update(&s, T, &json!({"DeletionProtectionEnabled": true}))
        .await
        .expect("protect");
    update(&s, T, &provisioned(5)).await.expect("the switch");
    for n in [6, 5] {
        assert_eq!(
            refused(update(&s, T, &units(n)).await),
            format!("Table IOPS are currently being updated. Table: {T}")
        );
    }
    assert_eq!(
        refused(update(&s, T, &gsi).await),
        format!("Can't create or delete indexes while table IOPS are being updated. Table: {T}")
    );
    assert_eq!(
        refused(delete(&s, T).await),
        format!("Table: {T} is in the process of being updated.")
    );
    s.cleanup().await;

    let s = table(T, false).await;
    update(&s, T, &provisioned(5)).await.expect("the switch");
    sqlx::query("UPDATE tables SET status_transition_at = NULL WHERE table_name = $1")
        .bind(T)
        .execute(&s.db)
        .await
        .expect("close the window");
    update(&s, T, &json!({"TableClass": CLASS}))
        .await
        .expect("served after the window");
    assert_eq!(
        refused(update(&s, T, &units(6)).await),
        format!(
            "Can't change table IOPS when a table class update is in progress. Table: {T} \
             TableClassUpdateInProgress: {CLASS}"
        )
    );
    assert_eq!(
        refused(update(&s, T, &gsi).await),
        format!(
            "Can't create or delete an index when a table class update is in progress. \
             Table: {T} TableClassUpdateInProgress: {CLASS}"
        )
    );
    s.cleanup().await;

    let s = table(T, false).await;
    update(&s, T, &provisioned(5)).await.expect("the switch");
    sqlx::query("UPDATE tables SET status_transition_at = NULL WHERE table_name = $1")
        .bind(T)
        .execute(&s.db)
        .await
        .expect("close the window");
    update(&s, T, &enable()).await.expect("the enable");
    let enabled = label(&s, T).await;
    assert_eq!(
        refused(update(&s, T, &units(6)).await),
        format!(
            "Can't change table IOPS when stream status is being updated. Table: {T} \
             Stream: {enabled} Operation: ENABLE"
        )
    );
    s.cleanup().await;
}
