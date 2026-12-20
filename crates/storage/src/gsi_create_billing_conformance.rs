// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Backend-independent check that a store refuses an `UpdateTable` index
//! `Create` whose throughput does not match the billing mode the store reads
//! itself, run by each backend's own test suite against a real database.
//!
//! The engine checks the same rule against the table it reads before the
//! store's write. The store is called here with no engine in front of it, as
//! a request the engine passed reaches it when a billing mode switch commits
//! between the two reads. With `control_plane_delay_seconds` at 0:
//!
//! - A `Create` without `ProvisionedThroughput` on a PROVISIONED table, and a
//!   `Create` with it on a PAY_PER_REQUEST table, each answer
//!   [`StorageError::Validation`] with the sentence of
//!   `extenddb_core::validation::gsi_create_billing`, and the table holds no
//!   index after it.
//! - After each table switches billing mode, the same holds against the mode
//!   it switched to, and a `Create` that matches that mode is accepted.

use futures::future::BoxFuture;
use serde_json::{Value, json};

use extenddb_core::types::{CreateTableInput, DescribeTableInput, TableStatus, UpdateTableInput};
use extenddb_core::validation::gsi_create_billing::{throughput_forbidden, throughput_required};

use crate::TableEngine;
use crate::error::StorageError;

/// Writes `control_plane_delay_seconds` in the backend's settings.
pub type SetDelay<'a> = &'a (dyn Fn(&'static str) -> BoxFuture<'static, ()> + Sync);

/// Run the check on tables named `<prefix>p` and `<prefix>d` of `account_id`.
pub async fn run(
    engine: &dyn TableEngine,
    account_id: &str,
    prefix: &str,
    set_delay: SetDelay<'_>,
) {
    let provisioned = format!("{prefix}p");
    let on_demand = format!("{prefix}d");
    set_delay("0").await;
    create(
        engine,
        account_id,
        &provisioned,
        json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    create(
        engine,
        account_id,
        &on_demand,
        json!({"BillingMode": "PAY_PER_REQUEST"}),
    )
    .await;

    refused(engine, account_id, &provisioned, false).await;
    refused(engine, account_id, &on_demand, true).await;

    // Each table switches mode, as a switch that commits after the engine
    // read the table leaves it.
    update(
        engine,
        account_id,
        &provisioned,
        json!({"BillingMode": "PAY_PER_REQUEST"}),
    )
    .await
    .expect("switch to PAY_PER_REQUEST");
    update(
        engine,
        account_id,
        &on_demand,
        json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await
    .expect("switch to PROVISIONED");
    refused(engine, account_id, &provisioned, true).await;
    refused(engine, account_id, &on_demand, false).await;

    update(engine, account_id, &provisioned, gsi_create(false))
        .await
        .expect("a Create without throughput on the table now PAY_PER_REQUEST");
    update(engine, account_id, &on_demand, gsi_create(true))
        .await
        .expect("a Create with throughput on the table now PROVISIONED");
}

/// The `Create` that does not match the table's mode is refused and leaves
/// the table without an index.
async fn refused(engine: &dyn TableEngine, account_id: &str, table: &str, throughput: bool) {
    let expected = if throughput {
        throughput_forbidden("gsin")
    } else {
        throughput_required("gsin")
    };
    match update(engine, account_id, table, gsi_create(throughput)).await {
        Err(StorageError::Validation(message)) => assert_eq!(message, expected, "{table}"),
        other => panic!("{table}, throughput {throughput}: {other:?}"),
    }
    let desc = engine
        .describe_table(
            account_id,
            DescribeTableInput {
                table_name: table.to_owned(),
            },
        )
        .await
        .expect("DescribeTable");
    assert!(
        desc.global_secondary_indexes.unwrap_or_default().is_empty(),
        "{table}: an index was stored"
    );
}

fn gsi_create(throughput: bool) -> Value {
    let mut create = json!({
        "IndexName": "gsin",
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "KEYS_ONLY"}
    });
    if throughput {
        create["ProvisionedThroughput"] = json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    }
    json!({
        "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": create}]
    })
}

async fn create(engine: &dyn TableEngine, account_id: &str, table: &str, members: Value) {
    let mut body = members;
    body["TableName"] = json!(table);
    body["KeySchema"] = json!([{"AttributeName": "pk", "KeyType": "HASH"}]);
    body["AttributeDefinitions"] = json!([{"AttributeName": "pk", "AttributeType": "S"}]);
    let input: CreateTableInput = serde_json::from_value(body).expect("CreateTable input");
    engine
        .create_table(account_id, input)
        .await
        .expect("CreateTable");
    for _ in 0..100 {
        let desc = engine
            .describe_table(
                account_id,
                DescribeTableInput {
                    table_name: table.to_owned(),
                },
            )
            .await
            .expect("DescribeTable");
        if desc.table_status == TableStatus::Active {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("{table} is not ACTIVE 10 s after CreateTable");
}

async fn update(
    engine: &dyn TableEngine,
    account_id: &str,
    table: &str,
    members: Value,
) -> Result<extenddb_core::types::TableDescription, StorageError> {
    let mut body = members;
    body["TableName"] = json!(table);
    let input: UpdateTableInput = serde_json::from_value(body).expect("UpdateTable input");
    engine.update_table(account_id, input).await
}
