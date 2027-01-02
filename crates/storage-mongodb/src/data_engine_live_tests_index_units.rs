// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB test of an UpdateTable that sets the table's units and an
//! index's units: both apply together, and an Update naming an index removed
//! since the engine's check is IndexNotFound and leaves the table's units as
//! they were.

use bson::{Document, doc};
use extenddb_core::types::{CreateTableInput, UpdateTableInput};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;

use super::{finish, scratch_engine};

const ACCOUNT: &str = "111111111111";

fn update(members: serde_json::Value) -> UpdateTableInput {
    let mut body = serde_json::json!({ "TableName": "t" });
    body.as_object_mut()
        .expect("object")
        .extend(members.as_object().expect("members").clone());
    serde_json::from_value(body).expect("UpdateTable input")
}

fn index_units(rcu: i64) -> serde_json::Value {
    serde_json::json!({
        "ProvisionedThroughput": { "ReadCapacityUnits": rcu, "WriteCapacityUnits": 5 },
        "GlobalSecondaryIndexUpdates": [{ "Update": {
            "IndexName": "gup",
            "ProvisionedThroughput": { "ReadCapacityUnits": 9, "WriteCapacityUnits": 9 }
        }}]
    })
}

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_update_table_writes_table_and_index_units_together() {
    let engine = scratch_engine().await;
    engine
        .catalog_db
        .collection::<Document>("settings")
        .update_one(
            doc! { "_id": "control_plane_delay_seconds" },
            doc! { "$set": { "value": "0" } },
        )
        .upsert(true)
        .await
        .expect("delay");
    let create: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "t",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": "gk", "AttributeType": "S" }
        ],
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 },
        "GlobalSecondaryIndexes": [{
            "IndexName": "gup",
            "KeySchema": [{ "AttributeName": "gk", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" },
            "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 }
        }]
    }))
    .expect("CreateTable input");
    engine.create_table(ACCOUNT, create).await.expect("create");
    let units = |desc: &extenddb_core::types::TableDescription| {
        let index = desc
            .global_secondary_indexes
            .iter()
            .flatten()
            .find_map(|g| g.provisioned_throughput.as_ref())
            .map(|pt| pt.read_capacity_units);
        (desc.provisioned_throughput.read_capacity_units, index)
    };

    let desc = engine
        .update_table(ACCOUNT, update(index_units(6)))
        .await
        .expect("table and index units");
    assert_eq!(units(&desc), (6, Some(9)));

    engine
        .update_table(
            ACCOUNT,
            update(serde_json::json!({
                "GlobalSecondaryIndexUpdates": [{ "Delete": { "IndexName": "gup" } }]
            })),
        )
        .await
        .expect("delete gup");
    // The engine checked that gup exists before the Delete committed.
    let refused = engine
        .update_table(ACCOUNT, update(index_units(7)))
        .await
        .expect_err("gup is gone");
    assert!(
        matches!(&refused, StorageError::IndexNotFound(name) if name == "gup"),
        "{refused:?}"
    );
    let desc = engine
        .describe_table_impl(ACCOUNT, "t")
        .await
        .expect("describe");
    assert_eq!(units(&desc), (6, None), "the refused Update wrote nothing");
    finish(engine).await;
}
