// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of the control plane's answer to a catalog read that
//! fails (#1451): a fault before the request has written is `Transient`,
//! which the engine answers 503, and a fault after a write is `Internal`,
//! which it answers 500, because the change can have applied. The fault is
//! the `failCommand` fail point on the `find` commands of the catalog's
//! `tables` or `indexes` collection, after the first `skip` finds, so the
//! replica set must run with `--setParameter enableTestCommands=1`.

use bson::{Document, doc};
use extenddb_core::types::{CreateTableInput, ListTablesInput, UpdateTableInput};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use futures::TryStreamExt;

use super::{finish, scratch_engine};
use crate::MongoEngine;

const ACCOUNT: &str = "111111111111";
/// The fail point is one per server, so the tests of this file take turns.
static FAIL_POINT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
/// More finds than any request below makes, so the last cells fault none.
const SKIPS: u32 = 8;

/// Fail every `find` on `collection` of the catalog after the first `skip`,
/// with NetworkTimeout (89), a code the driver and `catalog_read_err` read as
/// a read that can be sent again.
async fn fail_finds(engine: &MongoEngine, collection: &str, skip: u32) {
    let namespace = format!("{}.{collection}", engine.catalog_db.name());
    engine
        .client
        .database("admin")
        .run_command(doc! {
            "configureFailPoint": "failCommand",
            "mode": { "skip": skip },
            "data": { "failCommands": ["find"], "errorCode": 89, "namespace": namespace },
        })
        .await
        .expect("failCommand: run mongod with --setParameter enableTestCommands=1");
}

async fn clear_fault(engine: &MongoEngine) {
    engine
        .client
        .database("admin")
        .run_command(doc! { "configureFailPoint": "failCommand", "mode": "off" })
        .await
        .expect("failCommand off");
}

/// An engine on fresh databases whose CreateTable answers an ACTIVE table.
async fn active_engine() -> MongoEngine {
    let engine = scratch_engine().await;
    engine
        .catalog_db
        .collection::<Document>("settings")
        .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
        .await
        .expect("settings");
    engine
}

/// The catalog documents a change to the table can touch.
async fn catalog(engine: &MongoEngine) -> Vec<Document> {
    let mut docs = Vec::new();
    for name in ["tables", "indexes"] {
        let found: Vec<Document> = engine
            .catalog_db
            .collection::<Document>(name)
            .find(doc! {})
            .await
            .expect("find")
            .try_collect()
            .await
            .expect("collect");
        docs.extend(found);
    }
    docs
}

fn update(body: serde_json::Value) -> UpdateTableInput {
    let mut body = body;
    body["TableName"] = "t".into();
    serde_json::from_value(body).expect("UpdateTableInput")
}

/// Each UpdateTable shape, with the reads it makes before and after its
/// writes: the table document, the billing mode (a throughput change without
/// a BillingMode), the stream change, the index list and the attribute
/// definitions of a GSI Create.
fn shapes() -> Vec<(&'static str, UpdateTableInput)> {
    vec![
        (
            "ProvisionedThroughput",
            update(serde_json::json!({
                "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 }
            })),
        ),
        (
            "StreamSpecification",
            update(serde_json::json!({
                "StreamSpecification": { "StreamEnabled": true, "StreamViewType": "KEYS_ONLY" }
            })),
        ),
        (
            "DeletionProtectionEnabled",
            update(serde_json::json!({ "DeletionProtectionEnabled": true })),
        ),
        ("GSI Create", gsi_create(serde_json::json!({}))),
        (
            "GSI Create with DeletionProtectionEnabled",
            gsi_create(serde_json::json!({ "DeletionProtectionEnabled": true })),
        ),
    ]
}

/// A GSI Create on a new attribute, with the other members of `body`. With a
/// table change beside it, the attribute definitions read follows a write.
fn gsi_create(mut body: serde_json::Value) -> UpdateTableInput {
    body["AttributeDefinitions"] = serde_json::json!([
        { "AttributeName": "pk", "AttributeType": "S" },
        { "AttributeName": "g", "AttributeType": "S" }
    ]);
    body["GlobalSecondaryIndexUpdates"] = serde_json::json!([{ "Create": {
        "IndexName": "g1",
        "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
        "Projection": { "ProjectionType": "ALL" },
        "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 }
    }}]);
    update(body)
}

/// A request answered for one cell: whether it failed and whether the
/// catalog changed.
enum Cell {
    Answered,
    Failed { error: StorageError, changed: bool },
}

/// Each cell of every UpdateTable shape, every collection and every skip, on
/// a fresh table: a fault that leaves the catalog as it was is `Transient`,
/// and a fault after the catalog changed is not. Some cell of each shape
/// fails before a write, and some GSI Create cell fails after one.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_update_table_read_fault_is_transient_only_before_a_write() {
    let _turn = FAIL_POINT.lock().await;
    let engine = active_engine().await;
    let create: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "t",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 }
    }))
    .expect("CreateTableInput");
    let mut wrong = Vec::new();
    for (shape, input) in shapes() {
        let mut before_write = 0;
        let mut after_write = 0;
        for collection in ["tables", "indexes"] {
            for skip in 0..SKIPS {
                engine
                    .create_table(ACCOUNT, create.clone())
                    .await
                    .expect("create");
                let start = catalog(&engine).await;
                fail_finds(&engine, collection, skip).await;
                let result = engine.update_table(ACCOUNT, input.clone()).await;
                clear_fault(&engine).await;
                let cell = match result {
                    Ok(_) => Cell::Answered,
                    Err(error) => Cell::Failed {
                        error,
                        changed: catalog(&engine).await != start,
                    },
                };
                if let Cell::Failed { error, changed } = cell {
                    let transient = matches!(error, StorageError::Transient(_));
                    if changed {
                        after_write += 1;
                    } else {
                        before_write += 1;
                    }
                    if transient == changed {
                        wrong.push(format!(
                            "{shape}, {collection} after {skip} finds: changed {changed}, {error:?}"
                        ));
                    }
                }
                engine
                    .catalog_db
                    .collection::<Document>("tables")
                    .delete_many(doc! {})
                    .await
                    .expect("clear tables");
                engine
                    .catalog_db
                    .collection::<Document>("indexes")
                    .delete_many(doc! {})
                    .await
                    .expect("clear indexes");
            }
        }
        assert!(before_write > 0, "{shape}: no cell failed before a write");
        if shape.starts_with("GSI Create") {
            assert!(after_write > 0, "{shape}: no cell failed after a write");
        }
    }
    finish(engine).await;
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// DescribeTable's index list read and ListTables' read: a fault is
/// `Transient`.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_describe_and_list_tables_read_fault_is_transient() {
    let _turn = FAIL_POINT.lock().await;
    use extenddb_core::types::DescribeTableInput;

    let engine = active_engine().await;
    let create: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "t",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("CreateTableInput");
    engine.create_table(ACCOUNT, create).await.expect("create");

    fail_finds(&engine, "indexes", 0).await;
    let describe = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: "t".to_owned(),
            },
        )
        .await;
    clear_fault(&engine).await;
    fail_finds(&engine, "tables", 0).await;
    let list = engine
        .list_tables(
            ACCOUNT,
            ListTablesInput {
                limit: None,
                exclusive_start_table_name: None,
            },
        )
        .await;
    clear_fault(&engine).await;
    finish(engine).await;
    assert!(
        matches!(describe, Err(StorageError::Transient(_))),
        "DescribeTable: {describe:?}"
    );
    assert!(
        matches!(list, Err(StorageError::Transient(_))),
        "ListTables: {list:?}"
    );
}
