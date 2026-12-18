// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A GSI that `CreateTable` creates with its table is `CREATING` until the
//! table is `ACTIVE`, and the control plane activates the two in one
//! transaction. The service reports the GSI `CREATING` in the `CreateTable`
//! answer and in each `DescribeTable` while the table is `CREATING`, and both
//! `ACTIVE` in the first answer with the table `ACTIVE` (measured in
//! us-east-1 on 2026-12-18). The replica set and the fixture come from
//! `deleting_window_tests.rs`.

use std::time::{Duration, Instant};

use extenddb_core::types::{DescribeTableInput, TableStatus};
use extenddb_storage::{CancellationToken, WorkerStore};
use futures::TryStreamExt;

use super::*;

/// The `CreateTable` request of `name`: a table with the GSI `by-g`.
fn with_gsi(name: &str) -> CreateTableInput {
    serde_json::from_value(serde_json::json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("create input")
}

/// The table's status and its GSI's in `desc`.
fn statuses(desc: &TableDescription) -> (TableStatus, String) {
    let gsis = desc.global_secondary_indexes.as_ref().expect("the GSI");
    (desc.table_status, gsis[0].index_status.clone())
}

fn creating() -> (TableStatus, String) {
    (TableStatus::Creating, "CREATING".to_owned())
}

fn active() -> (TableStatus, String) {
    (TableStatus::Active, "ACTIVE".to_owned())
}

/// The statuses of `name`, as `DescribeTable` reports them.
async fn described(engine: &MongoEngine, name: &str) -> (TableStatus, String) {
    let desc = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("describe the table");
    statuses(&desc)
}

/// The `index_status` of the GSI document of `table_id`.
async fn stored_gsi_status(engine: &MongoEngine, table_id: &str) -> String {
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .find_one(doc! { "_id": { "table_id": table_id, "index_name": "by-g" } })
        .await
        .expect("read the GSI document")
        .expect("the GSI document")
        .get_str("index_status")
        .expect("index_status")
        .to_owned()
}

fn table_filter(name: &str) -> Document {
    doc! { "_id": { "account_id": ACCOUNT, "table_name": name } }
}

async fn set_delay(engine: &MongoEngine, seconds: &str) {
    engine
        .catalog_db
        .collection::<Document>("settings")
        .update_one(
            doc! { "_id": "control_plane_delay_seconds" },
            doc! { "$set": { "value": seconds } },
        )
        .await
        .expect("set the delay");
}

/// Create `name` while `control_plane_delay_seconds` is 60, so it stays
/// `CREATING` until a test makes its transition due.
async fn create_creating(engine: &MongoEngine, name: &str) -> TableDescription {
    set_delay(engine, "60").await;
    let created = engine
        .create_table(ACCOUNT, with_gsi(name))
        .await
        .expect("create the table");
    assert_eq!(statuses(&created), creating(), "the CreateTable answer");
    created
}

async fn make_due(engine: &MongoEngine, name: &str) {
    engine
        .catalog_db
        .collection::<Document>("tables")
        .update_one(
            table_filter(name),
            doc! { "$set": { "status_transition_at": transition_in(-1) } },
        )
        .await
        .expect("make the transition due");
}

/// The `CreateTable` answer, `DescribeTable` and the catalog report the GSI
/// `CREATING` while its table is, and `ACTIVE` at once for a table created at
/// a delay of 0. A cycle of the GSI backfill worker leaves the `CREATING` GSI
/// alone, the pass that activates the table activates the GSI with it, and the
/// pass leaves a table that is not due, and its GSI, `CREATING`. A description
/// built from a table document read before the activation committed reports
/// the GSI `CREATING` too, though its index document is then `ACTIVE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gsi_created_with_its_table_is_active_with_the_table() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let engine = &f.engine;
    let with = create_creating(engine, "t_with").await;
    let later = create_creating(engine, "t_later").await;
    for (name, desc) in [("t_with", &with), ("t_later", &later)] {
        assert_eq!(described(engine, name).await, creating(), "{name}");
        assert_eq!(stored_gsi_status(engine, &desc.table_id).await, "CREATING");
    }

    // The canary: an ACTIVE table whose GSI is set CREATING, as UpdateTable
    // leaves one it adds, so the worker builds it. The worker takes its jobs
    // in the order of a find with no sort, the order in which the index
    // documents were inserted, so the canary's job runs after the other two.
    // With a delay of 0 the table and its GSI are ACTIVE at once.
    set_delay(engine, "0").await;
    let canary = engine
        .create_table(ACCOUNT, with_gsi("t_canary"))
        .await
        .expect("create the canary");
    assert_eq!(
        statuses(&canary),
        active(),
        "the canary's CreateTable answer"
    );
    assert_eq!(described(engine, "t_canary").await, active(), "the canary");
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .update_one(
            doc! { "_id.table_id": &canary.table_id },
            doc! { "$set": { "index_status": "CREATING" } },
        )
        .await
        .expect("set the canary's GSI CREATING");
    let shutdown = CancellationToken::new();
    let worker = tokio::spawn(crate::ttl_worker::gsi_backfill_worker(
        Arc::new(engine.clone()),
        shutdown.clone(),
    ));
    let deadline = Instant::now() + Duration::from_secs(30);
    while stored_gsi_status(engine, &canary.table_id).await != "ACTIVE" {
        assert!(
            Instant::now() < deadline,
            "the GSI backfill worker built no GSI in 30 s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    shutdown.cancel();
    worker.await.expect("the worker task");
    for (name, desc) in [("t_with", &with), ("t_later", &later)] {
        assert_eq!(
            stored_gsi_status(engine, &desc.table_id).await,
            "CREATING",
            "{name}: the GSI backfill worker leaves the GSI of a CREATING table alone"
        );
    }

    let before = engine
        .catalog_db
        .collection::<Document>("tables")
        .find_one(table_filter("t_with"))
        .await
        .expect("read the table document")
        .expect("the table document");
    make_due(engine, "t_with").await;
    let done = engine
        .process_control_plane_transitions()
        .await
        .expect("a control-plane pass");
    assert_eq!(done, [("t_with".to_owned(), "CREATING → active")]);
    assert_eq!(described(engine, "t_with").await, active());
    assert_eq!(stored_gsi_status(engine, &with.table_id).await, "ACTIVE");
    assert_eq!(
        described(engine, "t_later").await,
        creating(),
        "the table that is not due"
    );
    let straddled = engine
        .doc_to_table_description(&before)
        .await
        .expect("describe from the earlier read");
    assert_eq!(
        statuses(&straddled),
        creating(),
        "a description that read the table before the activation"
    );

    f.finish().await;
}

/// The pass writes the table and its GSI in one transaction. Another
/// transaction holds a write to the GSI document, so the pass's GSI write
/// meets a write conflict: the pass then leaves the table and the GSI
/// `CREATING`, and the next pass activates both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pass_activates_a_table_and_its_gsi_in_one_transaction() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let engine = &f.engine;
    let held = create_creating(engine, "t_held").await;
    make_due(engine, "t_held").await;

    let mut session = engine.client.start_session().await.expect("session");
    session
        .start_transaction()
        .await
        .expect("start a transaction");
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .update_one(
            doc! { "_id.table_id": &held.table_id },
            doc! { "$set": { "held": true } },
        )
        .session(&mut session)
        .await
        .expect("write the GSI document in the transaction");
    let pass = tokio::time::timeout(
        Duration::from_secs(10),
        engine.process_control_plane_transitions(),
    )
    .await;
    assert_eq!(
        described(engine, "t_held").await,
        creating(),
        "after a pass whose GSI write met the held write"
    );
    assert_eq!(stored_gsi_status(engine, &held.table_id).await, "CREATING");
    assert!(
        matches!(&pass, Ok(Ok(done)) if done.is_empty()),
        "the pass meets the held write and activates nothing: {pass:?}"
    );

    session
        .abort_transaction()
        .await
        .expect("end the transaction");
    let done = engine
        .process_control_plane_transitions()
        .await
        .expect("a control-plane pass");
    assert_eq!(done, [("t_held".to_owned(), "CREATING → active")]);
    assert_eq!(described(engine, "t_held").await, active());
    assert_eq!(stored_gsi_status(engine, &held.table_id).await, "ACTIVE");

    f.finish().await;
}

/// `CreateTable` makes the transition due only once it has written every
/// index document. Passes run every millisecond while a `CreateTable` with
/// ten GSIs runs at a delay of 0.001 s, and the table document turns `ACTIVE`
/// with every GSI document `ACTIVE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_during_the_create_activates_the_table_with_every_gsi() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let engine = &f.engine;
    let keys: Vec<String> = (0..10).map(|n| format!("g{n}")).collect();
    let input: CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "t_ten",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": std::iter::once("pk")
            .chain(keys.iter().map(String::as_str))
            .map(|a| serde_json::json!({"AttributeName": a, "AttributeType": "S"}))
            .collect::<Vec<_>>(),
        "GlobalSecondaryIndexes": keys.iter().map(|g| serde_json::json!({
            "IndexName": format!("by-{g}"),
            "KeySchema": [{"AttributeName": g, "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        })).collect::<Vec<_>>(),
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("create input");
    set_delay(engine, "0.001").await;

    let stop = CancellationToken::new();
    let passes = tokio::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        async move {
            while !stop.is_cancelled() {
                engine
                    .process_control_plane_transitions()
                    .await
                    .expect("a control-plane pass");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });
    let created = engine
        .create_table(ACCOUNT, input)
        .await
        .expect("create the table");
    let tables = engine.catalog_db.collection::<Document>("tables");
    let deadline = Instant::now() + Duration::from_secs(10);
    while tables
        .find_one(doc! { "table_id": &created.table_id, "table_status": "ACTIVE" })
        .await
        .expect("read the table document")
        .is_none()
    {
        assert!(Instant::now() < deadline, "the table is not ACTIVE in 10 s");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), passes)
        .await
        .expect("the passes end in 10 s")
        .expect("the pass task");

    let stored: Vec<String> = engine
        .catalog_db
        .collection::<Document>("indexes")
        .find(doc! { "_id.table_id": &created.table_id })
        .await
        .expect("find the GSI documents")
        .try_collect::<Vec<Document>>()
        .await
        .expect("read the GSI documents")
        .iter()
        .map(|d| d.get_str("index_status").unwrap_or("none").to_owned())
        .collect();
    assert_eq!(
        stored,
        vec!["ACTIVE"; 10],
        "the GSI documents of the ACTIVE table"
    );

    f.finish().await;
}
