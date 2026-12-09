// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live tests of the backfill worker's restore jobs running side by side: a
//! restore's GSI and LSI fill at the same time, and of three indexes at most
//! two fill at once. An index row that holds a `backfill_cursor` while it is
//! CREATING is a job past its first batch; the cursor is unset when the job
//! flips the index ACTIVE. The catalog is polled every 2 ms while the target
//! is CREATING. Same environment as the parent module (`--ignored`).

use std::time::{Duration, Instant};

use extenddb_core::types::{
    AttributeValue, BillingMode, CreateTableInput, GsiInput, Item, KeyType, LsiInput, Projection,
    ProjectionType, ScalarAttributeType, TableStatus,
};
use extenddb_storage::{JobPermit, LegacyBackupReader};
use mongodb::bson::{Document, doc};

use super::{
    ACCOUNT, Fixture, assert_fully_restored_with, attr, count, index_ids, key, restore_request,
    source_table_with, table_doc, wait_for_status,
};
use crate::MongoEngine;
use crate::data::{data_collection_name, item_to_document};

const ITEMS: usize = 20_000;

/// Restore `source`'s backup into `target` and return the most index rows
/// of the target seen holding a cursor at one poll, until it is ACTIVE.
async fn most_filling_at_once(engine: &MongoEngine, source: &str, target: &str) -> u64 {
    let backup = engine
        .create(ACCOUNT, source, "b", JobPermit::detached())
        .await
        .expect("backup");
    let request = restore_request(engine, &backup.backup_arn, target).await;
    engine
        .restore(ACCOUNT, request, JobPermit::detached())
        .await
        .expect("restore");
    let indexes = engine.catalog_db.collection::<Document>("indexes");
    let deadline = Instant::now() + Duration::from_secs(180);
    let mut most = 0;
    loop {
        let table = table_doc(engine, target).await.expect("target");
        if table.get_str("table_status") == Ok("ACTIVE") {
            return most;
        }
        let table_id = table.get_str("table_id").expect("table_id").to_owned();
        let filling = indexes
            .count_documents(doc! {
                "_id.table_id": &table_id,
                "index_status": "CREATING",
                "backfill_cursor": { "$exists": true },
            })
            .await
            .expect("count");
        most = most.max(filling);
        assert!(Instant::now() < deadline, "{target} did not reach ACTIVE");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_a_restores_gsi_and_lsi_fill_side_by_side() {
    let fx = Fixture::new().await;
    source_table_with(&fx.engine, "src", ITEMS).await;
    let most = most_filling_at_once(&fx.engine, "src", "dst").await;
    assert_eq!(most, 2, "the GSI and the LSI never filled at the same time");
    assert_fully_restored_with(&fx.engine, "dst", ITEMS).await;
    fx.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_of_a_restores_three_indexes_at_most_two_fill_at_once() {
    let fx = Fixture::new().await;
    three_index_source(&fx.engine, "src3").await;
    let most = most_filling_at_once(&fx.engine, "src3", "dst3").await;
    assert_eq!(
        most, 2,
        "at most two of the three indexes fill at once, and two do"
    );
    let doc = wait_for_status(&fx.engine, "dst3", "ACTIVE").await;
    let table_id = doc.get_str("table_id").expect("table_id");
    let indexes = index_ids(&fx.engine, table_id).await;
    assert_eq!(indexes.len(), 3);
    for (name, index_id, status) in &indexes {
        assert_eq!(status, "ACTIVE", "{name}");
        assert_eq!(
            count(&fx.engine, &data_collection_name(index_id)).await,
            ITEMS as u64,
            "index {name}"
        );
    }
    fx.finish().await;
}

/// A source table with two GSIs and an LSI over every item.
async fn three_index_source(engine: &MongoEngine, name: &str) {
    let all = Projection {
        projection_type: ProjectionType::All,
        non_key_attributes: None,
    };
    let gsi = |index: &str, attribute: &str| GsiInput {
        index_name: index.to_owned(),
        key_schema: vec![key(attribute, KeyType::Hash)],
        projection: all.clone(),
        provisioned_throughput: None,
        warm_throughput: None,
    };
    let input = CreateTableInput {
        table_name: name.to_owned(),
        key_schema: vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)],
        attribute_definitions: vec![
            attr("pk", ScalarAttributeType::S),
            attr("sk", ScalarAttributeType::N),
            attr("gpk", ScalarAttributeType::S),
            attr("hpk", ScalarAttributeType::S),
            attr("lsk", ScalarAttributeType::N),
        ],
        billing_mode: Some(BillingMode::PayPerRequest),
        global_secondary_indexes: Some(vec![gsi("g1", "gpk"), gsi("g2", "hpk")]),
        local_secondary_indexes: Some(vec![LsiInput {
            index_name: "l1".to_owned(),
            key_schema: vec![key("pk", KeyType::Hash), key("lsk", KeyType::Range)],
            projection: all.clone(),
        }]),
        ..Default::default()
    };
    let desc = engine
        .create_table_impl(ACCOUNT, input.clone(), false)
        .await
        .expect("create source");
    assert_eq!(desc.table_status, TableStatus::Active);
    let docs: Vec<Document> = (0..ITEMS)
        .map(|i| {
            let item: Item = [
                ("pk".to_owned(), AttributeValue::S(format!("p{}", i % 50))),
                ("sk".to_owned(), AttributeValue::N(i.to_string())),
                ("gpk".to_owned(), AttributeValue::S(format!("g{}", i % 7))),
                ("hpk".to_owned(), AttributeValue::S(format!("h{}", i % 5))),
                ("lsk".to_owned(), AttributeValue::N((i * 3).to_string())),
                ("payload".to_owned(), AttributeValue::S("x".repeat(200))),
            ]
            .into_iter()
            .collect();
            item_to_document(&item, &input.key_schema, &input.attribute_definitions)
                .expect("item doc")
        })
        .collect();
    engine
        .data_db
        .collection::<Document>(&data_collection_name(&desc.table_id))
        .insert_many(docs)
        .await
        .expect("seed items");
}
