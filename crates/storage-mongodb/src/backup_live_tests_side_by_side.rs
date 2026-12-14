// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live tests of the backfill worker's restore jobs running side by side: a
//! restore's GSI and LSI fill at the same time, and of three indexes at most
//! two fill at once. An index row that holds a `backfill_cursor` while it is
//! CREATING is a job past its first batch; the cursor is unset when the job
//! flips the index ACTIVE. The catalog is polled every 2 ms while the target
//! is CREATING. Same environment as the parent module (`--ignored`).

use std::time::{Duration, Instant};

use extenddb_core::types::{Projection, ProjectionType};
use extenddb_storage::{JobPermit, LegacyBackupReader};
use mongodb::bson::{Document, doc};

use super::{
    ACCOUNT, Fixture, assert_fully_restored_with, count, gsi, index_ids, restore_request,
    source_table_with, source_table_with_gsis, table_doc, wait_for_status,
};
use crate::MongoEngine;
use crate::data::data_collection_name;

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

/// The parent module's source table with a second GSI, on `lsk`.
async fn three_index_source(engine: &MongoEngine, name: &str) {
    let all = Projection {
        projection_type: ProjectionType::All,
        non_key_attributes: None,
    };
    let gsis = vec![gsi("g1", "gpk", all.clone()), gsi("g2", "lsk", all)];
    source_table_with_gsis(engine, ACCOUNT, name, ITEMS, gsis).await;
}
