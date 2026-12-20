// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB run of the UPDATING window checks every backend runs
//! (`extenddb_storage::update_window_conformance`): of capacity changes sent
//! at the same moment one applies, and a value equal to the stored one opens
//! no window. Also the index Create throughput check every backend runs
//! (`extenddb_storage::gsi_create_billing_conformance`).

use bson::{Document, doc};

use super::{finish, scratch_engine};

const ACCOUNT: &str = "111111111111";

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_update_table_opens_one_window_for_changes_sent_together() {
    let engine = scratch_engine().await;
    let settings = engine.catalog_db.collection::<Document>("settings");
    let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
        let settings = settings.clone();
        Box::pin(async move {
            settings
                .update_one(
                    doc! { "_id": "control_plane_delay_seconds" },
                    doc! { "$set": { "value": value } },
                )
                .upsert(true)
                .await
                .expect("delay");
        })
    };
    extenddb_storage::update_window_conformance::run(&engine, ACCOUNT, "w", &set_delay).await;
    finish(engine).await;
}

/// The index Create throughput check every backend runs
/// (`extenddb_storage::gsi_create_billing_conformance`).
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_update_table_checks_an_index_create_against_the_stored_billing_mode() {
    let engine = scratch_engine().await;
    let settings = engine.catalog_db.collection::<Document>("settings");
    let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
        let settings = settings.clone();
        Box::pin(async move {
            settings
                .update_one(
                    doc! { "_id": "control_plane_delay_seconds" },
                    doc! { "$set": { "value": value } },
                )
                .upsert(true)
                .await
                .expect("delay");
        })
    };
    extenddb_storage::gsi_create_billing_conformance::run(&engine, ACCOUNT, "b", &set_delay).await;
    finish(engine).await;
}
