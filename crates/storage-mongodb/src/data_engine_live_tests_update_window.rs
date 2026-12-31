// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB run of the UPDATING window checks every backend runs
//! (`extenddb_storage::update_window_conformance`): of capacity changes sent
//! at the same moment one applies, and a ProvisionedThroughput equal to the
//! stored units is refused and opens no window. Also the end of the table's
//! warm throughput record after a capacity change, which this backend writes
//! after the table document.

use bson::{Document, doc};
use extenddb_core::types::{CreateTableInput, UpdateTableInput};
use extenddb_storage::TableEngine;
use mongodb::Collection;

use super::{finish, scratch_engine};

const ACCOUNT: &str = "111111111111";

/// Write `control_plane_delay_seconds` to `settings`.
async fn write_delay(settings: Collection<Document>, value: &str) {
    settings
        .update_one(
            doc! { "_id": "control_plane_delay_seconds" },
            doc! { "$set": { "value": value } },
        )
        .upsert(true)
        .await
        .expect("delay");
}

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_update_table_opens_one_window_for_changes_sent_together() {
    let engine = scratch_engine().await;
    let settings = engine.catalog_db.collection::<Document>("settings");
    let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
        Box::pin(write_delay(settings.clone(), value))
    };
    extenddb_storage::update_window_conformance::run(&engine, ACCOUNT, "w", &set_delay).await;
    finish(engine).await;
}

/// The table's warm throughput record of a capacity change ends at the
/// `status_transition_at` that the change writes (#2592). Each row is a
/// change from a PROVISIONED table, with the `WarmThroughput` that the engine
/// adds to it: new units (the pair the table reported before) and a switch to
/// `PAY_PER_REQUEST` (the raised on-demand pair).
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_a_capacity_change_ends_the_warm_record_with_the_status_window() {
    let rows = [
        (
            "units",
            serde_json::json!({
                "ProvisionedThroughput": {"ReadCapacityUnits": 10, "WriteCapacityUnits": 10},
                "WarmThroughput": {"ReadUnitsPerSecond": 5, "WriteUnitsPerSecond": 5}
            }),
            true,
        ),
        (
            "on-demand",
            serde_json::json!({
                "BillingMode": "PAY_PER_REQUEST",
                "WarmThroughput": {"ReadUnitsPerSecond": 12000, "WriteUnitsPerSecond": 4000}
            }),
            false,
        ),
    ];
    let engine = scratch_engine().await;
    let settings = engine.catalog_db.collection::<Document>("settings");
    for (table, mut change, capacity_change) in rows {
        write_delay(settings.clone(), "0").await;
        let create: CreateTableInput = serde_json::from_value(serde_json::json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
        }))
        .expect("CreateTable input");
        engine
            .create_table(ACCOUNT, create)
            .await
            .expect("CreateTable");
        write_delay(settings.clone(), "3600").await;
        change["TableName"] = table.into();
        let change: UpdateTableInput = serde_json::from_value(change).expect("UpdateTable input");
        engine
            .update_table(ACCOUNT, change)
            .await
            .expect("UpdateTable");

        let stored = engine
            .catalog_db
            .collection::<Document>("tables")
            .find_one(doc! { "_id": { "account_id": ACCOUNT, "table_name": table } })
            .await
            .expect("read the table document")
            .expect("the table document");
        let status_until = crate::backup_catalog::datetime_epoch_secs(
            *stored
                .get_datetime("status_transition_at")
                .expect("the window the change opened"),
        );
        let record = crate::warm_throughput::warm_record_from_doc(&stored).expect("a record");
        assert_eq!(
            record.capacity_change, capacity_change,
            "{table}: {record:?}"
        );
        assert_eq!(record.updating_until, status_until, "{table}: {record:?}");
    }
    finish(engine).await;
}
