// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The write units a `DeleteItem` counts for the `ConsumedWriteCapacityUnits`
//! metric and the write throttle. A delete that reads the item and finds none
//! counts 1 unit (measured 2026-12-18 with keys of 11 and 1,511 characters).
//! A delete that does not read the item (no `ReturnConsumedCapacity`, stream
//! or `ALL_OLD`) counts the size of the key.

use serde_json::json;

use crate::dispatch;
use crate::test_context::catalog_context;

#[tokio::test]
async fn a_delete_counts_the_item_it_read_or_the_key_when_it_read_none() {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let ctx = catalog_context(&dir).await;
    let table = json!({
        "TableName": "units",
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    });
    let _ = dispatch("CreateTable", table, &ctx, "")
        .await
        .expect("table");
    // 1,513 bytes with the attribute name: 2 units.
    let key = json!({"pk": {"S": "k".repeat(1511)}});
    let put = json!({"TableName": "units", "Item": key});
    let _ = dispatch("PutItem", put, &ctx, "").await.expect("put");

    // The stored item is only its key, so the key's 2 units are its size.
    let unread = json!({"TableName": "units", "Key": key});
    let unread = dispatch("DeleteItem", unread, &ctx, "")
        .await
        .expect("delete");
    // The key now holds no item: read and found missing, 1 unit.
    let read = json!({"TableName": "units", "Key": key, "ReturnConsumedCapacity": "TOTAL"});
    let read = dispatch("DeleteItem", read, &ctx, "")
        .await
        .expect("delete");

    assert_eq!(
        (
            unread.metrics.write_capacity_units,
            read.metrics.write_capacity_units,
            read.body["ConsumedCapacity"]["CapacityUnits"].as_f64(),
        ),
        (2.0, 1.0, Some(1.0))
    );
}
