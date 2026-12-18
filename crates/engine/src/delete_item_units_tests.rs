// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The write units a `DeleteItem` counts for the `ConsumedWriteCapacityUnits`
//! metric and the write throttle, with or without `ReturnConsumedCapacity`:
//! the size of the deleted item, or 1 unit for a key that holds no item
//! (measured 2026-12-18 on the metric, with keys of 1,511 characters).

use serde_json::json;

use crate::dispatch;
use crate::test_context::catalog_context;

#[tokio::test]
async fn a_delete_counts_the_deleted_item_or_1_unit_for_none() {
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
    // The key is 1,513 bytes with the attribute name (2 units), the item
    // 3,000 bytes (3 units).
    let key = json!({"pk": {"S": "k".repeat(1511)}});
    let item = json!({"pk": {"S": "k".repeat(1511)}, "d": {"S": "x".repeat(1486)}});

    // (row, other request member, item stored first, metric units,
    // `CapacityUnits`, `Attributes` is the item)
    let rows = [
        ("stored", None, true, 3.0, None, None),
        ("missing", None, false, 1.0, None, None),
        (
            "missing, TOTAL",
            Some(("ReturnConsumedCapacity", "TOTAL")),
            false,
            1.0,
            Some(1.0),
            None,
        ),
        (
            "stored, ALL_OLD",
            Some(("ReturnValues", "ALL_OLD")),
            true,
            3.0,
            None,
            Some(true),
        ),
    ];
    let mut answers = Vec::new();
    for (row, member, stored, ..) in rows {
        if stored {
            let put = json!({"TableName": "units", "Item": item});
            let _ = dispatch("PutItem", put, &ctx, "").await.expect("put");
        }
        let mut request = json!({"TableName": "units", "Key": key});
        if let Some((name, value)) = member {
            request[name] = json!(value);
        }
        let delete = dispatch("DeleteItem", request, &ctx, "")
            .await
            .expect("delete");
        answers.push((
            row,
            delete.metrics.write_capacity_units,
            delete.body["ConsumedCapacity"]["CapacityUnits"].as_f64(),
            delete.body.get("Attributes").map(|old| *old == item),
        ));
    }
    let expected: Vec<_> = rows
        .iter()
        .map(|&(row, _, _, units, capacity, returned)| (row, units, capacity, returned))
        .collect();
    assert_eq!(answers, expected);
}
