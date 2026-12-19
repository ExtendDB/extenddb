// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The write units of a write whose condition fails, driven through
//! `handle_request` against an in-memory engine: the metrics of the table the
//! request names record them, and the write throttle takes none of them.

use serde_json::json;

use super::throttle_wire_tests::{build_state, call, create_table};
use crate::AppState;

/// The `ConsumedWriteCapacityUnits` that `operation` recorded on `table`.
fn write_units(state: &AppState, table: &str, operation: &str) -> f64 {
    use extenddb_core::metrics::{Dimension, MetricName, MetricsQuery, TimeWindow};
    let operation = Dimension::Operation(operation.to_owned());
    state
        .metrics
        .query(&MetricsQuery {
            table_name: Some(table.to_owned()),
            metric: Some(MetricName::ConsumedWriteCapacityUnits),
            window: Some(TimeWindow::AllTime),
            ..Default::default()
        })
        .iter()
        .filter(|snapshot| snapshot.dimensions.contains(&operation))
        .map(|snapshot| snapshot.sum)
        .sum()
}

/// A write whose condition fails counts the write units of the stored item
/// the condition was checked on, or 1 for a key with no item, whatever item
/// the write would store, in `ConsumedWriteCapacityUnits`. It counts the same
/// under `ReturnConsumedCapacity` `TOTAL`, whose answer carries no
/// `ConsumedCapacity`, and under `ReturnValuesOnConditionCheckFailure`
/// `ALL_OLD`, whose answer carries the stored item. The write throttle takes
/// none of these units. Measured on `DynamoDB` in us-east-1 on 2026-12-19. A
/// fresh bucket of the table's one write unit holds 1 unit, so it serves the
/// two writes after a failed write only when that write took no units.
#[tokio::test]
async fn a_failed_condition_takes_the_units_of_the_stored_item() {
    let (state, account_id) = build_state().await;
    let table = "failed-conditions";
    create_table(
        &state,
        table,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    let stored = "s".repeat(1511);
    let missing = "m".repeat(1511);
    // 1,513 bytes, smaller than the 3,000 bytes that `put` and `set` store.
    let small = "t".repeat(1511);
    // 3,000 bytes with the attribute names.
    let large = |key: &str| json!({"pk": {"S": key}, "d": {"S": "x".repeat(1486)}});
    // One BatchWriteItem stores both items. It has no top-level `TableName`, so
    // the throttle does not check it or take units for it. After a PutItem of
    // the large item, a second PutItem would be refused.
    let puts = [large(&stored), json!({"pk": {"S": small}})]
        .map(|item| json!({"PutRequest": {"Item": item}}));
    let batch = json!({"RequestItems": {table: puts}});
    let (status, body) = call(&state, "BatchWriteItem", batch).await;
    assert_eq!(status, 200, "{body}");
    let on_stored = "attribute_not_exists(pk)";
    let on_missing = "attribute_exists(pk)";
    let put = |key: &str, condition: &str| {
        json!({"TableName": table, "Item": large(key),
               "ConditionExpression": condition})
    };
    let set = |key: &str, condition: &str| {
        json!({"TableName": table, "Key": {"pk": {"S": key}}, "UpdateExpression": "SET d = :v",
               "ExpressionAttributeValues": {":v": {"S": "x".repeat(1486)}},
               "ConditionExpression": condition})
    };
    // (operation, request, units)
    let rows = [
        ("PutItem", put(&small, on_stored), 2.0),
        ("UpdateItem", set(&small, on_stored), 2.0),
        (
            "DeleteItem",
            json!({"TableName": table, "Key": {"pk": {"S": stored}},
                   "ConditionExpression": on_stored}),
            3.0,
        ),
        (
            "DeleteItem",
            json!({"TableName": table, "Key": {"pk": {"S": stored}},
                   "ConditionExpression": on_stored, "ReturnConsumedCapacity": "TOTAL"}),
            3.0,
        ),
        (
            "DeleteItem",
            json!({"TableName": table, "Key": {"pk": {"S": missing}},
                   "ConditionExpression": on_missing}),
            1.0,
        ),
        (
            "PutItem",
            json!({"TableName": table, "Item": {"pk": {"S": stored}, "n": {"S": "1"}},
                   "ConditionExpression": on_stored}),
            3.0,
        ),
        (
            "PutItem",
            json!({"TableName": table, "Item": {"pk": {"S": stored}, "n": {"S": "1"}},
                   "ConditionExpression": on_stored,
                   "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}),
            3.0,
        ),
        ("PutItem", put(&missing, on_missing), 1.0),
        (
            "UpdateItem",
            json!({"TableName": table, "Key": {"pk": {"S": stored}},
                   "UpdateExpression": "REMOVE d", "ConditionExpression": on_stored}),
            3.0,
        ),
        ("UpdateItem", set(&missing, on_missing), 1.0),
    ];
    let failed = "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException";
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for (operation, request, units) in &rows {
        // The next request registers the table again with a fresh bucket.
        state.throttle.remove_table(&account_id, table);
        let before = write_units(&state, table, operation);
        let (status, body) = call(&state, operation, request.clone()).await;
        let first = (status, body, write_units(&state, table, operation) - before);
        let mut next = Vec::new();
        for _ in 0..2 {
            let (_, body) = call(&state, operation, request.clone()).await;
            next.push(body["__type"].as_str().unwrap_or_default().to_owned());
        }
        got.push((*operation, first, next));
        let mut answer = json!({"__type": failed, "message": "The conditional request failed"});
        if request["ReturnValuesOnConditionCheckFailure"] == "ALL_OLD" {
            answer["Item"] = large(&stored);
        }
        let next = vec![failed.to_owned(); 2];
        want.push((*operation, (400_u16, answer, *units), next));
    }
    assert_eq!(got, want);
}

/// A PartiQL statement whose condition fails, with a stray top-level
/// `TableName` that names another table, records no units under that name and
/// takes none from its write throttle. The service answers such a statement
/// with `ConditionalCheckFailedException` (measured in us-east-1 on
/// 2026-12-19). The other table's fresh bucket of one write unit serves the
/// PutItem after the statements, which it would refuse had they taken their
/// 3 units each from it.
#[tokio::test]
async fn a_failed_statement_charges_nothing_to_a_stray_table_name() {
    let (state, _) = build_state().await;
    let (table, stray) = ("statement-target", "stray-name");
    create_table(&state, table, json!({"BillingMode": "PAY_PER_REQUEST"})).await;
    create_table(
        &state,
        stray,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    // 3,000 bytes with the attribute names.
    let item = json!({"pk": {"S": "p"}, "d": {"S": "x".repeat(2996)}});
    let (status, body) = call(&state, "PutItem", json!({"TableName": table, "Item": item})).await;
    assert_eq!(status, 200, "{body}");
    let statement = json!({
        "Statement": format!("UPDATE \"{table}\" SET q = 1 WHERE pk = 'p' AND zz = 5"),
        "TableName": stray,
    });
    let failed = json!({
        "__type": "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException",
        "message": "The conditional request failed",
    });
    for _ in 0..10 {
        let answer = call(&state, "ExecuteStatement", statement.clone()).await;
        assert_eq!(answer, (400, failed.clone()));
    }
    assert_eq!(write_units(&state, stray, "ExecuteStatement"), 0.0);
    let put = json!({"TableName": stray, "Item": {"pk": {"S": "k"}}});
    let (status, body) = call(&state, "PutItem", put).await;
    assert_eq!(status, 200, "{body}");
}
