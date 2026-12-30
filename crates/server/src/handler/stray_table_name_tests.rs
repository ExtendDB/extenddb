// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! A top-level `TableName` that a batch, transaction or PartiQL request does
//! not take is ignored by the throttle: the request is not checked against
//! the table it names, and its units are not taken from that table's buckets.
//! On the service, with `<hot>` provisioned at 1 read and 1 write unit and
//! `<cold>` on demand, each request below acting on `<cold>` with
//! `"TableName": "<hot>"` answered 200 with its `ConsumedCapacity` on `<cold>`
//! only, and answered 200 right after `<hot>` refused a PutItem or a GetItem
//! with ProvisionedThroughputExceededException (measured 2026-12-28 in
//! us-east-1, twice each).

use serde_json::{Value, json};

use super::throttle_wire_tests::{build_state, call, create_table};

const HOT: &str = "stray-hot";
const COLD: &str = "stray-cold";

fn put(key: &str) -> Value {
    json!({"pk": {"S": key}, "v": {"S": "x".repeat(9000)}})
}

/// The requests of the measurement, each on `COLD` with `"TableName": HOT`.
fn stray_requests() -> Vec<(&'static str, Value)> {
    let keys: Vec<String> = (0..10).map(|i| format!("t{i}")).collect();
    vec![
        (
            "TransactWriteItems",
            json!({"TableName": HOT, "TransactItems": keys.iter()
                .map(|k| json!({"Put": {"TableName": COLD, "Item": put(k)}}))
                .collect::<Vec<_>>()}),
        ),
        (
            "TransactGetItems",
            json!({"TableName": HOT, "TransactItems": keys.iter()
                .map(|k| json!({"Get": {"TableName": COLD, "Key": {"pk": {"S": k}}}}))
                .collect::<Vec<_>>()}),
        ),
        (
            "BatchWriteItem",
            json!({"TableName": HOT, "RequestItems": {COLD: keys.iter()
                .map(|k| json!({"PutRequest": {"Item": put(k)}}))
                .collect::<Vec<_>>()}}),
        ),
        (
            "BatchGetItem",
            json!({"TableName": HOT, "RequestItems": {COLD: {"Keys": keys.iter()
                .map(|k| json!({"pk": {"S": k}}))
                .collect::<Vec<_>>()}}}),
        ),
        (
            "ExecuteStatement",
            json!({"TableName": HOT,
                "Statement": format!("SELECT * FROM \"{COLD}\" WHERE pk = 't0'")}),
        ),
        (
            "ExecuteTransaction",
            json!({"TableName": HOT, "TransactStatements": keys.iter()
                .map(|k| json!({"Statement": format!("SELECT * FROM \"{COLD}\" WHERE pk = '{k}'")}))
                .collect::<Vec<_>>()}),
        ),
        (
            "ExecuteTransaction",
            json!({"TableName": HOT, "TransactStatements": keys.iter()
                .map(|k| json!({"Statement": format!("UPDATE \"{COLD}\" SET w = 1 WHERE pk = '{k}'")}))
                .collect::<Vec<_>>()}),
        ),
        (
            "ExecuteStatement",
            json!({"TableName": HOT,
                "Statement": format!("UPDATE \"{COLD}\" SET w = 2 WHERE pk = 't0'")}),
        ),
        (
            "BatchExecuteStatement",
            json!({"TableName": HOT, "Statements": keys.iter()
                .map(|k| json!({"Statement": format!("SELECT * FROM \"{COLD}\" WHERE pk = '{k}'")}))
                .collect::<Vec<_>>()}),
        ),
    ]
}

/// Write the items the requests read and update, without a stray member.
async fn seed(state: &std::sync::Arc<crate::AppState>) {
    let mut seed = stray_requests().swap_remove(0).1;
    seed.as_object_mut().expect("object").remove("TableName");
    let (status, answer) = call(state, "TransactWriteItems", seed).await;
    assert_eq!(status, 200, "seed {COLD}: {answer}");
}

async fn tables() -> (std::sync::Arc<crate::AppState>, String) {
    let (state, account_id) = build_state().await;
    create_table(
        &state,
        HOT,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    create_table(&state, COLD, json!({"BillingMode": "PAY_PER_REQUEST"})).await;
    (state, account_id)
}

/// A served request takes none of its units from the buckets of the table a
/// stray `TableName` names (#1688).
#[tokio::test]
async fn a_stray_table_name_is_not_charged() {
    // Fresh tables per request: one PutItem a second is all `HOT` serves.
    for (operation, mut body) in stray_requests() {
        let (state, _) = tables().await;
        seed(&state).await;
        body["ReturnConsumedCapacity"] = json!("TOTAL");
        let (status, answer) = call(&state, operation, body).await;
        assert_eq!(status, 200, "{operation}: {answer}");
        // The answer counts units on `COLD` only.
        assert!(!answer.to_string().contains(HOT), "{operation}: {answer}");
        let (status, answer) = call(
            &state,
            "PutItem",
            json!({"TableName": HOT, "Item": {"pk": {"S": "h"}}}),
        )
        .await;
        assert_eq!(status, 200, "PutItem on {HOT} after {operation}: {answer}");
        let (status, answer) = call(
            &state,
            "GetItem",
            json!({"TableName": HOT, "Key": {"pk": {"S": "h"}}}),
        )
        .await;
        assert_eq!(status, 200, "GetItem on {HOT} after {operation}: {answer}");
    }
}

/// A request is not refused because the table a stray `TableName` names has
/// no capacity left (#1536). The server checks no PartiQL request against any
/// table, so those rows guard a future check only.
#[tokio::test]
async fn a_stray_table_name_is_not_checked() {
    let (state, account_id) = tables().await;
    seed(&state).await;
    for (operation, body) in stray_requests() {
        state.throttle.consume(&account_id, HOT, 1.0e9, 1.0e9);
        let (status, answer) = call(&state, operation, body).await;
        assert_eq!(status, 200, "{operation}: {answer}");
    }
}

/// A BatchWriteItem whose stray `TableName` names the table its own items act
/// on gets the answer of the same request without the member. On the service,
/// with that table drained by PutItems refused with
/// ProvisionedThroughputExceededException, both answered 200 with 1.0 unit on
/// that table (us-east-1, 2026-12-28, twice each).
#[tokio::test]
async fn a_stray_table_name_of_the_batch_table_changes_nothing() {
    let mut answers = Vec::new();
    for stray in [true, false] {
        let (state, account_id) = tables().await;
        state.throttle.consume(&account_id, HOT, 1.0e9, 1.0e9);
        let mut body =
            json!({"RequestItems": {HOT: [{"PutRequest": {"Item": {"pk": {"S": "s"}}}}]}});
        if stray {
            body["TableName"] = json!(HOT);
        }
        answers.push(call(&state, "BatchWriteItem", body).await);
    }
    assert_eq!(answers[0], answers[1]);
}
