// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The name check against `ExpressionAttributeNames` on the `GetItem`,
//! `Scan` and `BatchGetItem` handlers. Each request is refused before any
//! table is read, so the tables do not exist.

use serde_json::{Value, json};

use crate::test_context::{context_on, memory_engine};

const DUPLICATE: &str =
    "One or more parameter values were invalid: Duplicate value in attribute name: a";
const EMPTY_MAP: &str = "ExpressionAttributeNames must not be empty";

/// The three handlers' answers to a request whose table entry is `request`.
async fn answers(request: Value) -> [String; 3] {
    let ctx = context_on(memory_engine().await, "123456789012");
    let mut get = request.clone();
    get["TableName"] = json!("t");
    get["Key"] = json!({"pk": {"S": "x"}});
    let mut scan = request.clone();
    scan["TableName"] = json!("t");
    let mut keys = request;
    keys["Keys"] = json!([{"pk": {"S": "x"}}]);
    let batch = json!({"RequestItems": {"t": keys}});
    let message =
        |result: Result<crate::DispatchResult, extenddb_core::error::DynamoDbError>| match result {
            Ok(_) => panic!("the request must be refused"),
            Err(err) => err.message().to_owned(),
        };
    [
        message(crate::get_item::handle_get_item(get, &ctx).await),
        message(crate::scan::handle_scan(scan, &ctx).await),
        message(crate::batch_get_item::handle_batch_get_item(batch, &ctx).await),
    ]
}

#[tokio::test]
async fn a_bad_list_is_reported_ahead_of_an_empty_names_map() {
    // Measured in Dec 2026 on GetItem and Scan: the duplicate text.
    let got = answers(json!({"AttributesToGet": ["a", "a"], "ExpressionAttributeNames": {}})).await;
    assert_eq!(got, [DUPLICATE, DUPLICATE, DUPLICATE]);
    let got = answers(json!({"AttributesToGet": [""], "ExpressionAttributeNames": {}})).await;
    assert_eq!(got, ["Empty attribute name"; 3]);
}

#[tokio::test]
async fn a_bad_list_is_reported_ahead_of_unused_names() {
    let got = answers(json!({"AttributesToGet": ["a", "a"],
                             "ExpressionAttributeNames": {"#x": "x"}}))
    .await;
    assert_eq!(got, [DUPLICATE, DUPLICATE, DUPLICATE]);
}

#[tokio::test]
async fn an_empty_names_map_beside_a_good_list_keeps_its_refusal() {
    let got = answers(json!({"AttributesToGet": ["a", "b"], "ExpressionAttributeNames": {}})).await;
    assert_eq!(got, [EMPTY_MAP, EMPTY_MAP, EMPTY_MAP]);
    let got = answers(json!({"ExpressionAttributeNames": {}})).await;
    assert_eq!(got, [EMPTY_MAP, EMPTY_MAP, EMPTY_MAP]);
}

#[tokio::test]
async fn an_oversized_name_is_reported_ahead_of_a_missing_table() {
    // One name of 65536 bytes, on a table that does not exist (us-east-1,
    // 2026-12-13).
    let large = "m".repeat(65_536);
    let got = answers(json!({"AttributesToGet": [large]})).await;
    assert_eq!(
        got,
        ["Attribute name is too large, must be less than 65536 bytes"; 3]
    );
}
