// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The Scan checks before the IAM decision read the server's limits: beside
//! an invalid `Select`, a filter over a lowered `max_expression_operators`
//! answers the operator count text, not the `Select` text (#1391).

use std::sync::Arc;

use serde_json::json;

use super::throttle_wire_tests::{build_state, call};

#[tokio::test]
async fn an_invalid_select_answers_the_operator_count_of_the_server_limits() {
    let (mut state, _) = build_state().await;
    let mut limits = (*state.limits).clone();
    limits.max_expression_operators = 5;
    Arc::get_mut(&mut state).expect("one owner").limits = Arc::new(limits);

    let (status, body) = call(
        &state,
        "Scan",
        json!({
            "TableName": "scan-select-limits",
            "Select": "bad",
            "FilterExpression": "a = :v AND b = :v AND c = :v AND d = :v",
            "ExpressionAttributeValues": {":v": {"S": "x"}},
        }),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["message"],
        "Invalid FilterExpression: The expression contains too many operators; operator count: 7",
        "{body}"
    );
}
