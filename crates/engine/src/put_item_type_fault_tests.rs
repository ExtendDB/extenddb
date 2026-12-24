// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PutItem` answers a value of the wrong JSON type ahead of its own table
//! name checks, which the WebAssembly build reaches without the server's
//! (measured 2026-12-24, us-east-1).

use extenddb_core::error::DynamoDbError;
use serde_json::json;

use crate::test_context::{context_on, memory_engine};

#[tokio::test]
async fn a_type_fault_comes_before_the_table_name_checks() {
    let ctx = context_on(memory_engine().await, "123456789012");
    let key = json!({"pk": {"S": "a"}});
    let bodies = [
        json!({"TableName": "ab", "Item": "x"}),
        json!({"TableName": "a".repeat(256), "Item": {"pk": "a"}}),
        json!({"TableName": "", "Item": key, "ConditionExpression": 5}),
        json!({"TableName": null, "Item": "x"}),
        json!({"Item": {"pk": {"B": "!!"}}}),
    ];
    for body in bodies {
        let answer = crate::put_item::handle_put_item(body.clone(), &ctx).await;
        assert!(
            matches!(answer, Err(DynamoDbError::SerializationException(_))),
            "{body}: {:?}",
            answer.err()
        );
    }
    let answer =
        crate::put_item::handle_put_item(json!({"TableName": "ab", "Item": key}), &ctx).await;
    assert!(
        matches!(answer, Err(DynamoDbError::ValidationException(_))),
        "{:?}",
        answer.err()
    );
}
