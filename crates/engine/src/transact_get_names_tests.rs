// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `TransactGetItems` table name length checks: the one before
//! authorization in `check_request_item_counts` and the one in the handler,
//! measured on the service in us-east-1 on 2026-12-24 and 2026-12-30, each
//! request sent twice.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;

use crate::check_request_item_counts;
use crate::test_context::{context_on, memory_engine};

const SHORT: &str = "Member must have length greater than or equal to 3";
const OTHER: &str = "arn:aws:dynamodb:us-east-1:111122223333:table/abc";

fn body(gets: &[Value]) -> Value {
    json!({ "TransactItems": gets })
}

fn get(name: &str) -> Value {
    json!({ "Get": { "TableName": name, "Key": { "pk": { "S": "a" } } } })
}

fn short_at(n: usize) -> String {
    format!(
        "1 validation error detected: Value 'ab' at 'transactItems.{n}.member.get.tableName' \
        failed to satisfy constraint: {SHORT}"
    )
}

fn validation(result: Result<(), DynamoDbError>) -> Option<String> {
    match result {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

#[test]
fn a_name_of_a_bad_length_is_refused_before_authorization() {
    let limits = LimitsConfig::default();
    let check = |b: &Value| validation(check_request_item_counts("TransactGetItems", b, &limits));
    assert_eq!(check(&body(&[get("ab"), get(OTHER)])), Some(short_at(1)));
    assert_eq!(check(&body(&[get(OTHER), get("ab")])), Some(short_at(2)));
    assert_eq!(
        check(&body(&[get(""), get(OTHER)])),
        Some(
            "1 validation error detected: Value at 'TransactItems.0.member.Get.TableName' \
            failed to satisfy constraint: Member must have length greater than or equal to 1"
                .to_owned()
        )
    );
    assert_eq!(check(&body(&[get("abc"), get(OTHER)])), None);
    // A value of another JSON type is left to the handler's read.
    let projection = json!({ "Get": {
        "TableName": "ab", "Key": { "pk": { "S": "a" } }, "ProjectionExpression": 5,
    } });
    assert_eq!(check(&body(&[projection])), None);
}

#[test]
fn the_check_before_authorization_takes_the_deployments_bounds() {
    let limits = LimitsConfig {
        min_table_name_length: 1,
        ..LimitsConfig::default()
    };
    let b = body(&[get("ab"), get(OTHER)]);
    assert_eq!(
        validation(check_request_item_counts("TransactGetItems", &b, &limits)),
        None
    );
}

#[tokio::test]
async fn the_handler_refuses_a_name_of_a_bad_length_before_the_projection() {
    let ctx = context_on(memory_engine().await, "123456789012");
    let gets = [json!({ "Get": {
        "TableName": "ab", "Key": { "pk": { "S": "a" } }, "ProjectionExpression": "a..",
    } })];
    let result = crate::handle_transact_get_items(body(&gets), &ctx).await;
    assert!(
        matches!(&result, Err(DynamoDbError::ValidationException(m)) if *m == short_at(1)),
        "{:?}",
        result.err()
    );
}
