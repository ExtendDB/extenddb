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
}

#[test]
fn a_value_of_another_json_type_is_refused_first_before_authorization() {
    let limits = LimitsConfig::default();
    let check = |b: &Value| check_request_item_counts("TransactGetItems", b, &limits);
    let projection = json!({ "Get": {
        "TableName": "ab", "Key": { "pk": { "S": "a" } }, "ProjectionExpression": 5,
    } });
    let number = json!({ "Get": { "TableName": 5, "Key": {} } });
    let mut over = vec![get("abc"); 100];
    over.push(number.clone());
    let null = json!({ "Get": { "TableName": "abc", "Key": { "pk": { "S": null } } } });
    for b in [
        body(&[projection]),
        body(&[get("ab"), get(OTHER), number.clone()]),
        body(&[get("bad name"), json!({ "Get": { "Key": {} } }), number]),
        body(&over),
    ] {
        assert!(
            matches!(&check(&b), Err(DynamoDbError::SerializationException(m))
                if m == "NUMBER_VALUE cannot be converted to String"),
            "{b}"
        );
    }
    assert!(check(&body(&[get("bad name"), null])).is_ok());
    let flag =
        |text: &str| json!({ "Get": { "TableName": "abc", "Key": { "pk": { "BOOL": text } } } });
    for text in ["yes", "No", "t", "1"] {
        assert!(
            check(&body(&[get("bad name"), flag(text)])).is_ok(),
            "{text}"
        );
    }
    assert!(matches!(&check(&body(&[get("bad name"), flag("on")])),
        Err(DynamoDbError::SerializationException(m)) if m == "Unexpected token received from parser"));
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

/// A dev-mode server reaches the type walk only in the handler.
#[tokio::test]
async fn the_handler_answers_the_type_fault_with_the_service_text() {
    let ctx = context_on(memory_engine().await, "123456789012");
    let set = json!({ "Get": { "TableName": "abc", "Key": { "pk": { "SS": [5] } } } });
    for (gets, text) in [
        (
            vec![
                get("bad name"),
                json!({ "Get": { "TableName": 5, "Key": {} } }),
            ],
            "NUMBER_VALUE cannot be converted to String",
        ),
        (
            vec![get("bad name"), set],
            "NUMBER_VALUE cannot be converted to String",
        ),
    ] {
        let result = crate::handle_transact_get_items(body(&gets), &ctx).await;
        assert!(
            matches!(&result, Err(DynamoDbError::SerializationException(m)) if m == text),
            "{:?}",
            result.err()
        );
    }
}
