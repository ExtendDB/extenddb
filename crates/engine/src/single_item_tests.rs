// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `GetItem`, `PutItem`, `UpdateItem` and `DeleteItem` answer a value of the
//! wrong JSON type ahead of their own table name checks, and those checks
//! ahead of the rest of the body. The WebAssembly build reaches them without
//! the server's (measured 2026-12-24, us-east-1, each request twice).

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use crate::OperationContext;
use crate::test_context::{context_on, memory_engine};

#[test]
fn a_single_item_body_reads_its_type_faults_as_the_service_does() {
    // Each body with a name the service refuses. `true` is a type fault
    // the service answers ahead of that name, `false` a fault it answers
    // after it.
    let key = json!({"pk": {"S": "a"}});
    let rows = [
        ("PutItem", json!({"Item": "x"}), true),
        ("PutItem", json!({"Item": {"pk": "a"}}), true),
        ("PutItem", json!({"Item": {"pk": {"B": "!!"}}}), true),
        (
            "PutItem",
            json!({"Item": "x", "ReturnValues": "BOGUS"}),
            true,
        ),
        ("PutItem", json!({"Item": key, "Expected": "x"}), true),
        ("PutItem", json!({"Item": {"pk": {"BOOL": "x"}}}), true),
        ("PutItem", json!({"Item": {"pk": {"BOOL": "on"}}}), true),
        ("PutItem", json!({"Item": {"pk": {"NULL": 1}}}), true),
        ("GetItem", json!({"Key": key, "ConsistentRead": "x"}), true),
        (
            "GetItem",
            json!({"Key": key, "ProjectionExpression": 5}),
            true,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "UpdateExpression": 5}),
            true,
        ),
        ("DeleteItem", json!({"Key": {"pk": "a"}}), true),
        ("DeleteItem", json!({"Key": {"pk": {"SS": [5]}}}), true),
        (
            "DeleteItem",
            json!({"Key": key, "Expected": {"a": {"Exists": "x"}}}),
            true,
        ),
        ("PutItem", json!({"Item": {"pk": {"B": "YQ"}}}), false),
        ("PutItem", json!({"Item": {"pk": {"X": "1"}}}), false),
        ("PutItem", json!({"Item": {"pk": null}}), false),
        ("PutItem", json!({"Item": {"pk": {"BOOL": "true"}}}), false),
        ("PutItem", json!({"Item": {"pk": {"NULL": "TRUE"}}}), false),
        (
            "PutItem",
            json!({"Item": {"pk": {"M": {"a": {"NULL": "false"}}}}}),
            false,
        ),
        (
            "PutItem",
            json!({"Item": {"pk": {"L": [{"BOOL": "0"}]}}}),
            false,
        ),
        (
            "PutItem",
            json!({"Item": key, "Expected": {"a": {"Exists": "true"}}}),
            false,
        ),
        (
            "PutItem",
            json!({"Item": key, "Expected": {"a": {"Value": {"BOOL": "TRUE"}}}}),
            false,
        ),
        (
            "PutItem",
            json!({"Item": key, "ReturnValues": "BOGUS"}),
            false,
        ),
        ("PutItem", json!({"Item": key, "Bogus": 5}), false),
        (
            "PutItem",
            json!({"Item": key, "Expected": {"a": null}}),
            false,
        ),
        (
            "PutItem",
            json!({"Item": key, "Expected": {"a": {"Value": {"X": "1"}}}}),
            false,
        ),
        (
            "GetItem",
            json!({"Key": key, "ConsistentRead": "true"}),
            false,
        ),
        ("GetItem", json!({"Key": {"pk": {"BOOL": "yes"}}}), false),
        (
            "GetItem",
            json!({"Key": key, "ExpressionAttributeValues": {":a": "x"}}),
            false,
        ),
        (
            "GetItem",
            json!({"Key": key, "Expected": {"a": "x"}}),
            false,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "AttributeUpdates": {"a": {"Value": {"BOOL": "true"}}}}),
            false,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "AttributeUpdates": {"a": null}}),
            false,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "AttributeUpdates": {"a": {"Value": {"X": "1"}}}}),
            false,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "ExpressionAttributeValues": {":v": null}}),
            false,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "ExpressionAttributeValues": {":v": {"BOOL": "n"}}}),
            false,
        ),
        (
            "DeleteItem",
            json!({"Key": key, "ExpressionAttributeValues": {":v": {"X": "1"}}}),
            false,
        ),
        (
            "DeleteItem",
            json!({"Key": key, "Expected": {"a": {"Exists": "TRUE"}}}),
            false,
        ),
        ("Query", json!({"Limit": "x"}), false),
    ];
    for (operation, mut body, fault) in rows {
        body["TableName"] = json!("ab");
        let answer = crate::single_item_type_fault(operation, &body);
        assert_eq!(
            matches!(answer, Some(DynamoDbError::SerializationException(_))),
            fault,
            "{operation} {body}: {answer:?}"
        );
        assert!(fault || answer.is_none(), "{operation} {body}: {answer:?}");
    }
}

#[test]
fn a_b_text_is_read_with_its_padding_beside_a_missing_name() {
    let item = json!({"pk": {"B": "YQ"}});
    for operation in ["GetItem", "PutItem", "UpdateItem", "DeleteItem"] {
        let values = if operation == "PutItem" {
            "Item"
        } else {
            "Key"
        };
        for name in [None, Some(Value::Null)] {
            let mut body = json!({values: item});
            if let Some(name) = name {
                body["TableName"] = name;
            }
            assert!(
                crate::single_item_type_fault(operation, &body).is_some(),
                "{operation} {body}"
            );
        }
        let body = json!({"TableName": "ab", values: item});
        assert!(
            crate::single_item_type_fault(operation, &body).is_none(),
            "{operation} {body}"
        );
    }
}

/// The answer of `operation` with `body` and the `TableName` `name`, or
/// none when `name` is `None`.
async fn answer(
    ctx: &OperationContext,
    operation: &str,
    mut body: Value,
    name: Option<Value>,
) -> DynamoDbError {
    if let Some(name) = name {
        body["TableName"] = name;
    }
    let shown = body.to_string();
    match crate::dispatch(operation, body, ctx, "").await {
        Err(e) => e,
        Ok(_) => panic!("{operation} {shown}: accepted"),
    }
}

#[tokio::test]
async fn a_type_fault_comes_before_the_table_name_checks() {
    let ctx = context_on(memory_engine().await, "123456789012");
    let key = json!({"pk": {"S": "a"}});
    let rows = [
        ("PutItem", json!({"Item": "x"})),
        ("PutItem", json!({"Item": {"pk": "a"}})),
        ("PutItem", json!({"Item": key, "ConditionExpression": 5})),
        ("PutItem", json!({"Item": {"pk": {"B": "!!"}}})),
        ("GetItem", json!({"Key": {"pk": {"NS": [5]}}})),
        ("UpdateItem", json!({"Key": {"pk": {"NS": [5]}}})),
        (
            "UpdateItem",
            json!({"Key": key, "ReturnValues": "BOGUS", "UpdateExpression": 5}),
        ),
        ("DeleteItem", json!({"Key": {"pk": {"SS": ["a", 5]}}})),
        (
            "DeleteItem",
            json!({"Key": {"a": {"S": "x", "N": "1"}, "pk": {"S": 5}}}),
        ),
    ];
    let names = [
        Some(json!("ab")),
        Some(json!("a".repeat(256))),
        Some(json!("")),
        Some(Value::Null),
        None,
    ];
    for (operation, body) in rows {
        for name in &names {
            let e = answer(&ctx, operation, body.clone(), name.clone()).await;
            assert!(
                matches!(e, DynamoDbError::SerializationException(_)),
                "{operation} {body} {name:?}: {e:?}"
            );
        }
    }
}

#[tokio::test]
async fn the_table_name_comes_before_the_rest_of_the_body() {
    let ctx = context_on(memory_engine().await, "123456789012");
    const SHORT: &str = "1 validation error detected: Value 'ab' at 'tableName' failed to \
                         satisfy constraint: Member must have length greater than or equal to 3";
    const NULL: &str = "1 validation error detected: Value null at 'tableName' failed to \
                        satisfy constraint: Member must not be null";
    const EMPTY: &str = "1 validation error detected: Value at 'TableName' failed to satisfy \
                         constraint: Member must have length greater than or equal to 1";
    let key = json!({"pk": {"S": "a"}});
    let rows = [
        (
            "GetItem",
            json!({"Key": {"pk": null}}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "GetItem",
            json!({"Key": key, "ConsistentRead": "true"}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "GetItem",
            json!({"Key": key, "ProjectionExpression": "a,,b"}),
            Some(json!("ab")),
            SHORT,
        ),
        ("GetItem", json!({"Key": key}), None, NULL),
        (
            "GetItem",
            json!({"Key": key, "ConsistentRead": "true"}),
            None,
            NULL,
        ),
        (
            "UpdateItem",
            json!({"Key": {"pk": {"X": "1"}}}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "UpdateItem",
            json!({"Key": {"pk": null}}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "ReturnValues": "BOGUS"}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "UpdateItem",
            json!({"Key": key, "UpdateExpression": "SET"}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "UpdateItem",
            json!({"Key": {"pk": {"N": "abc"}}}),
            Some(json!("ab")),
            SHORT,
        ),
        ("UpdateItem", json!({"Key": key}), None, NULL),
        ("UpdateItem", json!({"Key": key}), Some(json!("")), EMPTY),
        (
            "DeleteItem",
            json!({"Key": {"pk": {}}}),
            Some(json!("ab")),
            SHORT,
        ),
        ("DeleteItem", json!({"Key": key}), Some(Value::Null), NULL),
        ("DeleteItem", json!({"Key": key}), Some(json!("")), EMPTY),
        (
            "PutItem",
            json!({"Item": {"pk": {"BOOL": "true"}}}),
            Some(json!("ab")),
            SHORT,
        ),
        (
            "PutItem",
            json!({"Item": {"pk": {"B": "YQ"}}}),
            Some(json!("ab")),
            SHORT,
        ),
    ];
    for (operation, body, name, message) in rows {
        let e = answer(&ctx, operation, body.clone(), name.clone()).await;
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if m == message),
            "{operation} {body} {name:?}: {e:?}"
        );
    }
}
