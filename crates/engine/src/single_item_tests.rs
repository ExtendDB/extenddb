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

/// A body the service reads in its older form gets the name quoted at
/// `tableName`, with the enum faults of that form (measured 2026-12-31,
/// us-east-1, each request twice). A body in the newer form keeps the
/// member bound at `TableName`.
#[tokio::test]
async fn a_body_of_the_older_form_quotes_a_refused_name() {
    let ctx = context_on(memory_engine().await, "123456789012");
    let long = "a".repeat(1025);
    let clause = |value: &str, constraint: &str| {
        format!(
            "Value '{value}' at 'tableName' failed to satisfy constraint: Member must {constraint}"
        )
    };
    let empty = format!(
        "1 validation error detected: {}",
        clause("", "have length greater than or equal to 1")
    );
    let over = format!(
        "1 validation error detected: {}",
        clause(&long, "have length less than or equal to 1024")
    );
    let get_empty = format!(
        "2 validation errors detected: {}; {}",
        clause("", "have length greater than or equal to 3"),
        clause("", "satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
    );
    let bound = |constraint: &str| {
        format!(
            "1 validation error detected: Value at 'TableName' failed to satisfy constraint: Member must {constraint}"
        )
    };
    let values = [
        json!({"BOOL": "true"}),
        Value::Null,
        json!({"B": "Y=Q="}),
        json!({"BS": ["Y=Q="]}),
        json!({}),
        json!({"S": "a", "X": "1"}),
        json!({"M": {"x": {"NULL": "yes"}}}),
        json!({"L": [null]}),
    ];
    for operation in ["PutItem", "UpdateItem", "DeleteItem", "GetItem"] {
        let member = if operation == "PutItem" {
            "Item"
        } else {
            "Key"
        };
        let short = if operation == "GetItem" {
            get_empty.clone()
        } else {
            empty.clone()
        };
        for value in &values {
            let body = json!({member: {"pk": {"S": "a"}, "b": value}});
            for (name, message) in [("", &short), (long.as_str(), &over)] {
                let e = answer(&ctx, operation, body.clone(), Some(json!(name))).await;
                assert!(
                    matches!(&e, DynamoDbError::ValidationException(m) if m == message),
                    "{operation} {body} {}: {e:?}",
                    name.len()
                );
            }
        }
        for value in [json!({"B": "YQ"}), json!({"BOOL": false})] {
            let body = json!({member: {"pk": {"S": "a"}, "b": value}});
            for (name, message) in [
                ("", bound("have length greater than or equal to 1")),
                (
                    long.as_str(),
                    bound("have length less than or equal to 1024"),
                ),
            ] {
                let e = answer(&ctx, operation, body.clone(), Some(json!(name))).await;
                assert!(
                    matches!(&e, DynamoDbError::ValidationException(m) if *m == message),
                    "{operation} {body} {}: {e:?}",
                    name.len()
                );
            }
        }
        let body = json!({member: {"pk": {"S": "a"}, "b": {"B": "YQ"}, "c": {"BOOL": "true"}}});
        let e = answer(&ctx, operation, body.clone(), Some(json!(""))).await;
        assert!(
            matches!(e, DynamoDbError::SerializationException(_)),
            "{operation} {body}: {e:?}"
        );
    }
    let extra = [
        (
            "PutItem",
            json!({"Item": {"pk": {"S": "a"}}, "Expected": {"a": {"Exists": "true"}}}),
        ),
        (
            "UpdateItem",
            json!({"Key": {"pk": {"S": "a"}}, "AttributeUpdates": {"a": {"Value": {"BOOL": "true"}}}}),
        ),
        (
            "DeleteItem",
            json!({"Key": {"pk": {"S": "a"}}, "Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"BOOL": "true"}]}}}),
        ),
        (
            "UpdateItem",
            json!({"Key": {"pk": {"S": "a"}}, "ExpressionAttributeValues": {":v": {"BOOL": "true"}}}),
        ),
    ];
    for (operation, body) in extra {
        let e = answer(&ctx, operation, body.clone(), Some(json!(""))).await;
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if *m == empty),
            "{operation} {body}: {e:?}"
        );
    }
    for (body, message) in [
        (
            json!({"Key": {"pk": {"S": "a"}}, "ConsistentRead": "true"}),
            &get_empty,
        ),
        (
            json!({"Key": {"pk": {"S": "a"}}, "ExpressionAttributeValues": {":v": {"BOOL": "true"}}}),
            &bound("have length greater than or equal to 1"),
        ),
    ] {
        let e = answer(&ctx, "GetItem", body.clone(), Some(json!(""))).await;
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if m == message),
            "GetItem {body}: {e:?}"
        );
    }
}

/// Beside a value of the older form, an enum fault comes ahead of a name
/// that passes the member bound and is listed with an absent one (measured
/// 2026-12-31, us-east-1, each request twice).
#[tokio::test]
async fn a_body_of_the_older_form_lists_its_enum_faults_with_the_name() {
    let ctx = context_on(memory_engine().await, "123456789012");
    let bogus = "Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must \
                 satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]";
    let null = "Value null at 'tableName' failed to satisfy constraint: Member must not be null";
    for operation in ["PutItem", "UpdateItem", "DeleteItem"] {
        let member = if operation == "PutItem" {
            "Item"
        } else {
            "Key"
        };
        let body =
            json!({member: {"pk": {"S": "a"}, "b": {"BOOL": "true"}}, "ReturnValues": "BOGUS"});
        for name in [json!("ab"), json!("a*b"), json!("a".repeat(1024))] {
            let e = answer(&ctx, operation, body.clone(), Some(name)).await;
            let one = format!("1 validation error detected: {bogus}");
            assert!(
                matches!(&e, DynamoDbError::ValidationException(m) if *m == one),
                "{operation}: {e:?}"
            );
        }
        let both = if operation == "UpdateItem" {
            format!("2 validation errors detected: {null}; {bogus}")
        } else {
            format!("2 validation errors detected: {bogus}; {null}")
        };
        let e = answer(&ctx, operation, body.clone(), None).await;
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if *m == both),
            "{operation}: {e:?}"
        );
    }
    let body = json!({"Key": {"pk": {"S": "a"}, "b": {"BOOL": "true"}}, "ReturnConsumedCapacity": "BOGUS"});
    let e = answer(&ctx, "GetItem", body, Some(json!(""))).await;
    assert!(
        matches!(&e, DynamoDbError::ValidationException(m) if m.starts_with("3 validation errors detected: Value '' at 'tableName'") && m.contains("at 'returnConsumedCapacity'")),
        "GetItem: {e:?}"
    );
}

#[tokio::test]
async fn an_empty_attributes_to_get_comes_before_a_refused_get_item_name() {
    let ctx = context_on(memory_engine().await, "123456789012");
    const ATG: &str = "1 validation error detected: Value at 'AttributesToGet' failed to \
                       satisfy constraint: Member must have length greater than or equal to 1";
    let body = json!({"Key": {"pk": {"S": "a"}}, "AttributesToGet": []});
    for name in ["a", "ab", "a b c", &"a".repeat(256)] {
        let e = answer(&ctx, "GetItem", body.clone(), Some(json!(name))).await;
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if m == ATG),
            "{name}: {e:?}"
        );
    }
}
