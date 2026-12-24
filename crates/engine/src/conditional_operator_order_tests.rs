// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Where `Query` and `Scan` answer a legacy `ConditionalOperator` among their
//! other request checks. Every row was measured in us-east-1 on 2026-12-24,
//! each request twice, on a table keyed on `pk` and `sk` (S) and on a table
//! name that no table carries.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use crate::dispatch;
use crate::test_context::catalog_context;

const NO_FILTER: &str = "ConditionalOperator cannot be used without Filter or Expected";
const ONE_ENTRY: &str =
    "ConditionalOperator can only be used when Filter or Expected has two or more elements";
const SELECT: &str = "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy \
                      constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, \
                      COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]";
const LIMIT: &str = "1 validation error detected: Value at 'Limit' failed to satisfy \
                     constraint: Member must have value greater than or equal to 1";
const UNUSED_VALUES: &str =
    "ExpressionAttributeValues can only be specified when using expressions";
const UNUSED_NAMES: &str = "ExpressionAttributeNames can only be specified when using expressions";

/// The value set clause of `value`. The service sends it without the
/// `1 validation error detected: ` prefix ExtendDB puts in front (#1049), so
/// the answer is matched on its end.
fn value_set(value: &str) -> String {
    format!(
        "Value '{value}' at 'conditionalOperator' failed to satisfy constraint: Member must \
         satisfy enum value set: [AND, OR]"
    )
}

fn eq(value: &str) -> Value {
    json!({"ComparisonOperator": "EQ", "AttributeValueList": [{"S": value}]})
}

/// `operation`'s request on `table`, with `members` added. `filter` is the
/// number of `QueryFilter` or `ScanFilter` entries, `None` for no filter.
fn request(operation: &str, table: &str, filter: Option<usize>, members: &Value) -> Value {
    let mut body = json!({"TableName": table});
    if operation == "Query" {
        body["KeyConditions"] = json!({"pk": eq("p")});
    }
    if let Some(count) = filter {
        let entries: serde_json::Map<String, Value> =
            (0..count).map(|i| (format!("a{i}"), eq("x"))).collect();
        let key = if operation == "Query" {
            "QueryFilter"
        } else {
            "ScanFilter"
        };
        body[key] = Value::Object(entries);
    }
    for (name, value) in members.as_object().expect("members") {
        if value.is_null() {
            body.as_object_mut().expect("body").remove(name);
        } else {
            body[name] = value.clone();
        }
    }
    body
}

enum Answer {
    Text(&'static str),
    /// A `ValidationException` that ends with this text.
    Ending(String),
    Serialization,
}

#[tokio::test]
async fn usage_then_value_then_select() {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let ctx = catalog_context(&dir).await;
    let table = json!({
        "TableName": "cotable",
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    });
    let _ = dispatch("CreateTable", table, &ctx, "")
        .await
        .expect("table");

    use Answer::{Ending, Serialization, Text};
    let xor = || Ending(value_set("XOR"));
    // (operations, filter entries, members, answer)
    let both: &[&str] = &["Query", "Scan"];
    let rows: Vec<(&[&str], Option<usize>, Value, Answer)> = vec![
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR"}),
            Text(NO_FILTER),
        ),
        (
            both,
            Some(0),
            json!({"ConditionalOperator": "XOR"}),
            Text(NO_FILTER),
        ),
        (
            both,
            Some(1),
            json!({"ConditionalOperator": "XOR"}),
            Text(ONE_ENTRY),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": ""}),
            Text(NO_FILTER),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Select": "BOGUS"}),
            Text(NO_FILTER),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "AND", "Select": "BOGUS"}),
            Text(NO_FILTER),
        ),
        (
            both,
            Some(1),
            json!({"ConditionalOperator": "XOR", "Select": "BOGUS"}),
            Text(ONE_ENTRY),
        ),
        (
            both,
            Some(1),
            json!({"ConditionalOperator": "AND", "Select": "BOGUS"}),
            Text(ONE_ENTRY),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "IndexName": "nope"}),
            Text(NO_FILTER),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "ExclusiveStartKey": {"zz": {"S": "q"}}}),
            Text(NO_FILTER),
        ),
        (both, Some(2), json!({"ConditionalOperator": "XOR"}), xor()),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "and"}),
            Ending(value_set("and")),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Select": "BOGUS"}),
            xor(),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "IndexName": "nope"}),
            xor(),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "ExclusiveStartKey": {"zz": {"S": "q"}}}),
            xor(),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Select": "ALL_PROJECTED_ATTRIBUTES"}),
            xor(),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "AND", "Select": "BOGUS"}),
            Text(SELECT),
        ),
        // Ahead of the usage check: Limit, an unused map, and a member of the
        // wrong JSON type.
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Limit": 0}),
            Text(LIMIT),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "ExpressionAttributeValues": {":v": {"S": "x"}}}),
            Text(UNUSED_VALUES),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "ExpressionAttributeNames": {"#n": "a"}}),
            Text(UNUSED_NAMES),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Limit": "x"}),
            Serialization,
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "ConsistentRead": "x"}),
            Serialization,
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": 5}),
            Serialization,
        ),
        (
            &["Query"],
            None,
            json!({"ConditionalOperator": "XOR", "KeyConditions": null}),
            Text(NO_FILTER),
        ),
        (
            &["Query"],
            Some(2),
            json!({"ConditionalOperator": "XOR", "KeyConditions": null}),
            xor(),
        ),
        (
            &["Scan"],
            None,
            json!({"ConditionalOperator": "XOR", "Segment": 0}),
            Text(NO_FILTER),
        ),
        (
            &["Scan"],
            Some(2),
            json!({"ConditionalOperator": "XOR", "Segment": 0}),
            xor(),
        ),
        (
            &["Scan"],
            None,
            json!({"ConditionalOperator": "AND", "Segment": 5, "TotalSegments": 2}),
            Text(NO_FILTER),
        ),
        (
            &["Scan"],
            Some(2),
            json!({"ConditionalOperator": "XOR", "Segment": 5, "TotalSegments": 2}),
            xor(),
        ),
    ];
    for (operations, filter, members, answer) in &rows {
        for table in ["cotable", "cotable-missing"] {
            for operation in *operations {
                let body = request(operation, table, *filter, members);
                let got = dispatch(operation, body.clone(), &ctx, "").await.err();
                let ok = match (answer, &got) {
                    (Text(text), Some(DynamoDbError::ValidationException(m))) => m == text,
                    (Ending(end), Some(DynamoDbError::ValidationException(m))) => m.ends_with(end),
                    (Serialization, Some(DynamoDbError::SerializationException(_))) => true,
                    _ => false,
                };
                assert!(ok, "{operation} {body}: got {got:?}");
            }
        }
    }
}
