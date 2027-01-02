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
/// Part of the duplicates text; ExtendDB leaves out the quotes (#1360).
const DUPLICATES: &str = "contains duplicates";
const EMPTY_SET: &str =
    "One or more parameter values were invalid: An string set  may not be empty";
const VALUES_SIZE: &str = "ExpressionAttributeValues exceeds max size";
/// The `Select` clause, as the service writes it beside another clause.
const SELECT_CLAUSE: &str = "Value 'BOGUS' at 'select' failed to satisfy constraint: ";
const UNUSED_NAMES: &str = "ExpressionAttributeNames can only be specified when using expressions";

/// The prefix ExtendDB puts in front of the value set clause, which the
/// service leaves out (#1049).
const PREFIX: &str = "1 validation error detected: ";

/// The value set clause of `value`.
fn value_set(value: &str) -> String {
    format!(
        "Value '{value}' at 'conditionalOperator' failed to satisfy constraint: Member must \
         satisfy enum value set: [AND, OR]"
    )
}

/// The start of the value set clause of `value`, as the service writes it
/// beside another clause, where it lists the set as `[OR, AND]`.
fn value_clause(value: &str) -> String {
    format!("Value '{value}' at 'conditionalOperator' failed to satisfy constraint: ")
}

/// Two filter entries, `entry` and an `EQ`.
fn two_with(entry: Value) -> Value {
    json!({"a": entry, "b": eq("y")})
}

fn eq_two() -> Value {
    json!({"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}, {"S": "y"}]})
}

fn op(name: &str) -> Value {
    json!({"ComparisonOperator": name, "AttributeValueList": [{"S": "x"}]})
}

/// An `EQ` whose value is an AttributeValue with no type.
fn eq_empty() -> Value {
    json!({"ComparisonOperator": "EQ", "AttributeValueList": [{}]})
}

/// A `CONTAINS` of `value`.
fn contains(value: Value) -> Value {
    json!({"ComparisonOperator": "CONTAINS", "AttributeValueList": [value]})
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
        // `Filter` stands for the operation's QueryFilter or ScanFilter.
        let name = match name.as_str() {
            "Filter" if operation == "Query" => "QueryFilter",
            "Filter" => "ScanFilter",
            other => other,
        };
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
    /// The value set clause, with or without [`PREFIX`].
    ValueSet(String),
    /// A `ValidationException` that holds this clause. The service lists
    /// another clause beside it, which ExtendDB does not (#1248).
    Lists(String),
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

    use Answer::{Lists, Serialization, Text, ValueSet};
    let xor = || ValueSet(value_set("XOR"));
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
            ValueSet(value_set("and")),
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
        // The value comes ahead of the legacy filter and key condition checks.
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Filter": two_with(eq_two())}),
            xor(),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Filter": two_with(op("NOPE"))}),
            xor(),
        ),
        (
            &["Query"],
            Some(2),
            json!({"ConditionalOperator": "XOR", "KeyConditions": {"pk": eq_two()}}),
            xor(),
        ),
        // A number is of the wrong JSON type, also where the usage check would answer.
        (both, None, json!({"ConditionalOperator": 5}), Serialization),
        (
            both,
            Some(1),
            json!({"ConditionalOperator": 5}),
            Serialization,
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": 5, "Select": "BOGUS"}),
            Serialization,
        ),
        // A value the read refuses, and a null or missing member, come after
        // the deferred faults.
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Filter": two_with(eq_empty())}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": eq_empty()}}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "ExclusiveStartKey": {"pk": {}}}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "AND", "Select": "BOGUS", "ExclusiveStartKey": {"pk": {}}}),
            Text(SELECT),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "AND", "Select": "BOGUS", "Filter": two_with(eq_empty())}),
            Text(SELECT),
        ),
        (
            &["Query"],
            Some(2),
            json!({"ConditionalOperator": "XOR", "KeyConditions": {"pk": eq_empty()}}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Filter": two_with(Value::Null)}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Filter": two_with(json!({"ComparisonOperator": "EQ", "AttributeValueList": [{"SS": ["a", "a"]}]}))}),
            xor(),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "Filter": two_with(json!({}))}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "XOR", "TableName": null}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "TableName": null}),
            Lists(value_clause("XOR")),
        ),
        // Measured 2026-12-31: a member of the wrong JSON type after a null
        // entry or an empty value, with the operator written last.
        (
            both,
            None,
            json!({"Filter": {"a": null}, "Limit": "x", "ConditionalOperator": "XOR"}),
            Serialization,
        ),
        (
            both,
            None,
            json!({"Filter": two_with(Value::Null), "ConsistentRead": "x", "ConditionalOperator": "XOR"}),
            Serialization,
        ),
        (
            both,
            None,
            json!({"Filter": two_with(eq_empty()), "ConsistentRead": "x", "ConditionalOperator": "XOR"}),
            Serialization,
        ),
        // An empty or duplicate set comes after the operator's checks.
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": contains(json!({"SS": ["a", "a"]}))}}),
            Text(ONE_ENTRY),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": contains(json!({"SS": []}))}}),
            Text(ONE_ENTRY),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": contains(json!({"SS": ["a", "a"]}))}, "ExpressionAttributeValues": {":v": {"S": "x"}}}),
            Text(UNUSED_VALUES),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": contains(json!({"SS": ["a", "a"]}))}, "Select": "BOGUS"}),
            Text(ONE_ENTRY),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": two_with(contains(json!({"SS": ["a", "a"]}))), "Select": "BOGUS"}),
            xor(),
        ),
        // A set in `ExpressionAttributeValues` comes before the operator's
        // checks (measured 2026-12-31).
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": eq("x")}, "ExpressionAttributeValues": {":v": {"SS": ["a", "a"]}}}),
            Lists(DUPLICATES.to_owned()),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": eq("x")}, "ExpressionAttributeValues": {":v": {"SS": []}}}),
            Text(EMPTY_SET),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": two_with(eq("x")), "Select": "BOGUS", "ExpressionAttributeValues": {":v": {"SS": ["a", "a"]}}}),
            Lists(DUPLICATES.to_owned()),
        ),
        // A set in a filter comes after a later null or empty value, wherever
        // it sits (measured 2026-12-31), and after a later wrong JSON type
        // inside a filter or a start key.
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": contains(json!({"SS": ["a", "a"]}))}, "ExclusiveStartKey": {"pk": {}}}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": eq_empty()}, "ExclusiveStartKey": {"pk": {"SS": ["a", "a"]}, "sk": {"S": "x"}}}),
            Lists(value_clause("XOR")),
        ),
        // The members the operator was removed from keep their order.
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": eq_empty()}, "ExclusiveStartKey": {"pk": {"SS": ["a", "a"]}}, "ConsistentRead": true}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": null, "b": {"ComparisonOperator": "EQ", "AttributeValueList": "x"}}}),
            Serialization,
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": null, "b": "x"}}),
            Serialization,
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": null}, "ExclusiveStartKey": {"pk": "x"}}),
            Serialization,
        ),
        // A null entry or an empty value comes after the operator's value,
        // which the service lists beside the `Select` clause.
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": null}}),
            Lists(value_clause("XOR")),
        ),
        (
            both,
            None,
            json!({"ConditionalOperator": "XOR", "Filter": {"a": eq_empty()}, "Select": "BOGUS"}),
            Lists(SELECT_CLAUSE.to_owned()),
        ),
        // The size of the values comes first.
        (
            both,
            Some(2),
            json!({"ConditionalOperator": "AND", "Select": "BOGUS", "ExpressionAttributeValues": {":v": {"S": "z".repeat(2 * 1024 * 1024 + 16)}}}),
            Text(VALUES_SIZE),
        ),
    ];
    for (operations, filter, members, answer) in &rows {
        for table in ["cotable", "cotable-missing"] {
            for operation in *operations {
                let body = request(operation, table, *filter, members);
                let got = dispatch(operation, body.clone(), &ctx, "").await.err();
                let ok = match (answer, &got) {
                    (Text(text), Some(DynamoDbError::ValidationException(m))) => m == text,
                    (ValueSet(clause), Some(DynamoDbError::ValidationException(m))) => {
                        m.strip_prefix(PREFIX).unwrap_or(m) == clause
                    }
                    (Lists(clause), Some(DynamoDbError::ValidationException(m))) => {
                        m.contains(clause.as_str())
                    }
                    (Serialization, Some(DynamoDbError::SerializationException(_))) => true,
                    _ => false,
                };
                assert!(ok, "{operation} {body}: got {got:?}");
            }
        }
    }
}

/// The server runs `validate_scan_request_body` ahead of the IAM decision.
/// Beside an invalid `Select`, it answers the operator's faults in the order
/// of the handler, so a caller that may not Scan gets the same
/// `ValidationException` as one that may.
#[test]
fn scan_answers_the_operator_ahead_of_authorization_beside_an_invalid_select() {
    use crate::scan_request::validate_scan_request_body;
    let rows = [
        (
            Some(2),
            json!({"ConditionalOperator": "AND"}),
            SELECT.to_owned(),
        ),
        (
            Some(2),
            json!({"ConditionalOperator": "XOR"}),
            format!("{PREFIX}{}", value_set("XOR")),
        ),
        (
            None,
            json!({"ConditionalOperator": "AND"}),
            NO_FILTER.to_owned(),
        ),
        (
            Some(1),
            json!({"ConditionalOperator": "XOR"}),
            ONE_ENTRY.to_owned(),
        ),
        (
            None,
            json!({"ConditionalOperator": "XOR", "ExpressionAttributeValues": {":v": {"S": "x"}}}),
            UNUSED_VALUES.to_owned(),
        ),
        (
            None,
            json!({"ConditionalOperator": "AND", "ExclusiveStartKey": {"pk": {}}}),
            SELECT.to_owned(),
        ),
        (
            Some(2),
            json!({"ConditionalOperator": "AND", "ExpressionAttributeValues": {":v": {"S": "z".repeat(2 * 1024 * 1024 + 16)}}}),
            VALUES_SIZE.to_owned(),
        ),
        (
            None,
            json!({"ConditionalOperator": "XOR", "ScanFilter": {"a": contains(json!({"SS": ["a", "a"]}))}}),
            ONE_ENTRY.to_owned(),
        ),
        (
            None,
            json!({"ConditionalOperator": "XOR", "ScanFilter": {"a": eq_empty()}}),
            SELECT.to_owned(),
        ),
    ];
    for (filter, members, text) in rows {
        let mut body = request("Scan", "cotable", filter, &members);
        body["Select"] = json!("BOGUS");
        match validate_scan_request_body(&body, &extenddb_core::limits::LimitsConfig::default()) {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, text, "{body}"),
            other => panic!("{body}: got {other:?}"),
        }
    }
    let valid = request(
        "Scan",
        "cotable",
        None,
        &json!({"ConditionalOperator": "XOR"}),
    );
    assert!(
        validate_scan_request_body(&valid, &extenddb_core::limits::LimitsConfig::default()).is_ok()
    );
}
