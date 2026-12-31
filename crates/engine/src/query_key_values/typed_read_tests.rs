// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests for [`super::read_input`]: a shape fault anywhere in a `Query` or
//! `Scan` body ahead of a fault the deserializer raises in an AttributeValue.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{QueryInput, ScanInput};
use serde_json::{Map, Value, json};

use super::read_input;

const STRING_LIMIT: &str = "STRING_VALUE cannot be converted to Integer";
const EMPTY_NS: &str = "One or more parameter values were invalid: An number set  may not be empty";

fn query(body: &Value) -> DynamoDbError {
    read_input::<QueryInput>(body).expect_err("refused")
}

fn scan(body: &Value) -> DynamoDbError {
    read_input::<ScanInput>(body).expect_err("refused")
}

fn serialization(err: DynamoDbError) -> String {
    match err {
        DynamoDbError::SerializationException(msg) => msg,
        other => panic!("expected SerializationException, got {other:?}"),
    }
}

#[test]
fn a_limit_string_after_a_set_fault_answers_the_limit() {
    let body = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "x"}, ":a": {"NS": []}},
        "Limit": "0",
    });
    assert_eq!(serialization(query(&body)), STRING_LIMIT);
    let body = json!({
        "TableName": "t",
        "ExpressionAttributeValues": {":a": {"SS": ["a", "a"]}},
        "Limit": true,
    });
    assert_eq!(
        serialization(scan(&body)),
        "TRUE_VALUE cannot be converted to Integer"
    );
}

#[test]
fn every_attribute_value_member_yields_to_a_later_shape_fault() {
    let empty_ns = json!([{"NS": []}]);
    for body in [
        json!({"TableName": "t", "ExclusiveStartKey": {"pk": {"NS": []}}, "Limit": "0"}),
        json!({"TableName": "t",
               "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": empty_ns}},
               "Limit": "0"}),
        json!({"TableName": "t",
               "QueryFilter": {"x": {"ComparisonOperator": "EQ", "AttributeValueList": empty_ns}},
               "Limit": "0"}),
    ] {
        assert_eq!(serialization(query(&body)), STRING_LIMIT, "{body}");
    }
    let body = json!({"TableName": "t",
        "ScanFilter": {"x": {"ComparisonOperator": "EQ", "AttributeValueList": empty_ns}},
        "Limit": "0"});
    assert_eq!(serialization(scan(&body)), STRING_LIMIT);
    // A member other than Limit keeps the deserializer's text (#1012).
    let body = json!({"TableName": "t", "ExclusiveStartKey": {"pk": {"NS": []}}, "Select": 5});
    serialization(query(&body));
    serialization(scan(&body));
}

#[test]
fn a_limit_string_alone_gets_the_service_text() {
    let body = json!({"TableName": "t", "Limit": "5"});
    assert_eq!(serialization(query(&body)), STRING_LIMIT);
    assert_eq!(serialization(scan(&body)), STRING_LIMIT);
}

#[test]
fn without_a_shape_fault_the_value_fault_stands() {
    let alone = json!({"TableName": "t", "ExclusiveStartKey": {"pk": {"NS": []}}});
    // Query has no Segment member, so a string there is no shape fault.
    let segment = json!({"TableName": "t",
        "ExpressionAttributeValues": {":a": {"NS": []}}, "Segment": "0"});
    for err in [query(&alone), scan(&alone), query(&segment)] {
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg) if msg == EMPTY_NS),
            "{err:?}"
        );
    }
}

#[test]
fn a_scan_segment_or_total_segments_of_another_type_is_a_shape_fault() {
    for (member, value, text) in [
        ("Segment", json!("0"), STRING_LIMIT),
        (
            "Segment",
            json!(true),
            "TRUE_VALUE cannot be converted to Integer",
        ),
        ("TotalSegments", json!("2"), STRING_LIMIT),
    ] {
        let mut body = json!({"TableName": "t",
            "ExpressionAttributeValues": {":a": {"NS": []}}, "Segment": 0, "TotalSegments": 2});
        body[member] = value;
        assert_eq!(serialization(scan(&body)), text, "{body}");
    }
}

#[test]
fn a_table_name_fault_is_answered_in_written_order() {
    // TableName 5 written after Limit, a null TableName, and none.
    for table_name in [Some(json!(5)), Some(Value::Null), None] {
        let mut body = json!({"KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}, ":a": {"NS": []}}, "Limit": "0"});
        if let Some(table_name) = table_name {
            body["TableName"] = table_name;
        }
        assert_eq!(serialization(query(&body)), STRING_LIMIT, "{body}");
        assert_eq!(serialization(scan(&body)), STRING_LIMIT, "{body}");
    }
    // A TableName of another JSON type written first is the answer.
    let body = json!({"TableName": 5, "Limit": "0"});
    assert_eq!(
        serialization(query(&body)),
        "Start of structure or map found where not expected: invalid type: integer `5`, expected a string"
    );
}

/// A null inside `KeyConditions`, `QueryFilter`, `ScanFilter` or
/// `ExclusiveStartKey` is no shape fault, and a value fault in a filter is the
/// answer ahead of a null in `KeyConditions` (measured 2026-12-30, each body
/// twice).
#[test]
fn a_null_in_a_condition_member_is_no_shape_fault() {
    let nulls = [
        json!(null),
        json!({"S": null}),
        json!({"M": {"a": null}}),
        json!({"L": [null]}),
    ];
    for null in nulls {
        let condition = |value: &Value| json!({"a": {"ComparisonOperator": "EQ", "AttributeValueList": [value]}});
        let body = json!({
            "TableName": "t",
            "KeyConditions": condition(&null),
            "QueryFilter": condition(&json!({"NS": []})),
        });
        assert!(
            matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == EMPTY_NS),
            "{body}"
        );
        let body = json!({"TableName": "t", "ScanFilter": condition(&null), "Limit": "0"});
        assert_eq!(serialization(scan(&body)), STRING_LIMIT, "{body}");
        let body = json!({"TableName": "t", "ExclusiveStartKey": {"pk": null}, "Limit": "0"});
        assert_eq!(serialization(scan(&body)), STRING_LIMIT, "{body}");
    }
}

#[test]
fn an_unreadable_key_or_filter_value_stays_the_answer_ahead_of_a_later_value_fault() {
    let query_alone = json!({"TableName": "t", "ExclusiveStartKey": {"pk": {"S": null}}});
    let query_both = json!({"TableName": "t", "ExclusiveStartKey": {"pk": {"S": null}},
        "ExpressionAttributeValues": {":a": {"NS": []}}});
    assert_eq!(
        format!("{:?}", query(&query_both)),
        format!("{:?}", query(&query_alone))
    );
    let scan_alone = json!({"TableName": "t",
        "ScanFilter": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}});
    let scan_both = json!({"TableName": "t",
        "ScanFilter": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]},
                       "b": {"ComparisonOperator": "EQ", "AttributeValueList": [{"SS": ["a", "a"]}]}}});
    assert_eq!(
        format!("{:?}", scan(&scan_both)),
        format!("{:?}", scan(&scan_alone))
    );
}

/// The service picks the value fault by member, whatever the written order
/// (measured 2026-12-31 on Query and Scan, each body twice in both orders).
#[test]
fn the_value_fault_is_chosen_by_member() {
    let condition =
        |value: Value| json!({"b": {"ComparisonOperator": "EQ", "AttributeValueList": [value]}});
    let start_key_empty = "The provided starting key is invalid: Supplied AttributeValue is empty, \
                           must contain exactly one of the supported datatypes";
    for (body, text) in [
        (
            json!({"TableName": "t", "ExclusiveStartKey": {"a": null},
                   "QueryFilter": condition(json!({"NS": []}))}),
            EMPTY_NS,
        ),
        (
            json!({"TableName": "t", "QueryFilter": condition(Value::Null),
                   "KeyConditions": condition(json!({"NS": []}))}),
            "The supplied Item contains a null AttributeValue",
        ),
        (
            json!({"TableName": "t", "KeyConditions": condition(json!({"NS": []})),
                   "ExclusiveStartKey": {"a": {"X": "1"}}}),
            start_key_empty,
        ),
        (
            json!({"TableName": "t", "KeyConditions": condition(Value::Null),
                   "ExclusiveStartKey": {"a": {"NS": []}}}),
            EMPTY_NS,
        ),
        (
            json!({"TableName": "t", "ExclusiveStartKey": {"a": null},
                   "KeyConditions": condition(json!({"NS": []}))}),
            "The provided starting key is invalid: The supplied Item contains a null \
             AttributeValue: a is null",
        ),
    ] {
        assert!(
            matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == text),
            "{body}"
        );
    }
    let body = json!({"TableName": "t", "ExclusiveStartKey": {"a": {"NS": []}},
        "KeyConditions": condition(json!({"SS": ["a", "a"]}))});
    assert!(
        matches!(query(&body), DynamoDbError::ValidationException(msg) if msg.contains("contains duplicates")),
        "{body}"
    );
    let body = json!({"TableName": "t", "ExclusiveStartKey": {"a": {"X": "1"}},
        "ScanFilter": condition(json!({"SS": ["a", "a"]}))});
    assert!(
        matches!(scan(&body), DynamoDbError::ValidationException(msg) if msg.contains("contains duplicates")),
        "{body}"
    );
}

#[test]
fn a_value_fault_in_expression_attribute_values_beats_one_in_a_filter() {
    let filter =
        json!({"b": {"ComparisonOperator": "EQ", "AttributeValueList": [{"SS": ["a", "a"]}]}});
    let body = json!({"TableName": "t", "ExpressionAttributeValues": {":a": {"NS": []}},
        "QueryFilter": filter});
    assert!(
        matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == EMPTY_NS),
        "{body}"
    );
}

/// Inside one member the service visits the keys in Java `HashMap` order:
/// `sk` ahead of `pk`, `a` ahead of `b`, whatever the written order
/// (measured 2026-12-31, each body twice in both orders).
#[test]
fn the_value_fault_inside_a_member_is_chosen_in_hash_map_order() {
    let condition =
        |value: Value| json!({"ComparisonOperator": "EQ", "AttributeValueList": [value]});
    let null = "The supplied Item contains a null AttributeValue";
    for (first, second, text) in [
        (("pk", Value::Null), ("sk", json!({"NS": []})), EMPTY_NS),
        (("a", Value::Null), ("b", json!({"NS": []})), null),
    ] {
        for (x, y) in [(&first, &second), (&second, &first)] {
            let pairs = |wrap: &dyn Fn(Value) -> Value| {
                Value::Object(Map::from_iter([
                    (x.0.to_owned(), wrap(x.1.clone())),
                    (y.0.to_owned(), wrap(y.1.clone())),
                ]))
            };
            let start_key = format!("The provided starting key is invalid: {text}");
            let start_key = if text == null {
                format!("{start_key}: {} is null", first.0)
            } else {
                text.to_owned()
            };
            for (body, want) in [
                (
                    json!({"TableName": "t", "KeyConditions": pairs(&condition)}),
                    text.to_owned(),
                ),
                (
                    json!({"TableName": "t", "ExclusiveStartKey": pairs(&|v| v)}),
                    start_key,
                ),
            ] {
                assert!(
                    matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == want),
                    "{body}"
                );
            }
            let body = json!({"TableName": "t", "ScanFilter": pairs(&condition)});
            assert!(
                matches!(scan(&body), DynamoDbError::ValidationException(msg) if msg == text),
                "{body}"
            );
            let body = json!({"TableName": "t", "QueryFilter": pairs(&condition)});
            assert!(
                matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == text),
                "{body}"
            );
        }
    }
}

/// A member that holds a value the service cannot read takes the rank of an
/// unreadable member, with the text of its first fault in hash order
/// (measured 2026-12-31, each body twice in both written orders).
#[test]
fn a_member_with_an_unreadable_value_is_ranked_as_unreadable() {
    let condition =
        |value: Value| json!({"ComparisonOperator": "EQ", "AttributeValueList": [value]});
    let dup = json!({"SS": ["x", "x"]});
    for body in [
        json!({"TableName": "t",
               "KeyConditions": {"sk": condition(dup.clone()), "pk": condition(Value::Null)},
               "ExclusiveStartKey": {"pk": {"NS": []}}}),
        json!({"TableName": "t",
               "KeyConditions": {"pk": {"ComparisonOperator": "BETWEEN",
                                        "AttributeValueList": [dup.clone(), null]}},
               "ExclusiveStartKey": {"pk": {"NS": []}}}),
        json!({"TableName": "t", "ExclusiveStartKey": {"sk": {"NS": []}, "pk": null},
               "KeyConditions": {"pk": condition(dup.clone())}}),
    ] {
        assert!(
            matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == EMPTY_NS),
            "{body}"
        );
    }
}

/// A valid list value ahead of a faulty one is read beside the operator.
#[test]
fn a_valid_list_value_ahead_of_a_faulty_one_is_no_fault() {
    let body = json!({"TableName": "t", "KeyConditions": {"pk": {
        "ComparisonOperator": "BETWEEN", "AttributeValueList": [{"S": "a"}, {"NS": []}]}}});
    assert!(
        matches!(query(&body), DynamoDbError::ValidationException(msg) if msg == EMPTY_NS),
        "{body}"
    );
}

/// The cost of a refused read grows with the body, not its square: a
/// `ComparisonOperator` of another JSON type is copied once per entry.
#[test]
fn a_long_list_beside_a_non_string_operator_is_read_in_linear_time() {
    let n = 20_000;
    let items: Vec<Value> = (0..n).map(|_| json!({"S": "a", "X": "1"})).collect();
    let body = json!({"TableName": "t", "Select": "NOPE", "QueryFilter": {"a": {
        "ComparisonOperator": vec![0; n], "AttributeValueList": items}}});
    let started = std::time::Instant::now();
    let _ = query(&body);
    let took = started.elapsed();
    assert!(took < std::time::Duration::from_secs(20), "{took:?}");
}
