// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The counted message `Scan` sends beside a value the service cannot read.

use serde_json::{Value, json};

use super::tests::check;

/// Measured 2026-12-24 on DynamoDB in us-east-1, each request twice, beside
/// `:z = {"X": "1"}`: one counted message with Select, TotalSegments,
/// ReturnConsumedCapacity, ConditionalOperator, Segment and Limit in that order. The
/// ranges are not checked first, and the texts name the value.
#[test]
fn beside_a_value_the_service_cannot_read_the_ranges_and_the_operator_are_counted() {
    let operator = "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: Member \
                    must satisfy enum value set: [OR, AND]";
    let limit = "Value '0' at 'limit' failed to satisfy constraint: Member must have value \
                 greater than or equal to 1";
    let rcc = "Value 'bad' at 'returnConsumedCapacity' failed to satisfy constraint: Member \
               must satisfy enum value set: [INDEXES, TOTAL, NONE]";
    let total = "Value '0' at 'totalSegments' failed to satisfy constraint: Member must have \
                 value greater than or equal to 1";
    let segment = "Value '-1' at 'segment' failed to satisfy constraint: Member must have \
                   value greater than or equal to 0";
    let select = "Value 'bad' at 'select' failed to satisfy constraint: Member must satisfy \
                  enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, \
                  ALL_PROJECTED_ATTRIBUTES]";
    let base = json!({"TableName": "t", "FilterExpression": "a = :z",
                      "ExpressionAttributeValues": {":z": {"X": "1"}}});
    for (members, expected) in [
        (
            json!({"ConditionalOperator": "XOR"}),
            format!("1 validation error detected: {operator}"),
        ),
        (
            json!({"Limit": 0}),
            format!("1 validation error detected: {limit}"),
        ),
        (
            json!({"ConditionalOperator": "XOR", "Limit": 0}),
            format!("2 validation errors detected: {operator}; {limit}"),
        ),
        (
            json!({"TotalSegments": 0, "ConditionalOperator": "XOR"}),
            format!("2 validation errors detected: {total}; {operator}"),
        ),
        (
            json!({"Segment": -1, "TotalSegments": 2, "ConditionalOperator": "XOR", "Limit": 0,
                   "ReturnConsumedCapacity": "bad"}),
            format!("4 validation errors detected: {rcc}; {operator}; {segment}; {limit}"),
        ),
        (
            json!({"TotalSegments": 0, "ReturnConsumedCapacity": "bad"}),
            format!("2 validation errors detected: {total}; {rcc}"),
        ),
        (
            json!({"Select": "bad", "TotalSegments": 0, "ReturnConsumedCapacity": "bad",
                   "ConditionalOperator": "XOR", "Segment": -1, "Limit": 0}),
            format!(
                "6 validation errors detected: {select}; {total}; {rcc}; {operator}; {segment}; \
                 {limit}"
            ),
        ),
        (
            json!({"TotalSegments": 0, "Segment": -1}),
            format!("2 validation errors detected: {total}; {segment}"),
        ),
        (
            json!({"Segment": 1_000_000, "TotalSegments": 2}),
            "1 validation error detected: Value '1000000' at 'segment' failed to satisfy \
             constraint: Member must have value less than or equal to 999999"
                .to_owned(),
        ),
        (
            json!({"Segment": 2_147_483_648_i64, "TotalSegments": 2}),
            "1 validation error detected: Value '2147483647' at 'segment' failed to satisfy \
             constraint: Member must have value less than or equal to 999999"
                .to_owned(),
        ),
        (
            json!({"Segment": -3_000_000_000_i64, "Limit": -3_000_000_000_i64}),
            "2 validation errors detected: Value '-2147483648' at 'segment' failed to satisfy \
             constraint: Member must have value greater than or equal to 0; Value '-2147483648' \
             at 'limit' failed to satisfy constraint: Member must have value greater than or \
             equal to 1"
                .to_owned(),
        ),
        (
            json!({"TotalSegments": 3_000_000_000_i64}),
            "1 validation error detected: Value '2147483647' at 'totalSegments' failed to \
             satisfy constraint: Member must have value less than or equal to 1000000"
                .to_owned(),
        ),
        (
            json!({"TotalSegments": 1_000_001}),
            "1 validation error detected: Value '1000001' at 'totalSegments' failed to \
             satisfy constraint: Member must have value less than or equal to 1000000"
                .to_owned(),
        ),
    ] {
        let mut body = base.clone();
        for (field, value) in members.as_object().unwrap() {
            body[field] = value.clone();
        }
        assert_eq!(check(&body), Some(expected), "{members}");
    }
}

/// Measured 2026-12-24 on DynamoDB in us-east-1, each request twice:
/// `ScanFilter` with an invalid operator and both ranges out of bounds.
#[test]
fn the_legacy_scan_filter_beside_a_value_the_service_cannot_read_counts_the_operator() {
    let body = json!({
        "TableName": "t",
        "ScanFilter": {"a": {"AttributeValueList": [{"S": "x"}], "ComparisonOperator": "EQ"}},
        "ConditionalOperator": "XOR", "TotalSegments": 0, "Segment": -1,
        "ExpressionAttributeValues": {":z": {"X": "1"}},
    });
    assert_eq!(
        check(&body).as_deref(),
        Some(
            "3 validation errors detected: Value '0' at 'totalSegments' failed to satisfy \
             constraint: Member must have value greater than or equal to 1; Value 'XOR' at \
             'conditionalOperator' failed to satisfy constraint: Member must satisfy enum value \
             set: [OR, AND]; Value '-1' at 'segment' failed to satisfy constraint: Member must \
             have value greater than or equal to 0"
        )
    );
}

/// Measured 2026-12-30 on DynamoDB in us-east-1, each request twice, beside
/// `:z = {"X": "1"}`: a fraction is dropped and a number outside 32 bits,
/// written as an integer or with an exponent, is named saturated.
#[test]
fn beside_a_value_the_service_cannot_read_a_fraction_or_a_wide_number_is_saturated() {
    let segment = |value: &str| {
        format!(
            "1 validation error detected: Value '{value}' at 'segment' failed to satisfy \
             constraint: Member must have value less than or equal to 999999"
        )
    };
    let total = |value: &str, bound: &str| {
        format!(
            "1 validation error detected: Value '{value}' at 'totalSegments' failed to \
             satisfy constraint: Member must have value {bound}"
        )
    };
    for (members, expected) in [
        (
            r#"{"Segment": 9223372036854775808, "TotalSegments": 2}"#,
            segment("2147483647"),
        ),
        (
            r#"{"Segment": 1e19, "TotalSegments": 2}"#,
            segment("2147483647"),
        ),
        (
            r#"{"Segment": 1e10, "TotalSegments": 2}"#,
            segment("2147483647"),
        ),
        (
            r#"{"Segment": 1e7, "TotalSegments": 2}"#,
            segment("10000000"),
        ),
        (
            r#"{"TotalSegments": 0.5}"#,
            total("0", "greater than or equal to 1"),
        ),
        (
            r#"{"TotalSegments": 9223372036854775808}"#,
            total("2147483647", "less than or equal to 1000000"),
        ),
        (
            r#"{"TotalSegments": 1e7}"#,
            total("10000000", "less than or equal to 1000000"),
        ),
        (
            r#"{"Limit": 0.5, "ConditionalOperator": "XOR"}"#,
            "2 validation errors detected: Value 'XOR' at 'conditionalOperator' failed to \
             satisfy constraint: Member must satisfy enum value set: [OR, AND]; Value '0' at \
             'limit' failed to satisfy constraint: Member must have value greater than or \
             equal to 1"
                .to_owned(),
        ),
    ] {
        let mut body = json!({"TableName": "t", "FilterExpression": "a = :z",
                              "ExpressionAttributeValues": {":z": {"X": "1"}}});
        let members: Value = serde_json::from_str(members).unwrap();
        for (field, value) in members.as_object().unwrap() {
            body[field] = value.clone();
        }
        assert_eq!(check(&body), Some(expected), "{members}");
    }
}
