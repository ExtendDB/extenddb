// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The order of the range clauses, the start key, the `Segment` pairing, an
//! empty values map and values with no expression on a `Scan` with a null
//! name or a value the service cannot read. Each expected text was measured
//! on the service in us-east-1 on 2026-12-25, each body twice.

use serde_json::{Value, json};

use super::null_name_tests::{
    ARN, EMPTY_NAME, LIMIT, NO_EXPRESSION, RCC, SEGMENT, SELECT, TOTAL, UNREADABLE, assert_answers,
    body, errors,
};

const NULL: &str = r##"{"#a": null}"##;
const BAD_KEY: &str = r##"{"#a": null, "#b-c": "x"}"##;
const BOB: &str = r#"{":n": {"N": "bob"}}"#;
const VALUE: &str = r#"{":v": {"S": "x"}}"#;
const START_KEY: &str = "The provided starting key is invalid: Supplied AttributeValue is \
                         empty, must contain exactly one of the supported datatypes";
const NO_TOTAL: &str = "The TotalSegments parameter is required but was not present in the \
                        request when Segment parameter is present";
const NO_SEGMENT: &str = "The Segment parameter is required but was not present in the request \
                          when parameter TotalSegments is present";
const VALUES_NO_EXPRESSION: &str = "ExpressionAttributeValues can only be specified when using expressions: FilterExpression is null";
const EMPTY_VALUES: &str = "ExpressionAttributeValues must not be empty";
const KEY: &str = r##"ExpressionAttributeNames contains invalid key: Syntax error; key: "#b-c""##;

fn not_below(segment: i64, total: i64) -> String {
    format!(
        "The Segment parameter is zero-based and must be less than parameter TotalSegments: \
         Segment: {segment} is not less than TotalSegments: {total}"
    )
}

fn arn_text() -> String {
    format!(
        "1 validation error detected: Value '{ARN}' at 'tableName' failed to satisfy \
         constraint: Table name of ARN must have length greater than or equal to 3"
    )
}

fn pair() -> Value {
    json!({"Segment": 5, "TotalSegments": 2})
}

fn with(mut members: Value, more: &Value) -> Value {
    for (member, value) in more.as_object().into_iter().flatten() {
        members[member] = value.clone();
    }
    members
}

#[test]
fn total_segments_comes_after_select_and_ahead_of_return_consumed_capacity() {
    let rcc = RCC.replace("'NOPE'", "'BAD'");
    let rows = [
        (
            body(
                NULL,
                None,
                &json!({"ReturnConsumedCapacity": "BAD", "Segment": 0, "TotalSegments": 0}),
            ),
            errors(&[TOTAL, &rcc]),
        ),
        (
            body(
                NULL,
                None,
                &json!({"Select": "NOPE", "ReturnConsumedCapacity": "BAD", "Segment": 0, "TotalSegments": 0}),
            ),
            errors(&[SELECT, TOTAL, &rcc]),
        ),
        (
            body(
                NULL,
                None,
                &json!({"Select": "NOPE", "ReturnConsumedCapacity": "BAD", "Segment": -1, "TotalSegments": 0, "Limit": 0}),
            ),
            errors(&[SELECT, TOTAL, &rcc, SEGMENT, LIMIT]),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn a_range_value_outside_32_bits_is_echoed_as_its_bound() {
    let clause = |value: &str, name: &str, bound: &str| {
        errors(&[&format!(
            "Value '{value}' at '{name}' failed to satisfy constraint: Member must have value {bound}"
        )])
    };
    let rows = [
        (
            body(
                NULL,
                None,
                &json!({"Segment": 99_999_999_999_i64, "TotalSegments": 4}),
            ),
            clause("2147483647", "segment", "less than or equal to 999999"),
        ),
        (
            body(
                NULL,
                None,
                &json!({"Segment": -99_999_999_999_i64, "TotalSegments": 2}),
            ),
            clause("-2147483648", "segment", "greater than or equal to 0"),
        ),
        (
            body(
                NULL,
                None,
                &json!({"Segment": 0, "TotalSegments": -99_999_999_999_i64}),
            ),
            clause("-2147483648", "totalSegments", "greater than or equal to 1"),
        ),
        (
            body(
                NULL,
                None,
                &json!({"Segment": 0, "TotalSegments": 99_999_999_999_i64}),
            ),
            clause(
                "2147483647",
                "totalSegments",
                "less than or equal to 1000000",
            ),
        ),
        (
            body(NULL, None, &json!({"Limit": -3_000_000_000_i64})),
            clause("-2147483648", "limit", "greater than or equal to 1"),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn the_segment_pairing_comes_after_the_start_key_and_ahead_of_the_keys_and_the_values() {
    let mut null_segment = body(NULL, None, &json!({"TotalSegments": 2}));
    null_segment["Segment"] = Value::Null;
    let rows = [
        (
            body(NULL, None, &json!({"Segment": 0})),
            NO_TOTAL.to_owned(),
        ),
        (
            body(NULL, None, &json!({"TotalSegments": 2})),
            NO_SEGMENT.to_owned(),
        ),
        (null_segment, NO_SEGMENT.to_owned()),
        (body(NULL, None, &pair()), not_below(5, 2)),
        (
            body(NULL, None, &json!({"Segment": 2, "TotalSegments": 2})),
            not_below(2, 2),
        ),
        (body(BAD_KEY, None, &pair()), not_below(5, 2)),
        (
            body(
                NULL,
                Some(BOB),
                &with(pair(), &json!({"FilterExpression": "#a = :n"})),
            ),
            not_below(5, 2),
        ),
        (body(NULL, Some("{}"), &pair()), not_below(5, 2)),
        (
            body(NULL, None, &json!({"Segment": 0, "Select": "NOPE"})),
            errors(&[SELECT]),
        ),
        (
            body(
                NULL,
                None,
                &with(pair(), &json!({"AttributesToGet": ["a"]})),
            ),
            "Can not use both expression and non-expression parameters in the same request: \
          Non-expression parameters: {AttributesToGet} Expression parameters: {FilterExpression}"
                .to_owned(),
        ),
        (
            body(NULL, None, &with(pair(), &json!({"TableName": ARN}))),
            arn_text(),
        ),
        (
            body(
                NULL,
                Some(VALUE),
                &with(
                    pair(),
                    &json!({"FilterExpression": null, "ProjectionExpression": "#a"}),
                ),
            ),
            VALUES_NO_EXPRESSION.to_owned(),
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &json!({"FilterExpression": "contains(a, :z)", "Segment": 0}),
            ),
            NO_TOTAL.to_owned(),
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &with(pair(), &json!({"FilterExpression": "contains(a, :z)"})),
            ),
            not_below(5, 2),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn a_start_key_fault_comes_after_the_maps_without_an_expression_and_ahead_of_the_pairing() {
    let start_key = json!({"ExclusiveStartKey": {"pk": {}}});
    let rows = [
        (body(BAD_KEY, None, &start_key), START_KEY.to_owned()),
        (
            body(
                NULL,
                Some(BOB),
                &with(start_key.clone(), &json!({"FilterExpression": "#a = :n"})),
            ),
            START_KEY.to_owned(),
        ),
        (
            body(NULL, None, &with(start_key.clone(), &json!({"Segment": 0}))),
            START_KEY.to_owned(),
        ),
        (body(NULL, Some("{}"), &start_key), START_KEY.to_owned()),
        (
            body(
                NULL,
                None,
                &with(start_key.clone(), &json!({"Select": "NOPE"})),
            ),
            errors(&[SELECT]),
        ),
        (
            body(
                NULL,
                Some(VALUE),
                &with(
                    start_key.clone(),
                    &json!({"FilterExpression": null, "ProjectionExpression": "#a"}),
                ),
            ),
            VALUES_NO_EXPRESSION.to_owned(),
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &with(
                    start_key,
                    &json!({"FilterExpression": "contains(a, :z)", "Segment": 0}),
                ),
            ),
            START_KEY.to_owned(),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn values_without_an_expression_come_after_the_names_and_the_mix() {
    let projection = json!({"FilterExpression": null, "ProjectionExpression": "#a"});
    let rows = [
        (body(NULL, Some(VALUE), &projection), VALUES_NO_EXPRESSION.to_owned()),
        (body(BAD_KEY, Some(VALUE), &projection), VALUES_NO_EXPRESSION.to_owned()),
        (body(NULL, Some(UNREADABLE), &projection), VALUES_NO_EXPRESSION.to_owned()),
        (body(NULL, Some(VALUE), &json!({"FilterExpression": null})), NO_EXPRESSION.to_owned()),
        (
            body(NULL, Some(VALUE), &with(projection.clone(), &json!({"AttributesToGet": ["a"]}))),
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"
                .to_owned(),
        ),
        (body("", Some(UNREADABLE), &json!({"FilterExpression": null, "ProjectionExpression": "a"})), VALUES_NO_EXPRESSION.to_owned()),
    ];
    assert_answers(&rows);
}

#[test]
fn an_empty_values_map_comes_after_the_names_keys_and_ahead_of_the_empty_name() {
    let rows = [
        (body(NULL, Some("{}"), &json!({})), EMPTY_VALUES.to_owned()),
        (body(BAD_KEY, Some("{}"), &json!({})), KEY.to_owned()),
        (
            body(NULL, Some("{}"), &json!({"FilterExpression": null})),
            NO_EXPRESSION.to_owned(),
        ),
        (body(NULL, None, &json!({})), EMPTY_NAME.to_owned()),
    ];
    assert_answers(&rows);
}

#[test]
fn a_range_value_past_i64_or_with_a_fraction_is_read_as_the_service_reads_it() {
    // Measured 2026-12-30, each body twice, beside `{"#a": null}` and a
    // `ProjectionExpression`.
    let members = |extra: Value| {
        with(
            json!({"FilterExpression": null, "ProjectionExpression": "#a"}),
            &extra,
        )
    };
    let clause = |value: &str, name: &str, bound: &str| {
        errors(&[&format!(
            "Value '{value}' at '{name}' failed to satisfy constraint: Member must have value {bound}"
        )])
    };
    let big: Value = serde_json::from_str("18446744073709551615").expect("u64 max");
    let below: Value = serde_json::from_str("-9223372036854775809").expect("below i64");
    let rows = [
        (
            body(
                NULL,
                None,
                &members(json!({"Segment": big.clone(), "TotalSegments": 2})),
            ),
            clause("2147483647", "segment", "less than or equal to 999999"),
        ),
        (
            body(
                NULL,
                None,
                &members(json!({"Segment": 0, "TotalSegments": big})),
            ),
            clause(
                "2147483647",
                "totalSegments",
                "less than or equal to 1000000",
            ),
        ),
        (
            body(NULL, None, &members(json!({"Limit": below}))),
            clause("-2147483648", "limit", "greater than or equal to 1"),
        ),
        (
            body(NULL, None, &members(json!({"Limit": 0.0}))),
            clause("0", "limit", "greater than or equal to 1"),
        ),
        (
            body(NULL, None, &members(json!({"Limit": -1.5}))),
            clause("-1", "limit", "greater than or equal to 1"),
        ),
        (
            body(NULL, None, &members(json!({"Segment": 1.0}))),
            NO_TOTAL.to_owned(),
        ),
        (
            body(NULL, None, &members(json!({"TotalSegments": 2.5}))),
            NO_SEGMENT.to_owned(),
        ),
        (
            body(
                NULL,
                None,
                &members(json!({"Segment": 2.0, "TotalSegments": 2})),
            ),
            not_below(2, 2),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn an_empty_names_or_values_object_counts_as_a_map_with_no_expression() {
    // Measured 2026-12-30, each body twice.
    let no_filter = json!({"FilterExpression": null});
    let projection = json!({"FilterExpression": null, "ProjectionExpression": "#a"});
    let names_text = "ExpressionAttributeNames can only be specified when using expressions";
    let rows = [
        (
            body("{}", Some(r#"{":v": null}"#), &no_filter),
            names_text.to_owned(),
        ),
        (
            body(NULL, Some("{}"), &projection),
            VALUES_NO_EXPRESSION.to_owned(),
        ),
        (
            body(
                NULL,
                Some("{}"),
                &with(
                    projection.clone(),
                    &json!({"ExclusiveStartKey": {"pk": {}}}),
                ),
            ),
            VALUES_NO_EXPRESSION.to_owned(),
        ),
        (
            body(
                NULL,
                Some("{}"),
                &with(projection.clone(), &json!({"Segment": 0})),
            ),
            VALUES_NO_EXPRESSION.to_owned(),
        ),
        (
            body(BAD_KEY, Some("{}"), &projection),
            VALUES_NO_EXPRESSION.to_owned(),
        ),
        (body(NULL, Some("{}"), &json!({})), EMPTY_VALUES.to_owned()),
    ];
    assert_answers(&rows);
}
