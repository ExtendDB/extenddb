// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `Scan` with a null name in `ExpressionAttributeNames`, or with a value
//! the service cannot read as one type, beside the other request-time faults.
//! Each expected text was measured on the service in us-east-1 on
//! 2026-12-25, each body twice.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::validate_scan_request_body;

pub(super) const EMPTY_NAME: &str =
    "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a";
pub(super) const NO_EXPRESSION: &str =
    "ExpressionAttributeNames can only be specified when using expressions";
pub(super) const SELECT: &str = "Value 'NOPE' at 'select' failed to satisfy constraint: Member must satisfy \
                      enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, \
                      ALL_PROJECTED_ATTRIBUTES]";
pub(super) const RCC: &str = "Value 'NOPE' at 'returnConsumedCapacity' failed to satisfy constraint: Member \
                   must satisfy enum value set: [INDEXES, TOTAL, NONE]";
pub(super) const LIMIT: &str = "Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1";
pub(super) const SEGMENT: &str = "Value '-1' at 'segment' failed to satisfy constraint: Member must have \
                       value greater than or equal to 0";
pub(super) const TOTAL: &str = "Value '0' at 'totalSegments' failed to satisfy constraint: Member must have \
                     value greater than or equal to 1";
pub(super) const ARN: &str = "arn:aws:dynamodb:us-east-1:111122223333:table/ab";
pub(super) const UNREADABLE: &str = r#"{":z": {"S": "a", "X": "1"}}"#;

pub(super) fn errors(clauses: &[&str]) -> String {
    let count = clauses.len();
    let plural = if count == 1 { "" } else { "s" };
    format!(
        "{count} validation error{plural} detected: {}",
        clauses.join("; ")
    )
}

/// A body with `names` and `values` as JSON text, so the members keep the
/// order written, a filter on `#a` unless `members` names another, and
/// `members` beside them.
pub(super) fn body(names: &str, values: Option<&str>, members: &Value) -> Value {
    let mut body = json!({"TableName": "t", "FilterExpression": "attribute_exists(#a)"});
    if !names.is_empty() {
        body["ExpressionAttributeNames"] = serde_json::from_str(names).expect("names are JSON");
    }
    if let Some(values) = values {
        body["ExpressionAttributeValues"] = serde_json::from_str(values).expect("values are JSON");
    }
    for (member, value) in members.as_object().into_iter().flatten() {
        if value.is_null() {
            body.as_object_mut().expect("object").remove(member);
        } else {
            body[member] = value.clone();
        }
    }
    body
}

/// Fail with every row whose answer differs from the expected one.
pub(super) fn assert_answers(rows: &[(Value, String)]) {
    let failures: Vec<String> = rows
        .iter()
        .filter_map(|(body, expected)| {
            let answer = match validate_scan_request_body(body) {
                Ok(()) => None,
                Err(DynamoDbError::ValidationException(m)) => Some(m),
                Err(other) => Some(format!("{other:?}")),
            };
            (answer.as_deref() != Some(expected.as_str()))
                .then(|| format!("{body}\n  expected: {expected}\n  answered: {answer:?}"))
        })
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {} rows failed:\n{}",
        failures.len(),
        rows.len(),
        failures.join("\n")
    );
}

#[test]
fn a_null_name_is_an_empty_name_reported_after_the_other_checks() {
    let null = r##"{"#a": null}"##;
    let none = json!({});
    let wrapped = |reason: &str, key: &str| {
        format!("ExpressionAttributeValues contains invalid value: {reason} for key {key}")
    };
    let rows = [
        (body(null, None, &none), EMPTY_NAME.to_owned()),
        (
            body(
                r##"{"#a": null, "#b": "x"}"##,
                None,
                &json!({"FilterExpression": "attribute_exists(#b)"}),
            ),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(r##"{"#a": null, "#b": ""}"##, None, &none),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(r##"{"#a": null, "#z": ""}"##, None, &none),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(r##"{"#a": "", "#z": null}"##, None, &none),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(r##"{"#a": null, "#z": null}"##, None, &none),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(null, None, &json!({"FilterExpression": ""})),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(
                null,
                None,
                &json!({"FilterExpression": null, "ProjectionExpression": "#a"}),
            ),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(
                null,
                Some(UNREADABLE),
                &json!({"FilterExpression": "attribute_exists(#a) AND contains(#a, :z)"}),
            ),
            EMPTY_NAME.to_owned(),
        ),
        (
            body(
                null,
                Some(r#"{":n": {"N": "bob"}}"#),
                &json!({"FilterExpression": "#a = :n"}),
            ),
            wrapped(
                "The parameter cannot be converted to a numeric value: bob",
                ":n",
            ),
        ),
        (
            body(
                null,
                Some(r#"{":d": {"NS": ["1", "1"]}}"#),
                &json!({"FilterExpression": "contains(#a, :d)"}),
            ),
            wrapped("Input collection contains duplicates", ":d"),
        ),
        (
            body(
                null,
                Some(r#"{":d": {"SS": []}}"#),
                &json!({"FilterExpression": "contains(#a, :d)"}),
            ),
            wrapped(
                "One or more parameter values were invalid: An string set  may not be empty",
                ":d",
            ),
        ),
        (
            body(r##"{"#a": null, "#b-c": "x"}"##, None, &none),
            r##"ExpressionAttributeNames contains invalid key: Syntax error; key: "#b-c""##
                .to_owned(),
        ),
        (
            body(null, None, &json!({"AttributesToGet": ["a"]})),
            "Can not use both expression and non-expression parameters in the same request: \
          Non-expression parameters: {AttributesToGet} Expression parameters: {FilterExpression}"
                .to_owned(),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn the_enums_and_the_ranges_are_reported_together_ahead_of_the_table_arn() {
    let null = r##"{"#a": null}"##;
    let arn_text = format!(
        "1 validation error detected: Value '{ARN}' at 'tableName' failed to satisfy \
         constraint: Table name of ARN must have length greater than or equal to 3"
    );
    let rows = [
        (
            body(null, None, &json!({"Select": "NOPE"})),
            errors(&[SELECT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Select": "NOPE", "ReturnConsumedCapacity": "NOPE"}),
            ),
            errors(&[SELECT, RCC]),
        ),
        (body(null, None, &json!({"Limit": 0})), errors(&[LIMIT])),
        (
            body(null, None, &json!({"Select": "NOPE", "Limit": 0})),
            errors(&[SELECT, LIMIT]),
        ),
        (
            body(
                null,
                None,
                &json!({"ReturnConsumedCapacity": "NOPE", "Limit": 0}),
            ),
            errors(&[RCC, LIMIT]),
        ),
        (
            body(null, None, &json!({"Segment": -1, "TotalSegments": 2})),
            errors(&[SEGMENT]),
        ),
        (
            body(null, None, &json!({"Segment": -1})),
            errors(&[SEGMENT]),
        ),
        (
            body(null, None, &json!({"TotalSegments": 0})),
            errors(&[TOTAL]),
        ),
        (
            body(null, None, &json!({"Segment": 0, "TotalSegments": 0})),
            errors(&[TOTAL]),
        ),
        (
            body(null, None, &json!({"Segment": -1, "TotalSegments": 0})),
            errors(&[TOTAL, SEGMENT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": 0, "TotalSegments": 0, "Limit": 0}),
            ),
            errors(&[TOTAL, LIMIT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": -1, "TotalSegments": 2, "Limit": 0}),
            ),
            errors(&[SEGMENT, LIMIT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": -1, "TotalSegments": 2, "Select": "NOPE"}),
            ),
            errors(&[SELECT, SEGMENT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": -1, "TotalSegments": 2, "ReturnConsumedCapacity": "NOPE"}),
            ),
            errors(&[RCC, SEGMENT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": -1, "TotalSegments": 2, "Select": "NOPE", "ReturnConsumedCapacity": "NOPE", "Limit": 0}),
            ),
            errors(&[SELECT, RCC, SEGMENT, LIMIT]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": 1_000_000, "TotalSegments": 2}),
            ),
            errors(&[
                "Value '1000000' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 999999",
            ]),
        ),
        (
            body(
                null,
                None,
                &json!({"Segment": 0, "TotalSegments": 1_000_001}),
            ),
            errors(&[
                "Value '1000001' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000",
            ]),
        ),
        (
            body(null, None, &json!({"TableName": ARN})),
            arn_text.clone(),
        ),
        (
            body(null, None, &json!({"TableName": ARN, "Select": "NOPE"})),
            errors(&[SELECT]),
        ),
        (
            body(
                null,
                None,
                &json!({"TableName": ARN, "FilterExpression": null}),
            ),
            arn_text,
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &json!({"FilterExpression": "contains(a, :z)", "Limit": 0}),
            ),
            errors(&[LIMIT]),
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &json!({"FilterExpression": "contains(a, :z)", "Segment": -1, "TotalSegments": 2}),
            ),
            errors(&[SEGMENT]),
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &json!({"FilterExpression": "contains(a, :z)", "Segment": 0, "TotalSegments": 0}),
            ),
            errors(&[TOTAL]),
        ),
        (
            body(
                "",
                Some(UNREADABLE),
                &json!({"FilterExpression": "contains(a, :z)", "Segment": -1, "TotalSegments": 2, "Limit": 0}),
            ),
            errors(&[SEGMENT, LIMIT]),
        ),
    ];
    assert_answers(&rows);
}

#[test]
fn names_without_an_expression_are_refused_ahead_of_the_keys_and_the_values() {
    let null = r##"{"#a": null}"##;
    let no_filter = json!({"FilterExpression": null});
    let rows = [
        (body(null, None, &no_filter), NO_EXPRESSION.to_owned()),
        (
            body(
                null,
                None,
                &json!({"FilterExpression": null, "ScanFilter": {"a": {"ComparisonOperator": "NOT_NULL"}}}),
            ),
            NO_EXPRESSION.to_owned(),
        ),
        (
            body(null, Some(r#"{":n": {"N": "bob"}}"#), &no_filter),
            NO_EXPRESSION.to_owned(),
        ),
        (
            body(null, Some(UNREADABLE), &no_filter),
            NO_EXPRESSION.to_owned(),
        ),
        (
            body(r##"{"#a": null, "#b-c": "x"}"##, None, &no_filter),
            NO_EXPRESSION.to_owned(),
        ),
        (
            body(
                null,
                None,
                &json!({"FilterExpression": null, "Select": "NOPE"}),
            ),
            errors(&[SELECT]),
        ),
        (
            body(null, None, &json!({"FilterExpression": null, "Limit": 0})),
            errors(&[LIMIT]),
        ),
    ];
    assert_answers(&rows);
}
