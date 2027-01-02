// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The expected texts below were measured against the service on 2026-10-25,
//! 2026-11-19 and 2026-11-23 (us-east-1, each request twice), except where a
//! test says otherwise: the `Segment` and `TotalSegments` range texts are the
//! previous release's, a `Limit` outside the int32 range gets the text
//! `Query` uses (the service's texts for both are #563), and the deserializer
//! test pins this module's hand-off, not a service text.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::validate_scan_request_body;
use crate::query_key_values::LIMIT_BELOW_ONE;

const NUMERIC_BOB: &str = "The parameter cannot be converted to a numeric value: bob";
const LIMIT_RANGE: &str = "Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1";
const RCC_ENUM: &str = "1 validation error detected: Value 'NOPE' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]";
const SELECT_ENUM: &str = "1 validation error detected: Value 'NOPE' at 'select' failed to satisfy constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]";
const MIX_SCAN_FILTER: &str = "Can not use both expression and non-expression parameters in the same request: \
     Non-expression parameters: {ScanFilter} Expression parameters: {FilterExpression}";

fn message(result: Result<(), DynamoDbError>) -> Option<String> {
    match result {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(msg)) => Some(msg),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

pub(super) fn check(body: &Value) -> Option<String> {
    message(validate_scan_request_body(body))
}

/// A Scan whose filter reads `:n = {"N": "bob"}`.
fn bad_number() -> Value {
    json!({
        "TableName": "t",
        "FilterExpression": "a = :n",
        "ExpressionAttributeValues": {":n": {"N": "bob"}},
    })
}

fn with(mut body: Value, field: &str, value: Value) -> Value {
    body[field] = value;
    body
}

#[test]
fn numbers_are_checked_whether_or_not_an_expression_reads_them() {
    assert_eq!(check(&bad_number()).as_deref(), Some(NUMERIC_BOB));
    // Nothing reads :n; the filter reads :p.
    assert_eq!(
        check(&json!({
            "TableName": "t",
            "FilterExpression": "a = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}, ":n": {"N": "bob"}},
        }))
        .as_deref(),
        Some(NUMERIC_BOB)
    );
    // No expression at all, a ScanFilter only, a ProjectionExpression only.
    for body in [
        json!({"TableName": "t", "ExpressionAttributeValues": {":n": {"N": "bob"}}}),
        json!({
            "TableName": "t",
            "ScanFilter": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}},
            "ExpressionAttributeValues": {":n": {"N": "bob"}},
        }),
        json!({
            "TableName": "t",
            "ProjectionExpression": "a",
            "ExpressionAttributeValues": {":n": {"N": "bob"}},
        }),
    ] {
        assert_eq!(check(&body).as_deref(), Some(NUMERIC_BOB), "{body}");
    }
}

#[test]
fn nested_numbers_and_the_other_number_faults_are_reported_with_the_service_text() {
    let cases = [
        (json!({"L": [{"S": "a"}, {"N": "bob"}]}), NUMERIC_BOB),
        (json!({"M": {"a": {"N": "bob"}}}), NUMERIC_BOB),
        (json!({"NS": ["1", "bob"]}), NUMERIC_BOB),
        (
            json!({"M": {"a": {"L": [{"M": {"b": {"N": "bob"}}}]}}}),
            NUMERIC_BOB,
        ),
        (
            json!({"N": "1e200"}),
            "Number overflow. Attempting to store a number with magnitude larger than supported range",
        ),
        (
            json!({"N": "1e-200"}),
            "Number underflow. Attempting to store a number with magnitude smaller than supported range",
        ),
        // An exponent outside the int32 range (measured 2026-11-23).
        (
            json!({"N": "1e9999999999"}),
            "Number overflow. Attempting to store a number with magnitude larger than supported range",
        ),
        (
            json!({"N": "1e-9999999999"}),
            "Number underflow. Attempting to store a number with magnitude smaller than supported range",
        ),
        (
            json!({"N": "1".repeat(39)}),
            "Attempting to store more than 38 significant digits in a Number",
        ),
        (
            json!({"N": ""}),
            "The parameter cannot be converted to a numeric value: ",
        ),
        (
            json!({"N": " 1"}),
            "The parameter cannot be converted to a numeric value:  1",
        ),
    ];
    for (value, expected) in cases {
        let body = json!({
            "TableName": "t",
            "FilterExpression": "a = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}, ":n": value},
        });
        assert_eq!(check(&body).as_deref(), Some(expected), "{body}");
    }
    // A well-formed exponent passes.
    assert!(
        check(&json!({
            "TableName": "t",
            "FilterExpression": "a = :n",
            "ExpressionAttributeValues": {":n": {"N": "1.0e1"}},
        }))
        .is_none()
    );
}

#[test]
fn limit_segment_and_total_segments_ranges_come_first() {
    let base = bad_number();
    assert_eq!(
        check(&with(base.clone(), "Limit", json!(0))).as_deref(),
        Some(&*format!("1 validation error detected: {LIMIT_RANGE}"))
    );
    assert_eq!(
        check(&with(base.clone(), "Limit", json!(-1))).as_deref(),
        Some(&*format!("1 validation error detected: {LIMIT_RANGE}"))
    );
    // The int32 minimum itself gets the capitalised form. Below it the service
    // saturates the value and uses the older form, `Value '-2147483648' at
    // 'limit'` (measured 2026-10-25); this check gives the text `Query` gives.
    for limit in [-2_147_483_648_i64, -2_147_483_649_i64] {
        assert_eq!(
            check(&with(base.clone(), "Limit", json!(limit))).as_deref(),
            Some(&*format!("1 validation error detected: {LIMIT_RANGE}")),
            "{limit}"
        );
    }
    // Each segment field is range checked when present, with or without the
    // other one (the service's position; the texts are the previous release's).
    for (field, value, text) in [
        (
            "Segment",
            -1,
            "1 validation error detected: Value '-1' at 'segment' failed to satisfy constraint: Member must have value greater than or equal to 0",
        ),
        (
            "Segment",
            1_000_000,
            "1 validation error detected: Value '1000000' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 999999",
        ),
        (
            "TotalSegments",
            0,
            "The parameter TotalSegments should be greater than or equal to 1",
        ),
        (
            "TotalSegments",
            1_000_001,
            "1 validation error detected: Value '1000001' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000",
        ),
    ] {
        assert_eq!(
            check(&with(base.clone(), field, json!(value))).as_deref(),
            Some(text),
            "{field} {value}"
        );
        let partner = if field == "Segment" {
            ("TotalSegments", 2)
        } else {
            ("Segment", 0)
        };
        let paired = with(
            with(base.clone(), field, json!(value)),
            partner.0,
            json!(partner.1),
        );
        assert_eq!(
            check(&paired).as_deref(),
            Some(text),
            "{field} {value} with {}",
            partner.0
        );
    }
    // Several range faults: the first in the order Limit, Segment,
    // TotalSegments is reported.
    let three = with(
        with(
            with(json!({"TableName": "t"}), "Limit", json!(0)),
            "Segment",
            json!(-1),
        ),
        "TotalSegments",
        json!(1_000_001),
    );
    assert_eq!(
        check(&three).as_deref(),
        Some(&*format!("1 validation error detected: {LIMIT_RANGE}"))
    );
    let two = with(
        with(json!({"TableName": "t"}), "Segment", json!(-1)),
        "TotalSegments",
        json!(1_000_001),
    );
    assert!(check(&two).is_some_and(|m| m.contains("at 'segment'")));
    // Values at the bounds pass.
    assert!(
        check(
            &json!({"TableName": "t", "Limit": 1, "Segment": 999_999, "TotalSegments": 1_000_000})
        )
        .is_none()
    );
    // A range fault beats the parameter mix and the ReturnConsumedCapacity enum.
    let mix = with(
        with(base.clone(), "Segment", json!(-1)),
        "ScanFilter",
        json!({"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}),
    );
    assert!(check(&mix).is_some_and(|m| m.contains("at 'segment'")));
    let rcc = with(
        with(base, "Limit", json!(0)),
        "ReturnConsumedCapacity",
        json!("NOPE"),
    );
    assert_eq!(
        check(&rcc).as_deref(),
        Some(&*format!("1 validation error detected: {LIMIT_RANGE}"))
    );
}

#[test]
fn return_consumed_capacity_beats_the_parameter_mix_and_the_mix_beats_the_numbers() {
    let scan_filter =
        json!({"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}});
    let mix = with(bad_number(), "ScanFilter", scan_filter.clone());
    assert_eq!(check(&mix).as_deref(), Some(MIX_SCAN_FILTER));
    // Measured 2026-11-19 and 2026-11-23: an invalid ReturnConsumedCapacity
    // is reported ahead of each form of the mix.
    for mix in [
        with(
            with(bad_number(), "ScanFilter", scan_filter.clone()),
            "ExpressionAttributeValues",
            json!({":n": {"N": "1"}}),
        ),
        with(
            json!({"TableName": "t", "AttributesToGet": ["a"]}),
            "ProjectionExpression",
            json!("a"),
        ),
        with(
            with(bad_number(), "ConditionalOperator", json!("AND")),
            "ExpressionAttributeValues",
            json!({":n": {"N": "1"}}),
        ),
    ] {
        assert_eq!(
            check(&with(mix.clone(), "ReturnConsumedCapacity", json!("NOPE"))).as_deref(),
            Some(RCC_ENUM),
            "{mix}"
        );
    }
    let atg = with(
        with(bad_number(), "AttributesToGet", json!(["a"])),
        "ProjectionExpression",
        json!("a"),
    );
    assert_eq!(
        check(&atg).as_deref(),
        Some(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression, FilterExpression}"
        )
    );
    assert_eq!(
        check(&with(bad_number(), "ConditionalOperator", json!("AND"))).as_deref(),
        Some(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {ConditionalOperator} Expression parameters: {FilterExpression}"
        )
    );
    // ConditionalOperator with no expression does not join the mix; the
    // numbers are reported.
    assert_eq!(
        check(&json!({
            "TableName": "t",
            "ConditionalOperator": "AND",
            "ExpressionAttributeValues": {":n": {"N": "bob"}},
        }))
        .as_deref(),
        Some(NUMERIC_BOB)
    );
    // An empty ScanFilter alone is accepted, and an unused N bob beside it
    // answers the number (measured 2026-10-25).
    assert!(check(&json!({"TableName": "t", "ScanFilter": {}})).is_none());
    assert_eq!(
        check(&json!({
            "TableName": "t",
            "ScanFilter": {},
            "ExpressionAttributeValues": {":n": {"N": "bob"}},
        }))
        .as_deref(),
        Some(NUMERIC_BOB)
    );
}

#[test]
fn enum_checks_sit_on_either_side_of_the_numbers() {
    assert_eq!(
        check(&with(bad_number(), "ReturnConsumedCapacity", json!("NOPE"))).as_deref(),
        Some(RCC_ENUM)
    );
    assert_eq!(
        check(&with(bad_number(), "Select", json!("NOPE"))).as_deref(),
        Some(NUMERIC_BOB)
    );
    // Both invalid: ReturnConsumedCapacity alone, not aggregated with Select.
    let both = with(
        with(json!({"TableName": "t"}), "Select", json!("NOPE")),
        "ReturnConsumedCapacity",
        json!("NOPE"),
    );
    assert_eq!(check(&both).as_deref(), Some(RCC_ENUM));
    // With the numbers valid, an invalid Select is reported.
    assert_eq!(
        check(&json!({"TableName": "t", "Select": "NOPE"})).as_deref(),
        Some(SELECT_ENUM)
    );
    // A valid request passes.
    assert!(
        check(&json!({
            "TableName": "t",
            "Select": "COUNT",
            "ReturnConsumedCapacity": "TOTAL",
            "Limit": 5,
            "FilterExpression": "a = :n",
            "ExpressionAttributeValues": {":n": {"N": "5"}},
        }))
        .is_none()
    );
}

#[test]
fn a_shape_fault_anywhere_in_the_body_is_reported_first() {
    // Measured 2026-10-25: a field of the wrong
    // JSON type in another field answers SerializationException ahead of the
    // range, mix and number checks.
    let shape_faults = [
        json!({"TableName": "t", "Limit": 0, "ExpressionAttributeValues": "x"}),
        json!({"TableName": "t", "Segment": -1, "TotalSegments": "2"}),
        with(bad_number(), "ExpressionAttributeNames", json!("x")),
        json!({"TableName": "t", "AttributesToGet": {"a": 1}, "ProjectionExpression": "a"}),
        json!({"TableName": "t", "ScanFilter": [1], "FilterExpression": "a = :n",
               "ExpressionAttributeValues": {":n": {"N": "1"}}}),
        json!({"TableName": "t", "Limit": 0, "Select": 5}),
        // Measured 2026-11-23: the shape fault after a value the service
        // cannot read is still found, in either member order.
        json!({"TableName": "t", "Limit": 0, "ExpressionAttributeValues": {":u": {"X": "1"}},
               "Select": 5}),
        json!({"TableName": "t", "Select": 5, "ExpressionAttributeValues": {":u": {"X": "1"}},
               "Limit": 0}),
    ];
    for body in shape_faults {
        assert!(
            matches!(
                validate_scan_request_body(&body),
                Err(DynamoDbError::SerializationException(_))
            ),
            "{body}"
        );
    }
    // A string enum that is not a member is the checks' answer (not a shape
    // fault), and a ValidationException the deserializer raises (an empty NS)
    // does not preempt a check.
    assert_eq!(
        check(&with(
            with(bad_number(), "Limit", json!(0)),
            "Select",
            json!("NOPE")
        ))
        .as_deref(),
        Some(&*format!("1 validation error detected: {LIMIT_RANGE}"))
    );
    assert_eq!(
        check(&json!({
            "TableName": "t", "Limit": 0,
            "ExpressionAttributeValues": {":s": {"NS": []}},
        }))
        .as_deref(),
        Some(&*format!("1 validation error detected: {LIMIT_RANGE}"))
    );
    // A body that passes every check is left to the handler's deserializer: a
    // string Limit is not a range fault here.
    assert!(check(&json!({"TableName": "t", "Limit": "0"})).is_none());
}

// Measured 2026-12-18 (us-east-1, each body twice) with a table ARN whose
// table name is `ab`, and an empty filter beside a number that is not one.
#[test]
fn a_short_table_arn_name_comes_after_the_ranges_and_ahead_of_the_other_checks() {
    let arn = "arn:aws:dynamodb:us-east-1:123456789012:table/ab";
    let arn_text = format!(
        "1 validation error detected: Value '{arn}' at 'tableName' failed to satisfy \
         constraint: Table name of ARN must have length greater than or equal to 3"
    );
    let unreadable =
        json!({"FilterExpression": "x = :x", "ExpressionAttributeValues": {":x": {"X": "1"}}});
    let rows = [
        (json!({}), arn_text.clone()),
        (json!({"Select": "NOPE"}), arn_text.clone()),
        (
            json!({"AttributesToGet": ["a"], "ProjectionExpression": "a"}),
            arn_text.clone(),
        ),
        (json!({"ExpressionAttributeNames": {}}), arn_text.clone()),
        (
            json!({"ExpressionAttributeValues": {":n": {"N": "bob"}}}),
            arn_text.clone(),
        ),
        (
            json!({"ExpressionAttributeValues": {":s": {"NS": ["1", "1"]}}}),
            arn_text.clone(),
        ),
        (json!({"FilterExpression": ""}), arn_text.clone()),
        (unreadable.clone(), arn_text.clone()),
        (
            with(
                unreadable,
                "ScanFilter",
                json!({"a": {"ComparisonOperator": "NOT_NULL"}}),
            ),
            arn_text.clone(),
        ),
        (
            json!({"Limit": 0, "ReturnConsumedCapacity": "NOPE"}),
            format!("1 validation error detected: {LIMIT_RANGE}"),
        ),
        (
            json!({"Select": "NOPE", "ReturnConsumedCapacity": "NOPE", "FilterExpression": "x = :x",
                   "ExpressionAttributeValues": {":x": {}}}),
            "2 validation errors detected: Value 'NOPE' at 'select' failed to satisfy constraint: \
             Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, \
             ALL_PROJECTED_ATTRIBUTES]; Value 'NOPE' at 'returnConsumedCapacity' failed to \
             satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
                .to_owned(),
        ),
    ];
    for (extra, expected) in rows {
        let mut body = extra.clone();
        body["TableName"] = json!(arn);
        assert_eq!(check(&body), Some(expected), "{extra}");
    }
    let empty_filter = json!({"TableName": "t", "FilterExpression": "",
                              "ExpressionAttributeValues": {":v": {"N": "abc"}}});
    assert_eq!(
        check(&empty_filter).as_deref(),
        Some("The parameter cannot be converted to a numeric value: abc")
    );
    // An invalid Select waits for the handler's empty filter refusal.
    assert!(check(&json!({"TableName": "t", "FilterExpression": "", "Select": "NOPE"})).is_none());
}

// The measured rows stay in two data tables.
#[allow(clippy::too_many_lines)]
#[test]
fn names_sets_and_unreadable_values_are_reported_in_the_measured_order() {
    let select_bad = "1 validation error detected: Value 'bad' at 'select' failed to satisfy \
                      constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, \
                      ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]";
    let null_beside_select = |value: Value| {
        json!({"TableName": "t", "FilterExpression": "attribute_exists(a) OR a = :v",
               "ExpressionAttributeValues": {":v": value}, "Select": "bad"})
    };
    // Measured 2026-11-19 and 2026-11-23 (us-east-1, each body twice), except
    // where a row says otherwise.
    let rows = [
        (
            "names key ahead of the number",
            with(bad_number(), "ExpressionAttributeNames", json!({"a": "b"})),
            "ExpressionAttributeNames contains invalid key: Syntax error; key: \"a\"",
        ),
        (
            "empty names map ahead of the number",
            with(bad_number(), "ExpressionAttributeNames", json!({})),
            "ExpressionAttributeNames must not be empty",
        ),
        (
            "empty name ahead of the number",
            with(bad_number(), "ExpressionAttributeNames", json!({"#a": ""})),
            "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a",
        ),
        (
            "names key ahead of a duplicate NS member",
            json!({"TableName": "t", "ExpressionAttributeNames": {"a": "b"},
                   "ExpressionAttributeValues": {":d": {"NS": ["1", "1"]}}}),
            "ExpressionAttributeNames contains invalid key: Syntax error; key: \"a\"",
        ),
        // The service answers `One or more parameter values were invalid:
        // Input collection contains duplicates.` for an NS (#1360).
        (
            "duplicate NS member ahead of Select",
            json!({"TableName": "t", "Select": "NOPE", "FilterExpression": "a = :d",
                   "ExpressionAttributeValues": {":d": {"NS": ["1", "1"]}}}),
            "One or more parameter values were invalid: Input collection [1, 1] contains duplicates.",
        ),
        (
            "empty NS ahead of Select",
            json!({"TableName": "t", "Select": "NOPE",
                   "ExpressionAttributeValues": {":d": {"NS": []}}}),
            "One or more parameter values were invalid: An number set  may not be empty",
        ),
        (
            "null beside Select",
            null_beside_select(Value::Null),
            select_bad,
        ),
        (
            "L with a null beside Select",
            null_beside_select(json!({"L": [null]})),
            select_bad,
        ),
        (
            "S null beside Select",
            null_beside_select(json!({"S": null})),
            select_bad,
        ),
        (
            "both enums beside {}",
            json!({"TableName": "t", "Select": "BAD", "ReturnConsumedCapacity": "BAD",
                   "FilterExpression": "a = :a", "ExpressionAttributeValues": {":a": {}}}),
            "2 validation errors detected: Value 'BAD' at 'select' failed to satisfy \
                 constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, \
                 ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]; Value 'BAD' at \
                 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum \
                 value set: [INDEXES, TOTAL, NONE]",
        ),
        (
            "ScanFilter mix beside {\"X\": \"1\"}",
            json!({"TableName": "t", "ScanFilter": {"a": {"ComparisonOperator": "EQ",
                   "AttributeValueList": [{"S": "x"}]}}, "FilterExpression": "a = :x",
                   "ExpressionAttributeValues": {":x": {"X": "1"}}}),
            MIX_SCAN_FILTER,
        ),
        // The service names `:n` here (`... numeric value: bob for key :n`);
        // it picks among faulty values by an order of its own (#1013).
        (
            "{} beside N bob",
            json!({"TableName": "t", "FilterExpression": "a = :a OR a = :n",
                   "ExpressionAttributeValues": {":a": {}, ":n": {"N": "bob"}}}),
            "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is \
                 empty, must contain exactly one of the supported datatypes for key :a",
        ),
        (
            "X 1 beside a filter that does not read it",
            json!({"TableName": "t", "FilterExpression": "attribute_exists(a)",
                   "ExpressionAttributeValues": {":x": {"X": "1"}}}),
            "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is \
                 empty, must contain exactly one of the supported datatypes for key :x",
        ),
        (
            "Segment 1.5 beside Select",
            json!({"TableName": "t", "Segment": 1.5, "TotalSegments": 2, "Select": "NOPE"}),
            SELECT_ENUM,
        ),
        (
            "TotalSegments 2.5 beside Select",
            json!({"TableName": "t", "Segment": 0, "TotalSegments": 2.5, "Select": "NOPE"}),
            SELECT_ENUM,
        ),
    ];
    for (row, body, expected) in rows {
        assert_eq!(check(&body).as_deref(), Some(expected), "{row}");
    }
    // Of the values the service cannot read as one type, the first in the
    // order of a Java `HashMap` of the values is named (measured 2026-12-18,
    // each body twice, the members in the order written). In 4 buckets `:b`,
    // `:j` and `:z` are in bucket 0, `:c` in 1, `:p` in 2 and `:a` in 3.
    let (p, x) = (json!({"S": "p0"}), json!({"X": "1"}));
    let (pab, abc) = ("pk IN (:p, :a, :b)", "pk IN (:a, :b, :c)");
    for (filter, values, key) in [
        (pab, json!({":p": p, ":b": {}, ":a": x}), ":b"),
        (pab, json!({":p": p, ":a": x, ":b": {}}), ":b"),
        (pab, json!({":p": p, ":a": {}, ":b": x}), ":b"),
        (pab, json!({":p": p, ":b": x, ":a": {}}), ":b"),
        ("pk IN (:a, :b)", json!({":b": {}, ":a": x}), ":b"),
        ("pk IN (:a, :b)", json!({":a": x, ":b": {}}), ":b"),
        ("pk IN (:a, :b)", json!({":a": {}, ":b": x}), ":b"),
        ("pk IN (:a, :b)", json!({":b": x, ":a": {}}), ":b"),
        ("pk IN (:a, :z)", json!({":a": {}, ":z": x}), ":z"),
        ("pk IN (:a, :z)", json!({":z": x, ":a": {}}), ":z"),
        ("pk IN (:a, :z)", json!({":a": x, ":z": {}}), ":z"),
        ("pk IN (:a, :z)", json!({":z": {}, ":a": x}), ":z"),
        ("pk IN (:a, :j)", json!({":a": {}, ":j": {}}), ":j"),
        ("pk IN (:a, :j)", json!({":j": {}, ":a": {}}), ":j"),
        (abc, json!({":a": {}, ":b": {}, ":c": {}}), ":b"),
        (abc, json!({":c": {}, ":b": {}, ":a": {}}), ":b"),
    ] {
        let body = json!({"TableName": "t", "FilterExpression": filter,
                          "ExpressionAttributeValues": values});
        assert_eq!(
            check(&body),
            Some(format!(
                "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is \
                 empty, must contain exactly one of the supported datatypes for key {key}"
            )),
            "{values}"
        );
    }
}

#[test]
fn unicode_decimal_digits_pass_the_number_check() {
    // Measured 2026-10-25: fullwidth and Arabic-Indic digits are read as digits, thirty nine
    // Devanagari ones answer the 38 digit message, a superscript, a fraction, a
    // fullwidth minus and a fullwidth full stop are refused with the value as
    // sent.
    for raw in ["\u{ff11}", "\u{661}", "\u{ff17}", "\u{ff11}e2"] {
        assert!(
            check(&with(
                bad_number(),
                "ExpressionAttributeValues",
                json!({":n": {"N": raw}})
            ))
            .is_none(),
            "{raw:?}"
        );
    }
    assert!(
        check(&json!({
            "TableName": "t", "FilterExpression": "a = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}, ":s": {"NS": ["1", "\u{ff12}"]}},
        }))
        .is_none()
    );
    assert_eq!(
        check(&with(
            bad_number(),
            "ExpressionAttributeValues",
            json!({":n": {"N": "\u{967}".repeat(39)}})
        ))
        .as_deref(),
        Some("Attempting to store more than 38 significant digits in a Number")
    );
    for raw in ["\u{b2}", "\u{bd}", "\u{ff0d}1", "1\u{ff0e}5"] {
        assert_eq!(
            check(&with(
                bad_number(),
                "ExpressionAttributeValues",
                json!({":n": {"N": raw}})
            ))
            .as_deref(),
            Some(format!("The parameter cannot be converted to a numeric value: {raw}").as_str()),
            "{raw:?}"
        );
    }
}

#[test]
fn a_value_the_service_cannot_read_beside_maps_no_expression_reads_answers_the_usage_text() {
    // Measured 2026-12-24 (each request twice): the value sits in
    // ExpressionAttributeValues or in ExclusiveStartKey or a ScanFilter list.
    let usage = "ExpressionAttributeValues can only be specified when using expressions: \
                 FilterExpression is null";
    let names = "ExpressionAttributeNames can only be specified when using expressions";
    for body in [
        json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {}}}),
        json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x", "Z": "1"}}}),
        json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x"}},
               "ExclusiveStartKey": {"pk": {}}}),
        json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x"}},
               "ExclusiveStartKey": {"pk": null}}),
        json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x"}},
               "ScanFilter": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [null]}}}),
        json!({"TableName": "tbl", "ProjectionExpression": "a",
               "ExpressionAttributeValues": {":v": {}}}),
    ] {
        assert_eq!(check(&body).as_deref(), Some(usage), "{body}");
    }
    // The names text first, for an empty map and a bad key too.
    for map in [json!({}), json!({"a": "b"}), json!({"#a": "a"})] {
        let body = json!({"TableName": "tbl", "ExpressionAttributeNames": map,
                          "ExpressionAttributeValues": {":v": {}}});
        assert_eq!(check(&body).as_deref(), Some(names), "{body}");
    }
    // A FilterExpression, even an empty one, reads the values: the text of
    // the value stays.
    for filter in ["a = :v", ""] {
        let body = json!({"TableName": "tbl", "FilterExpression": filter,
                          "ExpressionAttributeValues": {":v": {}}});
        let text = check(&body).unwrap_or_default();
        assert!(text.contains("contains invalid value"), "{filter}: {text}");
    }
    // An unreadable start key beside no maps keeps its own answer.
    assert_eq!(
        check(&json!({"TableName": "tbl", "ExclusiveStartKey": {"pk": {}}})),
        None
    );
}

/// Members the service checks ahead of the unused maps (measured 2026-12-24
/// and 2026-12-31, each request twice: these answer their own text where a
/// value it cannot read beside an unused map answers the usage text). Each
/// request keeps the answer it had.
fn members_checked_first() -> Vec<(&'static str, Value)> {
    let missing_operator = json!({"a": {"AttributeValueList": [{}]}});
    vec![
        ("ConditionalOperator", json!("XOR")),
        ("AttributesToGet", json!([])),
        (
            "ScanFilter",
            json!({"a": {"ComparisonOperator": "eq", "AttributeValueList": [{"S": "x"}]}}),
        ),
        ("ScanFilter", missing_operator),
        ("TableName", json!("ab")),
        ("TableName", json!("t".repeat(256))),
        ("TableName", Value::Null),
    ]
}

/// `body` with `member` set to `value`, or removed for a null.
fn with_member(mut body: Value, member: &str, value: &Value) -> Value {
    let map = body.as_object_mut().unwrap();
    if value.is_null() {
        map.remove(member);
    } else {
        map.insert(member.to_owned(), value.clone());
    }
    body
}

#[test]
fn a_member_the_service_checks_ahead_of_the_unused_maps_keeps_its_older_answer() {
    let operator_bad = "1 validation error detected: Value 'XOR' at 'conditionalOperator' \
                        failed to satisfy constraint: Member must satisfy enum value set: [OR, AND]";
    let empty_value = "ExpressionAttributeValues contains invalid value: Supplied AttributeValue \
                       is empty, must contain exactly one of the supported datatypes for key :v";
    for (member, value) in members_checked_first() {
        // A bad start key: the checks pass and the handler answers the key.
        let body = with_member(
            json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x"}},
                   "ExclusiveStartKey": {"pk": {}}}),
            member,
            &value,
        );
        assert_eq!(check(&body), None, "{body}");
        // A missing TableName with a fault found here is a shape fault, as on
        // main.
        if member == "TableName" && value.is_null() {
            continue;
        }
        // With a Limit of 0, the usual Limit text.
        let body = with_member(body, "Limit", &json!(0));
        assert_eq!(check(&body).as_deref(), Some(LIMIT_BELOW_ONE), "{body}");
        // A value in ExpressionAttributeValues: the text of the value, or
        // the counted operator clause main gives for XOR.
        let body = with_member(
            json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {}}}),
            member,
            &value,
        );
        let expected = if member == "ConditionalOperator" {
            operator_bad
        } else {
            empty_value
        };
        assert_eq!(check(&body).as_deref(), Some(expected), "{body}");
    }
}

#[test]
fn a_filter_with_no_operator_beside_a_value_it_cannot_read_is_not_a_shape_fault() {
    let body = json!({"TableName": "tbl", "Limit": 0,
                      "ScanFilter": {"a": {"AttributeValueList": [{}]}}});
    assert_eq!(check(&body).as_deref(), Some(LIMIT_BELOW_ONE));
}

#[test]
fn a_value_the_deserializer_refuses_keeps_the_usual_order() {
    // Measured 2026-12-31 (each request twice) with a start key `pk` of
    // `{"NULL": false}`.
    let key = json!({"pk": {"NULL": false}});
    let usage = "ExpressionAttributeValues can only be specified when using expressions";
    let base = |extra: Value| {
        let mut body = json!({"TableName": "tbl", "ExclusiveStartKey": key});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        body
    };
    let rows = [
        (
            json!({"ExpressionAttributeValues": {}}),
            Some("ExpressionAttributeValues must not be empty"),
        ),
        (
            json!({"ExpressionAttributeNames": {}}),
            Some("ExpressionAttributeNames must not be empty"),
        ),
        (
            json!({"ExpressionAttributeNames": {"a": "b"}, "ExpressionAttributeValues": {":v": {"S": "x"}}}),
            Some("ExpressionAttributeNames contains invalid key: Syntax error; key: \"a\""),
        ),
        (
            json!({"ExpressionAttributeValues": {":v": {"S": "x"}}, "Limit": 0}),
            Some(LIMIT_BELOW_ONE),
        ),
        (
            json!({"ExpressionAttributeValues": {":v": {"S": "x"}}, "Select": "NOPE",
                   "ReturnConsumedCapacity": "NOPE"}),
            Some(RCC_ENUM),
        ),
        (
            json!({"ExpressionAttributeValues": {":v": {"S": "x"}}, "Select": "NOPE"}),
            Some(usage),
        ),
    ];
    for (extra, expected) in rows {
        let body = base(extra);
        assert_eq!(check(&body).as_deref(), expected, "{body}");
    }
}

#[test]
fn a_scan_does_not_read_the_values_of_a_query_filter_or_key_conditions() {
    // Measured 2026-12-24 (each request twice): the service answers the
    // usage text with no suffix, which these checks leave to the handler.
    for member in ["QueryFilter", "KeyConditions"] {
        let body = json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x"}},
                          member: {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}});
        assert_eq!(check(&body), None, "{member}");
    }
}

#[test]
fn a_value_the_deserializer_refuses_in_a_start_key_answers_the_text_without_the_suffix() {
    // Measured 2026-12-24 (each request twice).
    let usage = "ExpressionAttributeValues can only be specified when using expressions";
    for value in [
        json!({"NULL": false}),
        json!({"NS": []}),
        json!({"SS": ["a", "a"]}),
    ] {
        let body = json!({"TableName": "tbl", "ExpressionAttributeValues": {":v": {"S": "x"}},
                          "ExclusiveStartKey": {"pk": value}});
        assert_eq!(check(&body).as_deref(), Some(usage), "{value}");
    }
}

#[test]
fn a_refused_value_leaves_the_operator_enums_to_the_usage_text() {
    // Measured 2026-12-31 (each request twice) with a start key `pk` of
    // `{"NULL": false}` and `{":v": {"S": "p0"}}`: the operator enums answer
    // the usage text, and the members before them their own text.
    let usage = "ExpressionAttributeValues can only be specified when using expressions";
    let condition = |condition: Value| json!({"ScanFilter": {"a": condition}});
    let rows = [
        (json!({"ConditionalOperator": "XOR"}), usage),
        (
            condition(json!({"ComparisonOperator": "FOO", "AttributeValueList": [{"S": "p0"}]})),
            usage,
        ),
        (condition(json!({"AttributeValueList": [{"S": "p0"}]})), ""),
        (json!({"AttributesToGet": []}), ""),
        (json!({"TableName": "ab"}), ""),
        (
            json!({"TableName": "arn:aws:dynamodb:us-east-1:111122223333:table/ab"}),
            "Table name of ARN must have length greater than or equal to 3",
        ),
    ];
    for (extra, text) in rows {
        let mut body = json!({"TableName": "tbl", "ExclusiveStartKey": {"pk": {"NULL": false}},
                              "ExpressionAttributeValues": {":v": {"S": "p0"}}});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let got = check(&body);
        // An empty text marks a member that a later check refuses with its
        // own text, as the service does.
        if text.is_empty() {
            assert_eq!(got, None, "{body}");
        } else {
            let got = got.unwrap_or_default();
            assert!(got.contains(text), "{body}: {got}");
        }
    }
}

#[test]
fn a_short_table_name_in_an_arn_beside_a_null_value_answers_the_arn_text() {
    // Measured 2026-12-31 (each request twice): a null in the start key or a
    // `ScanFilter` list beside an unused map, with an ARN table name of 0 to 2
    // characters, answers the ARN length text, not a shape fault.
    let list =
        |value: Value| json!({"a": {"ComparisonOperator": "EQ", "AttributeValueList": [value]}});
    for table in ["", "a", "ab"] {
        for (member, value) in [
            ("ExclusiveStartKey", json!({"pk": null})),
            ("ScanFilter", list(Value::Null)),
            ("ScanFilter", list(json!({"S": null}))),
        ] {
            for (map, unused) in [
                ("ExpressionAttributeValues", json!({":v": {"S": "p0"}})),
                ("ExpressionAttributeNames", json!({"#a": "a"})),
            ] {
                let body = json!({
                    "TableName": format!("arn:aws:dynamodb:us-east-1:111122223333:table/{table}"),
                    member: value, map: unused});
                let message = check(&body).unwrap();
                assert!(
                    message
                        .ends_with("Table name of ARN must have length greater than or equal to 3"),
                    "{body}: {message}"
                );
            }
        }
    }
}
