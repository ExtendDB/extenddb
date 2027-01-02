// SPDX-License-Identifier: Apache-2.0

//! Tests for a `Query` whose `ExpressionAttributeValues` holds a value the
//! service cannot read as one type.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::tests::{
    EMPTY, INVALID_KEY, INVALID_VALUE, LIMIT_ZERO, MIX, NULL, NUMERIC_BOB, RCC_BAD, SELECT_BAD,
    SEVERAL, body_with, message, one_error,
};
use super::validate_query_request_body;

#[test]
fn a_value_the_service_cannot_read_as_one_type_is_named_with_its_placeholder() {
    // Measured 2026-11-11, each value alone beside `:p = {"S": "x"}`.
    for (value, reason) in [
        (json!({"X": "1"}), EMPTY.to_owned()),
        (Value::Null, NULL.to_owned()),
        (json!({}), EMPTY.to_owned()),
        (json!({"S": "a", "N": "1"}), SEVERAL.to_owned()),
        (json!({"L": [{"X": "1"}]}), EMPTY.to_owned()),
        (json!({"L": [null]}), NULL.to_owned()),
        (json!({"L": [{}]}), EMPTY.to_owned()),
        (json!({"L": [{"S": "a", "N": "1"}]}), SEVERAL.to_owned()),
        (json!({"L": [{"S": "a"}, {"X": "1"}]}), EMPTY.to_owned()),
        (json!({"M": {"k": {"X": "1"}}}), EMPTY.to_owned()),
        (json!({"M": {"k": {}}}), EMPTY.to_owned()),
        (json!({"M": {"k": null}}), format!("{NULL}: k is null")),
        (
            json!({"M": {"k": {"M": {"j": null}}}}),
            format!("{NULL}: j is null"),
        ),
        (json!({"M": {"k": {"L": [null]}}}), NULL.to_owned()),
        (
            json!({"L": [{"M": {"k": null}}]}),
            format!("{NULL}: k is null"),
        ),
        // The first fault in document order.
        (
            json!({"L": [{"N": "bob"}, {"X": "1"}]}),
            NUMERIC_BOB.to_owned(),
        ),
        (json!({"L": [{"X": "1"}, {"N": "bob"}]}), EMPTY.to_owned()),
    ] {
        let body = body_with(json!({":p": {"S": "x"}, ":z": value}), json!({}));
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(format!("{INVALID_VALUE}{reason} for key :z")),
            "{value}"
        );
    }
}

#[test]
fn a_number_fault_in_a_value_with_several_types_is_named_ahead_of_the_several_types_text() {
    // Measured 2026-11-19, each value beside `:p = {"S": "x"}`: the service
    // reads every payload, N ahead of NS, NS and M ahead of L, whatever order
    // the request wrote them in, and answers the more than one datatypes text
    // only when no payload has a fault. Measured 2026-11-24 the same way: an
    // empty set and a set with a duplicate member are faults too, SS ahead
    // of the numbers, NS after its own numbers and ahead of BS and L.
    let numeric =
        |text: &str| format!("The parameter cannot be converted to a numeric value: {text}");
    let invalid = |text: &str| format!("One or more parameter values were invalid: {text}");
    let ss_dup = invalid("Input collection [a, a] contains duplicates.");
    let ns_dup = "Input collection contains duplicates".to_owned();
    for (value, reason) in [
        (json!({"N": "bob", "S": "x"}), numeric("bob")),
        (json!({"N": "1", "S": "x"}), SEVERAL.to_owned()),
        (
            json!({"N": "", "S": "x"}),
            "The parameter cannot be converted to a numeric value".to_owned(),
        ),
        (
            json!({"N": "1e200", "S": "x"}),
            "Number overflow. Attempting to store a number with magnitude larger than \
             supported range"
                .to_owned(),
        ),
        (json!({"NS": ["bob"], "S": "x"}), numeric("bob")),
        (json!({"BOOL": true, "N": "bob"}), numeric("bob")),
        (json!({"S": "x", "N": "bob", "X": "1"}), numeric("bob")),
        (json!({"L": [{"N": "bob", "S": "x"}]}), numeric("bob")),
        (json!({"S": "x", "L": [{"N": "bob"}]}), numeric("bob")),
        (json!({"S": "x", "M": {"a": {"N": "bob"}}}), numeric("bob")),
        (json!({"S": "x", "L": [{"X": "1"}]}), EMPTY.to_owned()),
        (json!({"S": "x", "L": [null]}), NULL.to_owned()),
        (json!({"N": "aaa", "NS": ["bbb"]}), numeric("aaa")),
        (json!({"N": "bbb", "L": [{"N": "aaa"}]}), numeric("bbb")),
        (json!({"NS": ["aaa"], "L": [{"N": "bbb"}]}), numeric("aaa")),
        (
            json!({"M": {"k": {"N": "aaa"}}, "L": [{"N": "bbb"}]}),
            numeric("aaa"),
        ),
        (json!({"SS": ["a", "a"], "N": "1"}), ss_dup.clone()),
        (json!({"SS": ["a", "a"], "N": "bob"}), ss_dup.clone()),
        (json!({"SS": ["a", "a"], "X": "1"}), ss_dup.clone()),
        (json!({"SS": ["a", "a"], "L": [null]}), ss_dup.clone()),
        (json!({"S": "x", "L": [{"SS": ["a", "a"]}]}), ss_dup),
        (json!({"NS": ["1", "1"], "S": "x"}), ns_dup.clone()),
        (json!({"NS": ["1", "1"], "N": "bob"}), numeric("bob")),
        (
            json!({"NS": ["1", "1"], "L": [{"N": "bob"}]}),
            ns_dup.clone(),
        ),
        (json!({"NS": ["bob", "bob"], "S": "x"}), numeric("bob")),
        (json!({"NS": ["1", "1"], "BS": ["YQ==", "YQ=="]}), ns_dup),
        (
            json!({"BS": ["YQ==", "YQ=="], "N": "1"}),
            invalid("Input collection [YQ==, YQ==]of type BS contains duplicates."),
        ),
        (json!({"BS": ["YQ==", "YQ=="], "N": "bob"}), numeric("bob")),
        (
            json!({"SS": [], "N": "1"}),
            invalid("An string set  may not be empty"),
        ),
        (
            json!({"NS": [], "S": "x"}),
            invalid("An number set  may not be empty"),
        ),
        (
            json!({"BS": [], "N": "1"}),
            invalid("Binary sets should not be empty"),
        ),
    ] {
        let body = body_with(json!({":p": {"S": "x"}, ":z": value}), json!({}));
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(format!("{INVALID_VALUE}{reason} for key :z")),
            "{value}"
        );
    }
    // Such a value still takes the order of a value the service cannot read.
    let body = body_with(
        json!({":p": {"S": "x"}, ":z": {"N": "bob", "S": "x"}}),
        json!({"Limit": 0}),
    );
    assert_eq!(
        message(validate_query_request_body(&body)),
        Some(one_error(LIMIT_ZERO))
    );
}

#[test]
fn numbers_beside_a_value_the_service_cannot_read_are_wrapped_and_echoed_as_sent() {
    // Measured 2026-11-11 beside `:a = {"S": "a", "X": "1"}`, which the service
    // reads as an S: the numeric texts are wrapped with the placeholder, the
    // value is echoed without folding its digits, an empty N has no colon, and
    // a decimal digit below U+10000 still counts as a digit.
    let numeric = "The parameter cannot be converted to a numeric value";
    for (value, reason) in [
        (json!({"N": "bob"}), format!("{numeric}: bob")),
        (json!({"N": ""}), numeric.to_owned()),
        (json!({"NS": ["1", "bob"]}), format!("{numeric}: bob")),
        (json!({"L": [{"N": "bob"}]}), format!("{numeric}: bob")),
        (
            json!({"N": "\u{ff11}bob"}),
            format!("{numeric}: \u{ff11}bob"),
        ),
        (json!({"N": "\u{1d7cf}"}), format!("{numeric}: \u{1d7cf}")),
        (
            json!({"N": "1e200"}),
            "Number overflow. Attempting to store a number with magnitude larger than \
             supported range"
                .to_owned(),
        ),
        (
            json!({"N": "1".repeat(39)}),
            "Attempting to store more than 38 significant digits in a Number".to_owned(),
        ),
    ] {
        let body = body_with(
            json!({":p": {"S": "x"}, ":a": {"S": "a", "X": "1"}, ":u": value}),
            json!({}),
        );
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(format!("{INVALID_VALUE}{reason} for key :u")),
            "{value}"
        );
    }
    let body = body_with(
        json!({":p": {"S": "x"}, ":a": {"S": "a", "X": "1"}, ":u": {"N": "\u{ff11}"}}),
        json!({}),
    );
    assert!(validate_query_request_body(&body).is_ok());
}

#[test]
fn a_value_the_service_cannot_read_is_named_ahead_of_a_number_fault() {
    // Measured 2026-11-11: beside `:u = {"N": "bob"}`, the service names `:z`
    // or `:a` when it holds a value it cannot read as one type (28 of 28
    // requests for `:z = {"X": "1"}`), and names `:u` when the other value has
    // no fault of its own. Measured 2026-12-18, each body twice: of several
    // values it cannot read, it names the first in the order of a Java
    // `HashMap` of the values. In 4 buckets `:b` and `:z` are in bucket 0,
    // `:p` in 2 and `:a` in 3. In 8, `:b` is in 0, `:c` in 1 and `:a` in 7.
    for (value, reason) in [
        (json!({"X": "1"}), EMPTY.to_owned()),
        (Value::Null, NULL.to_owned()),
        (json!({}), EMPTY.to_owned()),
        (json!({"S": "a", "N": "1"}), SEVERAL.to_owned()),
        (json!({"L": [{"X": "1"}]}), EMPTY.to_owned()),
        (json!({"L": [null]}), NULL.to_owned()),
        (json!({"L": [{}]}), EMPTY.to_owned()),
        (json!({"L": [{"S": "a", "N": "1"}]}), SEVERAL.to_owned()),
        (json!({"M": {"k": {"X": "1"}}}), EMPTY.to_owned()),
        (json!({"M": {"k": null}}), format!("{NULL}: k is null")),
        (json!({"L": [{"S": "a"}, {"X": "1"}]}), EMPTY.to_owned()),
        (
            json!({"L": [{"N": "bob"}, {"X": "1"}]}),
            NUMERIC_BOB.to_owned(),
        ),
        (json!({"L": [{"X": "1"}, {"N": "bob"}]}), EMPTY.to_owned()),
    ] {
        let body = body_with(
            json!({":p": {"S": "x"}, ":u": {"N": "bob"}, ":z": value}),
            json!({}),
        );
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(format!("{INVALID_VALUE}{reason} for key :z")),
            "{value}"
        );
    }
    for (value, reason) in [
        (json!({"X": "1"}), EMPTY),
        (Value::Null, NULL),
        (json!({}), EMPTY),
        (json!({"S": "a", "N": "1"}), SEVERAL),
        (json!({"L": [{"X": "1"}]}), EMPTY),
    ] {
        let body = body_with(
            json!({":p": {"S": "x"}, ":a": value, ":u": {"N": "bob"}}),
            json!({}),
        );
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(format!("{INVALID_VALUE}{reason} for key :a")),
            "{value}"
        );
    }
    let filter = |list: &str| json!({"FilterExpression": format!("x IN ({list})")});
    for (values, extra, reason, key) in [
        (
            json!({":p": {"S": "x"}, ":u": {"N": "bob"}, ":z": {"S": "a", "X": "1"}}),
            json!({}),
            NUMERIC_BOB,
            ":u",
        ),
        (
            json!({":p": {"S": "x"}, ":a": {"S": "a", "X": "1"}, ":u": {"N": "bob"}}),
            json!({}),
            NUMERIC_BOB,
            ":u",
        ),
        (
            json!({":p": {"S": "x"}, ":a": {"X": "1"}, ":b": null}),
            json!({}),
            NULL,
            ":b",
        ),
        (
            json!({":p": {"S": "x"}, ":a": null, ":b": {"X": "1"}}),
            json!({}),
            EMPTY,
            ":b",
        ),
        (
            json!({":p": {"S": "p0"}, ":a": {}, ":b": {"X": "1"}}),
            filter(":a, :b"),
            EMPTY,
            ":b",
        ),
        (
            json!({":p": {"S": "p0"}, ":b": {}, ":a": {"X": "1"}}),
            filter(":a, :b"),
            EMPTY,
            ":b",
        ),
        (
            json!({":p": {"S": "p0"}, ":a": {}, ":z": {"X": "1"}}),
            filter(":a, :z"),
            EMPTY,
            ":z",
        ),
        (
            json!({":p": {"S": "p0"}, ":a": {}, ":b": {}, ":c": {}}),
            filter(":a, :b, :c"),
            EMPTY,
            ":b",
        ),
    ] {
        let body = body_with(values.clone(), extra);
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(format!("{INVALID_VALUE}{reason} for key {key}")),
            "{values}"
        );
    }
}

#[test]
fn beside_a_value_the_service_cannot_read_the_enums_and_limit_are_reported_together() {
    // Measured 2026-11-11 beside `:z = {"X": "1"}`: Select, then
    // ReturnConsumedCapacity, then Limit, in one message, ahead of the
    // parameter mix; the mix ahead of the values.
    let values = json!({":p": {"S": "x"}, ":u": {"N": "bob"}, ":z": {"X": "1"}});
    for (extra, expected) in [
        (json!({"Limit": 0}), one_error(LIMIT_ZERO)),
        (
            json!({"Limit": -1}),
            one_error(&LIMIT_ZERO.replace("'0'", "'-1'")),
        ),
        (json!({"Select": "bad"}), one_error(SELECT_BAD)),
        (json!({"ReturnConsumedCapacity": "bad"}), one_error(RCC_BAD)),
        (
            json!({"Limit": 0, "ReturnConsumedCapacity": "bad"}),
            format!("2 validation errors detected: {RCC_BAD}; {LIMIT_ZERO}"),
        ),
        (
            json!({"Limit": 0, "Select": "bad", "AttributesToGet": ["a"]}),
            format!("2 validation errors detected: {SELECT_BAD}; {LIMIT_ZERO}"),
        ),
        (
            json!({"Limit": 0, "ReturnConsumedCapacity": "bad", "Select": "bad"}),
            format!("3 validation errors detected: {SELECT_BAD}; {RCC_BAD}; {LIMIT_ZERO}"),
        ),
        (json!({"AttributesToGet": ["a"]}), MIX.to_owned()),
    ] {
        let body = body_with(values.clone(), extra.clone());
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(expected),
            "{extra}"
        );
    }
    // A null value takes the same path.
    let body = body_with(
        json!({":p": {"S": "x"}, ":z": null}),
        json!({"Limit": 0, "ReturnConsumedCapacity": "bad"}),
    );
    assert_eq!(
        message(validate_query_request_body(&body)),
        Some(format!(
            "2 validation errors detected: {RCC_BAD}; {LIMIT_ZERO}"
        ))
    );
}

const OPERATOR_BAD: &str = "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: \
    Member must satisfy enum value set: [OR, AND]";

#[test]
fn an_invalid_conditional_operator_is_counted_beside_a_value_the_service_cannot_read() {
    // Measured 2026-12-24 on DynamoDB in us-east-1, each request twice, beside
    // `:z = {"X": "1"}`: the clause comes after ReturnConsumedCapacity and
    // ahead of Limit, with the set as [OR, AND], ahead of the parameter mix.
    let values = json!({":p": {"S": "x"}, ":z": {"X": "1"}});
    for (extra, expected) in [
        (
            json!({"ConditionalOperator": "XOR"}),
            one_error(OPERATOR_BAD),
        ),
        (
            json!({"ConditionalOperator": "and"}),
            one_error(&OPERATOR_BAD.replace("XOR", "and")),
        ),
        (
            json!({"ConditionalOperator": "XOR", "Limit": 0}),
            format!("2 validation errors detected: {OPERATOR_BAD}; {LIMIT_ZERO}"),
        ),
        (
            json!({"ConditionalOperator": "XOR", "ReturnConsumedCapacity": "bad", "Limit": 0}),
            format!("3 validation errors detected: {RCC_BAD}; {OPERATOR_BAD}; {LIMIT_ZERO}"),
        ),
        (
            json!({"ConditionalOperator": "XOR", "Select": "bad", "ReturnConsumedCapacity": "bad",
                   "Limit": 0}),
            format!(
                "4 validation errors detected: {SELECT_BAD}; {RCC_BAD}; {OPERATOR_BAD}; \
                 {LIMIT_ZERO}"
            ),
        ),
        // Query has no segments: measured the same, each request twice.
        (
            json!({"ConditionalOperator": "XOR", "TotalSegments": 0, "Segment": -1}),
            one_error(OPERATOR_BAD),
        ),
        // A valid operator is not a fault: the mix answers, as before.
        (
            json!({"ConditionalOperator": "AND"}),
            MIX_OPERATOR.to_owned(),
        ),
    ] {
        let body = body_with(values.clone(), extra.clone());
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(expected),
            "{extra}"
        );
    }
    // A null value and a null name take the same path (measured 2026-12-24,
    // each request twice).
    for body in [
        body_with(
            json!({":p": {"S": "x"}, ":z": null}),
            json!({"ConditionalOperator": "XOR"}),
        ),
        body_with(
            json!({":p": {"S": "x"}}),
            json!({"ConditionalOperator": "XOR", "ExpressionAttributeNames": {"#a": null}}),
        ),
    ] {
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(one_error(OPERATOR_BAD)),
            "{body}"
        );
    }
}

#[test]
fn a_limit_outside_32_bits_is_named_saturated_beside_a_value_the_service_cannot_read() {
    // Measured 2026-12-24 on DynamoDB in us-east-1, each request twice.
    let values = json!({":p": {"S": "x"}, ":z": {"X": "1"}});
    for (limit, expected) in [
        (
            json!(-3_000_000_000_i64),
            format!(
                "2 validation errors detected: {OPERATOR_BAD}; Value '-2147483648' at 'limit' \
                 failed to satisfy constraint: Member must have value greater than or equal to 1"
            ),
        ),
        (json!(2_147_483_648_i64), one_error(OPERATOR_BAD)),
    ] {
        let body = body_with(
            values.clone(),
            json!({"ConditionalOperator": "XOR", "Limit": limit}),
        );
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(expected),
            "{limit}"
        );
    }
}

#[test]
fn the_legacy_parameters_beside_a_value_the_service_cannot_read_count_the_operator() {
    // Measured 2026-12-24 on DynamoDB in us-east-1, each request twice:
    // `KeyConditions` with an invalid operator and a `Limit` of 0.
    let body = json!({
        "TableName": "t",
        "KeyConditions": {"pk": {"AttributeValueList": [{"S": "x"}], "ComparisonOperator": "EQ"}},
        "ConditionalOperator": "XOR",
        "Limit": 0,
        "ExpressionAttributeValues": {":z": {"X": "1"}},
    });
    assert_eq!(
        message(validate_query_request_body(&body)),
        Some(format!(
            "2 validation errors detected: {OPERATOR_BAD}; {LIMIT_ZERO}"
        ))
    );
}

const MIX_OPERATOR: &str = "Can not use both expression and non-expression parameters in the \
    same request: Non-expression parameters: {ConditionalOperator} Expression parameters: \
    {KeyConditionExpression}";

#[test]
fn a_shape_fault_is_still_reported_ahead_of_a_value_the_service_cannot_read() {
    for extra in [
        json!({"Select": 5}),
        json!({"ExpressionAttributeNames": "x"}),
    ] {
        for value in [json!({"X": "1"}), Value::Null] {
            let body = body_with(json!({":p": {"S": "x"}, ":z": value}), extra.clone());
            assert!(
                matches!(
                    validate_query_request_body(&body),
                    Err(DynamoDbError::SerializationException(_))
                ),
                "{body}"
            );
        }
    }
}

#[test]
fn a_json_type_fault_inside_a_value_the_service_cannot_read_is_a_shape_fault() {
    // Measured 2026-11-11: each answers SerializationException.
    for (values, extra) in [
        (json!({":z": {"L": [null, "x"]}}), json!({})),
        (json!({":z": {"L": [{"X": "1"}, {"N": 5}]}}), json!({})),
        (json!({":z": {"S": 5, "X": "1"}}), json!({"Limit": 0})),
        (json!({":z": {"L": [null, {"B": "!!"}]}}), json!({})),
        (json!({":z": {"S": 5, "N": "1"}}), json!({"Limit": 0})),
        (json!({":z": {"L": [{"S": "a", "N": "1"}, "x"]}}), json!({})),
        (
            json!({":a": {"S": "a", "N": "1"}, ":b": {"N": 5}}),
            json!({}),
        ),
        (json!({":z": {"S": "a", "N": 1}}), json!({})),
    ] {
        let mut values = values;
        values[":p"] = json!({"S": "x"});
        let body = body_with(values, extra);
        assert!(
            matches!(
                validate_query_request_body(&body),
                Err(DynamoDbError::SerializationException(_))
            ),
            "{body}"
        );
    }
    // Two known descriptors with no JSON-type fault: the Limit text.
    let body = body_with(
        json!({":p": {"S": "x"}, ":z": {"S": "a", "N": "1"}}),
        json!({"Limit": 0}),
    );
    assert_eq!(
        message(validate_query_request_body(&body)),
        Some(one_error(LIMIT_ZERO))
    );
}

#[test]
fn a_type_descriptor_with_a_null_payload_counts_as_absent() {
    // Measured 2026-11-19 on Query, each body twice: the service reads a null
    // payload as no payload, so `{"S": null}` is a value it cannot read as one
    // type, and the request takes that order of checks.
    let empty = format!("{INVALID_VALUE}{EMPTY} for key :v");
    for (value, extra, expected) in [
        (json!({"S": null}), json!({}), empty.clone()),
        (json!({"N": null}), json!({}), empty.clone()),
        (json!({"L": [{"S": null}]}), json!({}), empty),
        (
            json!({"S": null, "N": "bob"}),
            json!({}),
            format!("{INVALID_VALUE}{NUMERIC_BOB} for key :v"),
        ),
        (
            json!({"S": null}),
            json!({"Select": "bad"}),
            one_error(SELECT_BAD),
        ),
        (
            json!({"S": null}),
            json!({"Limit": 0}),
            one_error(LIMIT_ZERO),
        ),
        (
            json!({"S": null}),
            json!({"Select": "bad", "Limit": 0}),
            format!("2 validation errors detected: {SELECT_BAD}; {LIMIT_ZERO}"),
        ),
        (
            json!({"S": null}),
            json!({"ReturnConsumedCapacity": "bad"}),
            one_error(RCC_BAD),
        ),
        (
            json!({"S": null}),
            json!({"AttributesToGet": ["a"]}),
            MIX.to_owned(),
        ),
        (
            json!({"S": null}),
            json!({"ExpressionAttributeNames": {"a": "b"}}),
            INVALID_KEY.to_owned(),
        ),
    ] {
        let body = body_with(json!({":p": {"S": "x"}, ":v": value}), extra);
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(expected),
            "{body}"
        );
    }
    // `{"S": null, "N": "1"}` reads as `{"N": "1"}`: the service accepts it in
    // a FilterExpression.
    let body = body_with(
        json!({":p": {"S": "x"}, ":v": {"S": null, "N": "1"}}),
        json!({"FilterExpression": "a = :v"}),
    );
    assert!(validate_query_request_body(&body).is_ok());
}

#[test]
fn a_value_the_service_cannot_read_beside_maps_no_expression_reads_answers_the_usage_text() {
    // Measured 2026-12-24 (each request twice).
    let usage = "ExpressionAttributeValues can only be specified when using expressions: \
                 FilterExpression and KeyConditionExpression are null";
    let key_conditions =
        json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}});
    for extra in [
        json!({"ExpressionAttributeValues": {":v": {}}}),
        json!({"ExpressionAttributeValues": {":v": {"S": "x"}}, "ExclusiveStartKey": {"pk": {}}}),
        json!({"ExpressionAttributeValues": {":v": {"S": "x"}},
               "QueryFilter": {"a": {"ComparisonOperator": "EQ",
                                     "AttributeValueList": [{"S": "x", "N": "1"}]}}}),
    ] {
        let mut body = json!({"TableName": "tbl", "KeyConditions": key_conditions});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert_eq!(
            message(validate_query_request_body(&body)).as_deref(),
            Some(usage),
            "{body}"
        );
    }
    // A KeyConditionExpression reads the values: the text of the value stays.
    let body = json!({"TableName": "tbl", "KeyConditionExpression": "pk = :v",
                      "ExpressionAttributeValues": {":v": {}}});
    assert!(
        message(validate_query_request_body(&body))
            .unwrap()
            .contains("contains invalid value")
    );
}

#[test]
fn a_query_does_not_read_the_values_of_a_scan_filter() {
    // Measured 2026-12-24 (each request twice): the service answers the
    // usage text with no suffix, which these checks leave to the handler.
    let body = json!({"TableName": "tbl",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}},
        "ExpressionAttributeValues": {":v": {"S": "x"}},
        "ScanFilter": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}});
    assert_eq!(message(validate_query_request_body(&body)), None);
}

#[test]
fn a_query_checks_the_parameter_mix_ahead_of_the_unused_maps() {
    // Measured 2026-12-24 (each request twice).
    let body = json!({"TableName": "tbl",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}},
        "ExpressionAttributeValues": {":v": {}}, "ProjectionExpression": "a",
        "AttributesToGet": ["a"]});
    assert!(
        message(validate_query_request_body(&body))
            .unwrap()
            .starts_with("Can not use both expression and non-expression")
    );
}

#[test]
fn a_member_the_service_checks_ahead_of_the_unused_maps_keeps_its_older_answer() {
    // Measured 2026-12-24 and 2026-12-31 (each request twice): these members
    // answer their own text where a value the service cannot read beside an
    // unused map answers the usage text. Each request keeps the answer it had.
    let empty_value = "ExpressionAttributeValues contains invalid value: Supplied AttributeValue \
                       is empty, must contain exactly one of the supported datatypes for key :v";
    let key_conditions =
        json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}});
    let members = [
        ("ConditionalOperator", json!("XOR")),
        ("AttributesToGet", json!([])),
        (
            "QueryFilter",
            json!({"a": {"ComparisonOperator": "eq", "AttributeValueList": [{"S": "x"}]}}),
        ),
        ("QueryFilter", json!({"a": {"AttributeValueList": [{}]}})),
        ("TableName", json!("ab")),
        ("TableName", json!("t".repeat(256))),
        ("TableName", Value::Null),
    ];
    let with = |mut body: Value, member: &str, value: &Value| {
        let map = body.as_object_mut().unwrap();
        if value.is_null() {
            map.remove(member);
        } else {
            map.insert(member.to_owned(), value.clone());
        }
        body
    };
    for (member, value) in members {
        let body = with(
            json!({"TableName": "tbl", "KeyConditions": key_conditions,
                   "ExpressionAttributeValues": {":v": {"S": "x"}},
                   "ExclusiveStartKey": {"pk": {}}}),
            member,
            &value,
        );
        assert_eq!(message(validate_query_request_body(&body)), None, "{body}");
        // A missing TableName with a fault found here is a shape fault, as on
        // main.
        if member == "TableName" && value.is_null() {
            continue;
        }
        let body = with(body, "Limit", &json!(0));
        assert_eq!(
            message(validate_query_request_body(&body)).as_deref(),
            Some(super::LIMIT_BELOW_ONE),
            "{body}"
        );
        let body = with(
            json!({"TableName": "tbl", "KeyConditions": key_conditions,
                   "ExpressionAttributeValues": {":v": {}}}),
            member,
            &value,
        );
        // main counts an invalid ConditionalOperator here.
        let expected = if member == "ConditionalOperator" {
            one_error(OPERATOR_BAD)
        } else {
            empty_value.to_owned()
        };
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(expected),
            "{body}"
        );
    }
}

#[test]
fn a_refused_value_in_the_values_is_named_ahead_of_the_usage_text() {
    // Measured 2026-12-31 (each request twice): beside a refused start key and
    // no expression, the value's own text comes first.
    for (value, text) in [
        (
            json!({"NULL": false}),
            "Null attribute value types must have the value of true",
        ),
        (json!({"BS": []}), "Binary sets should not be empty"),
        (
            json!({"L": [{"NULL": false}]}),
            "Null attribute value types must have the value of true",
        ),
        (json!({"NS": ["1", "1"]}), "contains duplicates."),
    ] {
        let body = json!({"TableName": "tbl",
            "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}},
            "ExclusiveStartKey": {"pk": {"NULL": false}},
            "ExpressionAttributeValues": {":v": value}});
        let message = message(validate_query_request_body(&body)).unwrap();
        assert!(message.contains(text), "{body}: {message}");
    }
}

#[test]
fn a_refused_value_leaves_the_operator_enums_to_the_usage_text() {
    // Measured 2026-12-31 (each request twice) with a start key `pk` of
    // `{"NULL": false}` and `{":v": {"S": "p0"}}`.
    let usage = "ExpressionAttributeValues can only be specified when using expressions";
    let condition = |field: &str, condition: Value| json!({field: {"a": condition}});
    let rows = [
        (json!({"ConditionalOperator": "XOR"}), usage),
        (
            condition(
                "QueryFilter",
                json!({"ComparisonOperator": "FOO", "AttributeValueList": [{"S": "p0"}]}),
            ),
            usage,
        ),
        (
            condition(
                "KeyConditions",
                json!({"ComparisonOperator": "FOO", "AttributeValueList": [{"S": "p0"}]}),
            ),
            usage,
        ),
        (
            condition("QueryFilter", json!({"AttributeValueList": [{"S": "p0"}]})),
            "",
        ),
        (json!({"AttributesToGet": []}), ""),
        (json!({"TableName": "ab"}), ""),
    ];
    for (extra, text) in rows {
        let mut body = json!({"TableName": "tbl",
            "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p0"}]}},
            "ExclusiveStartKey": {"pk": {"NULL": false}},
            "ExpressionAttributeValues": {":v": {"S": "p0"}}});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let got = message(validate_query_request_body(&body));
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
fn a_table_arn_is_bound_by_its_table_name_beside_a_refused_value() {
    // Measured 2026-12-31 (each request twice): a table ARN longer than 255
    // characters with a table name of 3 to 255 answers the usage text.
    let arn = |table: &str| format!("arn:aws:dynamodb:us-east-1:111122223333:table/{table}");
    let body = |name: String| {
        json!({"TableName": name,
            "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}},
            "ExclusiveStartKey": {"pk": {"NULL": false}},
            "ExpressionAttributeValues": {":v": {"S": "x"}}})
    };
    let usage = message(validate_query_request_body(&body(arn(&"o".repeat(240))))).unwrap();
    assert!(
        usage.starts_with("ExpressionAttributeValues can only be specified"),
        "{usage}"
    );
    let long = message(validate_query_request_body(&body(arn(&"o".repeat(256))))).unwrap();
    assert!(
        !long.starts_with("ExpressionAttributeValues can only"),
        "{long}"
    );
}

#[test]
fn a_null_start_key_value_is_a_validation_fault_beside_a_limit_of_zero() {
    // Measured 2026-12-24 and 2026-12-31 (each request twice): with no unused
    // map the service answers a ValidationException for the Limit, worded
    // `Value '0' at 'limit'`. ExtendDB keeps the Limit text it gives on main.
    let body = json!({"TableName": "tbl", "Limit": 0,
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}},
        "ExclusiveStartKey": {"pk": null}});
    assert_eq!(
        message(validate_query_request_body(&body)).as_deref(),
        Some(super::LIMIT_BELOW_ONE)
    );
}

#[test]
fn a_fraction_or_a_number_outside_64_bits_is_saturated_beside_a_value_the_service_cannot_read() {
    // Measured 2026-12-30 on DynamoDB in us-east-1, each request twice.
    let limit = |value: &str| {
        format!(
            "2 validation errors detected: {OPERATOR_BAD}; Value '{value}' at 'limit' failed to \
             satisfy constraint: Member must have value greater than or equal to 1"
        )
    };
    for (raw, expected) in [
        ("0.5", limit("0")),
        ("0.9", limit("0")),
        ("0.0", limit("0")),
        ("-1.5", limit("-1")),
        ("-1e30", limit("-2147483648")),
        ("-9223372036854775809", limit("-2147483648")),
        ("-10000000000000000000", limit("-2147483648")),
        ("1e2", one_error(OPERATOR_BAD)),
        ("9223372036854775808", one_error(OPERATOR_BAD)),
    ] {
        let body = body_with(
            json!({":p": {"S": "x"}, ":z": {"X": "1"}}),
            json!({"ConditionalOperator": "XOR", "Limit": serde_json::from_str::<Value>(raw).unwrap()}),
        );
        assert_eq!(
            message(validate_query_request_body(&body)),
            Some(expected),
            "{raw}"
        );
    }
}
