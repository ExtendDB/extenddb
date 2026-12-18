// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Limit` number, the empty `AttributesToGet` and the start key numbers
//! of `Query`, in the answers the service gave on 2026-12-18.

use serde_json::{Value, json};

use extenddb_core::types::QueryInput;

use super::input_faults::{read_limit_as_int32, start_key_numbers};
use super::tests::{LIMIT_ZERO, message, one_error};
use super::validate_query_request_body;

const ATG_SHORT: &str = "Member must have length greater than or equal to 1";

fn body(extra: Value) -> Value {
    let mut body = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "x"}},
    });
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    body
}

fn checked(extra: Value) -> Option<String> {
    message(validate_query_request_body(&body(extra)))
}

#[test]
fn a_number_that_is_not_an_int32_token_names_the_truncated_value() {
    for limit in ["0.0", "0.9", "-0.5", "1e-5", "0e0"] {
        let json: Value = serde_json::from_str(&format!("{{\"Limit\": {limit}}}")).unwrap();
        assert_eq!(
            checked(json).as_deref(),
            Some(one_error(LIMIT_ZERO).as_str()),
            "{limit}"
        );
    }
    for limit in ["-2147483649", "-1e10", "-2147483649.5"] {
        let json: Value = serde_json::from_str(&format!("{{\"Limit\": {limit}}}")).unwrap();
        let text = one_error(
            "Value '-2147483648' at 'limit' failed to satisfy constraint: Member must have \
             value greater than or equal to 1",
        );
        assert_eq!(checked(json).as_deref(), Some(text.as_str()), "{limit}");
    }
}

#[test]
fn an_int32_integer_below_one_keeps_the_handler_text() {
    for limit in [0, -1, -2_147_483_648_i64] {
        assert_eq!(
            checked(json!({"Limit": limit})).as_deref(),
            Some(super::LIMIT_BELOW_ONE),
            "{limit}"
        );
    }
}

#[test]
fn a_readable_limit_passes_and_is_rewritten_for_the_typed_input() {
    for (limit, read) in [
        ("1.5", 1),
        ("2.0", 2),
        ("1e10", i64::from(i32::MAX)),
        ("1E0", 1),
    ] {
        let mut request = body(serde_json::from_str(&format!("{{\"Limit\": {limit}}}")).unwrap());
        assert_eq!(
            message(validate_query_request_body(&request)),
            None,
            "{limit}"
        );
        read_limit_as_int32(&mut request);
        let input: QueryInput = serde_json::from_value(request).unwrap();
        assert_eq!(input.limit, Some(read), "{limit}");
    }
}

#[test]
fn an_empty_attributes_to_get_has_two_forms_and_an_order() {
    let handler = format!("Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}");
    assert_eq!(
        checked(json!({"AttributesToGet": [], "ProjectionExpression": "a"})).as_deref(),
        Some(one_error(&handler).as_str())
    );
    assert_eq!(
        checked(json!({"AttributesToGet": [], "Select": "bad", "Limit": 0})).as_deref(),
        Some(
            format!(
                "2 validation errors detected: {handler}; Value at 'Limit' failed to satisfy \
                 constraint: Member must have value greater than or equal to 1"
            )
            .as_str()
        )
    );
    let validator = checked(json!({"AttributesToGet": [], "Select": "bad", "Limit": 0.5}));
    assert_eq!(
        validator.as_deref(),
        Some(
            format!(
                "3 validation errors detected: Value 'bad' at 'select' failed to satisfy \
                 constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, \
                 ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]; {LIMIT_ZERO}; Value '[]' at \
                 'attributesToGet' failed to satisfy constraint: {ATG_SHORT}"
            )
            .as_str()
        )
    );
}

fn start_key(key: Value) -> Option<String> {
    let input: QueryInput =
        serde_json::from_value(body(json!({"ExclusiveStartKey": key}))).unwrap();
    message(start_key_numbers(&input))
}

#[test]
fn a_start_key_number_is_read_in_every_value() {
    assert_eq!(start_key(json!({"pk": {"N": "1"}})), None);
    assert_eq!(start_key(json!({"pk": {"N": "+1"}})), None);
    assert_eq!(start_key(json!({"pk": {"N": "1e125"}})), None);
    assert_eq!(
        start_key(json!({"pk": {"S": "a"}, "sk": {"N": "bob"}})).as_deref(),
        Some("The parameter cannot be converted to a numeric value: bob")
    );
    assert_eq!(
        start_key(json!({"pk": {"N": ""}})).as_deref(),
        Some("The parameter cannot be converted to a numeric value: ")
    );
    assert_eq!(
        start_key(json!({"x": {"NS": ["1", "1.2.3"]}})).as_deref(),
        Some("The parameter cannot be converted to a numeric value: 1.2.3")
    );
    assert_eq!(
        start_key(json!({"pk": {"N": "1e126"}})).as_deref(),
        Some(
            "Number overflow. Attempting to store a number with magnitude larger than supported range"
        )
    );
}
