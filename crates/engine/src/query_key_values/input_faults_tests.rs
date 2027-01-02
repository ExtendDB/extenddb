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
    message(start_key_numbers(Some(&key)))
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

#[test]
fn a_start_key_reports_the_first_bad_number_by_name_ahead_of_other_faults() {
    assert_eq!(
        start_key(json!({"b": {"N": "zed"}, "a": {"N": "bob"}})).as_deref(),
        Some("The parameter cannot be converted to a numeric value: bob")
    );
    // Measured 2026-12-18: a value with two types, or a NULL of false in
    // another value, does not hide the number text.
    assert_eq!(
        start_key(json!({"x": {"N": "bob", "S": "a"}})).as_deref(),
        Some("The parameter cannot be converted to a numeric value: bob")
    );
    assert_eq!(
        start_key(json!({"x": {"N": "bob"}, "y": {"NULL": false}})).as_deref(),
        Some("The parameter cannot be converted to a numeric value: bob")
    );
}

const SELECT_NOPE: &str = "Value 'NOPE' at 'select' failed to satisfy constraint: Member must \
                           satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, \
                           ALL_PROJECTED_ATTRIBUTES]";
const INDEX_SHORT: &str = "Value 'x' at 'indexName' failed to satisfy constraint: Member must \
                           have length greater than or equal to 3";
const RCC_NOPE: &str = "Value 'NOPE' at 'returnConsumedCapacity' failed to satisfy constraint: \
                        Member must satisfy enum value set: [INDEXES, TOTAL, NONE]";
const CONDITIONAL_NOPE: &str = "Value 'NOPE' at 'conditionalOperator' failed to satisfy \
                                constraint: Member must satisfy enum value set: [OR, AND]";

#[test]
fn the_validator_form_lists_every_clause_in_the_services_order() {
    let all = json!({
        "Limit": 0.5, "AttributesToGet": [], "IndexName": "x", "Select": "NOPE",
        "ReturnConsumedCapacity": "NOPE", "ConditionalOperator": "NOPE",
    });
    let text = format!(
        "6 validation errors detected: {SELECT_NOPE}; {INDEX_SHORT}; {RCC_NOPE}; \
         {CONDITIONAL_NOPE}; {LIMIT_ZERO}; Value '[]' at 'attributesToGet' failed to satisfy \
         constraint: {ATG_SHORT}"
    );
    assert_eq!(checked(all).as_deref(), Some(text.as_str()));
    // A bad enum alone is worded the same beside a valid float Limit.
    let rcc = checked(json!({"Limit": 1.5, "ReturnConsumedCapacity": "NOPE"}));
    assert_eq!(rcc.as_deref(), Some(one_error(RCC_NOPE).as_str()));
}

#[test]
fn the_handler_form_puts_the_index_name_between_the_two_clauses() {
    let text = format!(
        "3 validation errors detected: Value at 'AttributesToGet' failed to satisfy constraint: \
         {ATG_SHORT}; Value at 'IndexName' failed to satisfy constraint: Member must have \
         length greater than or equal to 3; Value at 'Limit' failed to satisfy constraint: \
         Member must have value greater than or equal to 1"
    );
    let all = json!({"Limit": 0, "AttributesToGet": [], "IndexName": "x", "Select": "NOPE"});
    assert_eq!(checked(all).as_deref(), Some(text.as_str()));
    // The index name alone is left to its own check.
    assert_eq!(checked(json!({"IndexName": "x"})), None);
}

#[test]
fn a_value_fault_beside_a_non_int32_limit_names_its_key() {
    let nested = |levels: usize| (0..levels).fold(json!({"N": "1"}), |v, _| json!({"L": [v]}));
    let bad = |limit: Value, values: Value| {
        checked(json!({"Limit": limit, "ExpressionAttributeValues": values}))
    };
    assert_eq!(
        bad(json!(1.5), json!({":p": {"S": "x"}, ":x": {"N": "bob"}})).as_deref(),
        Some(
            "ExpressionAttributeValues contains invalid value: The parameter cannot be \
             converted to a numeric value: bob for key :x"
        )
    );
    assert!(
        bad(json!(1.5), json!({":z": nested(33)}))
            .unwrap()
            .ends_with("beyond supported limit for key :z")
    );
    assert!(
        bad(json!(1), json!({":z": nested(33)}))
            .unwrap()
            .starts_with("Nesting Levels")
    );
}

#[test]
fn a_value_the_service_cannot_read_gets_the_validator_form_limit() {
    let text = checked(json!({
        "Limit": -3_000_000_000_i64, "ExpressionAttributeValues": {":u": {}},
    }));
    assert!(text.unwrap().contains("Value '-2147483648' at 'limit'"));
    let atg = checked(json!({"AttributesToGet": [], "ExpressionAttributeValues": {":u": {}}}));
    assert_eq!(
        atg.as_deref(),
        Some(
            one_error(&format!(
                "Value '[]' at 'attributesToGet' failed to satisfy constraint: {ATG_SHORT}"
            ))
            .as_str()
        )
    );
}

#[test]
fn every_value_fault_beside_a_non_int32_limit_names_its_key_in_document_order() {
    let nested = |levels: usize| (0..levels).fold(json!({"N": "1"}), |v, _| json!({"L": [v]}));
    let invalid = "One or more parameter values were invalid: ";
    let nesting = "Nesting Levels have exceeded supported limits: Attributes in the item \
                   have nested levels beyond supported limit";
    for (value, text) in [
        (
            json!({"NS": ["1", "1"]}),
            "Input collection contains duplicates".to_owned(),
        ),
        (
            json!({"SS": ["a", "a"]}),
            format!("{invalid}Input collection [a, a] contains duplicates."),
        ),
        (
            json!({"SS": []}),
            format!("{invalid}An string set  may not be empty"),
        ),
        (
            json!({"BS": []}),
            format!("{invalid}Binary sets should not be empty"),
        ),
        (
            json!({"NULL": false}),
            format!("{invalid}Null attribute value types must have the value of true"),
        ),
        (
            json!({"N": ""}),
            "The parameter cannot be converted to a numeric value".to_owned(),
        ),
        (json!({"L": [nested(33), {"N": "bob"}]}), nesting.to_owned()),
        (
            json!({"L": [nested(33), {"NULL": false}]}),
            nesting.to_owned(),
        ),
        (
            json!({"L": [{"N": "bob"}, nested(33)]}),
            "The parameter cannot be converted to a numeric value: bob".to_owned(),
        ),
        // `M` members in hash map order: `p` before `a`, `a` and `q` (one
        // bucket) as written, and `a` first once 13 members double the table.
        (
            json!({"M": {"b": nested(33), "a": {"N": "bob"}}}),
            "The parameter cannot be converted to a numeric value: bob".to_owned(),
        ),
        (
            json!({"M": {"a": {"N": "bob"}, "p": {"NULL": false}}}),
            format!("{invalid}Null attribute value types must have the value of true"),
        ),
        (
            json!({"M": {"q": {"NULL": false}, "a": {"N": "bob"}}}),
            format!("{invalid}Null attribute value types must have the value of true"),
        ),
        (
            json!({"M": {"a": {"N": "bob"}, "q": {"NULL": false}}}),
            "The parameter cannot be converted to a numeric value: bob".to_owned(),
        ),
        // A table sized from the member count: 4 buckets for 2 members, 8 for
        // 4 to 6 (measured 2026-12-31, twice each).
        (
            json!({"M": {"e": {"N": "bob"}, "a": {"NULL": false}}}),
            "The parameter cannot be converted to a numeric value: bob".to_owned(),
        ),
        (
            json!({"M": {"a": {"NULL": false}, "e": {"N": "bob"}}}),
            format!("{invalid}Null attribute value types must have the value of true"),
        ),
        (
            json!({"M": {"d": {"NULL": false}, "h": {"N": "bob"}, "z": {"N": "1"}, "y": {"N": "1"}}}),
            "The parameter cannot be converted to a numeric value: bob".to_owned(),
        ),
        (
            json!({"M": {"l": {"N": "bob"}, "a": {"NULL": false}, "b": {"N": "1"},
                "c": {"N": "1"}, "d": {"N": "1"}, "f": {"N": "1"}}}),
            format!("{invalid}Null attribute value types must have the value of true"),
        ),
        (
            json!({"M": (0..11)
                .map(|i| (format!("f{i}"), json!({"N": "1"})))
                .chain([
                    ("a".to_owned(), json!({"N": "bob"})),
                    ("p".to_owned(), json!({"NULL": false})),
                ])
                .collect::<serde_json::Map<_, _>>()}),
            "The parameter cannot be converted to a numeric value: bob".to_owned(),
        ),
    ] {
        let values = json!({":p": {"S": "x"}, ":x": value});
        assert_eq!(
            checked(json!({"Limit": 1.5, "ExpressionAttributeValues": values})),
            Some(format!(
                "ExpressionAttributeValues contains invalid value: {text} for key :x"
            )),
            "{value}"
        );
    }
    let values = json!({":p": {"S": "x"}, ":x": nested(32)});
    assert_eq!(
        checked(json!({"Limit": 1.5, "ExpressionAttributeValues": values})),
        None
    );
}

#[test]
fn a_start_key_number_beside_a_validator_form_limit_needs_no_value_map() {
    let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
    let check = |limit: Value| {
        let body = json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "Limit": limit, "ExclusiveStartKey": key,
        });
        message(validate_query_request_body(&body))
    };
    assert_eq!(
        check(json!(1.5)).as_deref(),
        Some("The parameter cannot be converted to a numeric value: bob")
    );
    assert_eq!(check(json!(1)), None);
}

#[test]
fn a_start_key_number_beside_a_validator_form_limit_comes_ahead_of_the_names_checks() {
    let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
    let check = |limit: Value, names: Value| {
        let body = json!({
            "TableName": "t", "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}},
            "ExpressionAttributeNames": names,
            "Limit": limit, "ExclusiveStartKey": key,
        });
        message(validate_query_request_body(&body))
    };
    let bob = Some("The parameter cannot be converted to a numeric value: bob");
    for names in [
        json!({}),
        json!({"a": "x"}),
        json!({"#a": ""}),
        json!({"#": "x"}),
    ] {
        assert_eq!(check(json!(1.5), names.clone()).as_deref(), bob);
        assert_ne!(check(json!(1), names).as_deref(), bob);
    }
}

#[test]
fn names_or_values_with_no_expression_come_ahead_of_a_start_key_number_beside_a_validator_form_limit()
 {
    let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
    let check = |limit: Value, values: Option<Value>, names: Option<Value>| {
        let mut body = json!({"TableName": "t", "Limit": limit, "ExclusiveStartKey": key});
        let map = body.as_object_mut().unwrap();
        if let Some(values) = values {
            map.insert("ExpressionAttributeValues".to_owned(), values);
        }
        if let Some(names) = names {
            map.insert("ExpressionAttributeNames".to_owned(), names);
        }
        message(validate_query_request_body(&body))
    };
    let values_text = "ExpressionAttributeValues can only be specified when using expressions: \
                       FilterExpression and KeyConditionExpression are null";
    let names_text = "ExpressionAttributeNames can only be specified when using expressions";
    let values = Some(json!({":p": {"S": "x"}}));
    let names = Some(json!({"#a": "x"}));
    assert_eq!(
        check(json!(1.5), values.clone(), None).as_deref(),
        Some(values_text)
    );
    assert_eq!(
        check(json!(1.5), Some(json!({})), None).as_deref(),
        Some(values_text)
    );
    assert_eq!(
        check(json!(3_000_000_000_i64), values.clone(), None).as_deref(),
        Some(values_text)
    );
    assert_eq!(
        check(json!(1.5), values, names).as_deref(),
        Some(names_text)
    );
    assert_eq!(
        check(json!(1.5), None, Some(json!({}))).as_deref(),
        Some(names_text)
    );
}
