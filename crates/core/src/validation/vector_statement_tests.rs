// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::types::{Projection, ProjectionType};

fn index() -> VectorIndexKeyInfo {
    VectorIndexKeyInfo {
        index_name: "vix".to_owned(),
        dimensions: 3,
        vector_attribute_name: "emb".to_owned(),
        search_schema: Vec::new(),
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
    }
}

fn number(n: &str) -> AttributeValue {
    AttributeValue::N(n.to_owned())
}

fn list(items: Vec<AttributeValue>) -> AttributeValue {
    AttributeValue::L(items)
}

/// The refusal of `value` sent as `given`.
fn answer_given(value: AttributeValue, given: Option<&serde_json::Value>) -> Option<String> {
    statement_vector_refusal(&value, given, &index()).map(|e| match e {
        DynamoDbError::ValidationException(m) => m,
        other => panic!("{other:?}"),
    })
}

fn answer(value: AttributeValue) -> Option<String> {
    answer_given(value, None)
}

fn refused(body: &str) -> Option<String> {
    Some(format!("{PREFIX}{body}"))
}

#[test]
fn a_value_that_is_not_a_list_names_its_type() {
    for (value, token) in [
        (AttributeValue::S("x".to_owned()), "S"),
        (number("5"), "N"),
        (AttributeValue::Null, "NULL"),
        (AttributeValue::Bool(true), "BOOL"),
        (AttributeValue::NS(["1".to_owned()].into()), "NS"),
    ] {
        assert_eq!(
            answer(value),
            refused(&format!(
                "Invalid type for parameter emb, Expected: L, Actual: {token}. IndexName: vix"
            ))
        );
    }
}

#[test]
fn a_list_of_the_wrong_length_has_a_full_stop_before_the_index() {
    assert_eq!(
        answer(list(vec![number("1"), number("2")])),
        refused("Invalid size for parameter emb, Expected: 3, Actual: 2. IndexName: vix")
    );
    assert_eq!(
        answer(list(vec![number("1"); 4])),
        refused("Invalid size for parameter emb, Expected: 3, Actual: 4. IndexName: vix")
    );
}

#[test]
fn a_component_that_is_not_a_number_names_its_position_and_type() {
    let value = list(vec![
        number("1"),
        AttributeValue::S("b".to_owned()),
        number("0"),
    ]);
    assert_eq!(
        answer(value),
        refused(
            "Invalid type for parameter emb[1], Expected: 32-bit floating point number, \
             Actual: S. IndexName: vix"
        )
    );
}

#[test]
fn a_component_out_of_range_is_written_as_given() {
    for (given, written) in [
        (
            "1000000000000000000000000000000000000000",
            "1000000000000000000000000000000000000000",
        ),
        (
            "-1000000000000000000000000000000000000000",
            "-1000000000000000000000000000000000000000",
        ),
        (
            "400000000000000000000000000000000000000.0",
            "400000000000000000000000000000000000000.0",
        ),
        ("1e39", "1E+39"),
        ("1E+39", "1E+39"),
        ("-4e38", "-4E+38"),
        ("3.50E38", "3.50E+38"),
        ("35E37", "3.5E+38"),
        ("4.0e38", "4.0E+38"),
        ("0.4e39", "4E+38"),
    ] {
        // The value as read holds the number in another form; the text the
        // request sent is the one written.
        let read = list(vec![
            number(&format!("1{}", "0".repeat(40))),
            number("0"),
            number("0"),
        ]);
        let sent = serde_json::json!({"L": [{"N": given}, {"N": "0"}, {"N": "0"}]});
        assert_eq!(
            answer_given(read, Some(&sent)),
            refused(&format!(
                "Invalid value for parameter emb[0], Value: {written} is outside valid range \
                 [-3.4028235E38, 3.4028235E38]. IndexName: vix"
            )),
            "{given}"
        );
    }
}

#[test]
fn a_vector_is_not_refused() {
    assert_eq!(
        answer(list(vec![number("1"), number("0"), number("0")])),
        None
    );
}

#[test]
fn a_component_out_of_range_without_its_text_is_written_from_the_value() {
    let value = list(vec![number("4e38"), number("0"), number("0")]);
    assert_eq!(
        answer(value),
        refused(
            "Invalid value for parameter emb[0], Value: 4E+38 is outside valid range \
             [-3.4028235E38, 3.4028235E38]. IndexName: vix"
        )
    );
}

#[test]
fn decimal_text_keeps_a_small_fraction_plain() {
    assert_eq!(decimal_text("0.001"), "0.001");
    assert_eq!(decimal_text("12.5"), "12.5");
    assert_eq!(decimal_text("1e-7"), "1E-7");
    assert_eq!(decimal_text("not a number"), "not a number");
}
