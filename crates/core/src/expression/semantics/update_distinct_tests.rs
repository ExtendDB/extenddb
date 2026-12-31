// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `if_not_exists` in an `UpdateExpression` refuses a first operand that a
//! later operand repeats. Each row was sent to Amazon DynamoDB twice on
//! 2026-12-24 and got the same answer both times.

use super::validate_update_semantics;
use crate::error::DynamoDbError;
use crate::expression::parser_common::list_index_out_of_range;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::parse_update_sections;
use crate::limits::LimitsConfig;
use crate::types::AttributeValue;
use std::collections::HashMap;

fn run(expr: &str) -> String {
    let maps = ExpressionMaps::new(
        HashMap::from([("n".to_owned(), "b".to_owned())]),
        HashMap::from([
            ("v".to_owned(), AttributeValue::N("1".to_owned())),
            ("l".to_owned(), AttributeValue::L(vec![])),
        ]),
    );
    let tokens = tokenize(expr).unwrap();
    let parsed =
        parse_update_sections(&tokens, expr, LimitsConfig::default().max_expression_depth).unwrap();
    match validate_update_semantics(&parsed, list_index_out_of_range(&tokens), &maps, true) {
        Ok(()) => "OK".to_owned(),
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected {other:?}"),
    }
}

fn repeat(first: &str) -> String {
    format!(
        "Invalid UpdateExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: if_not_exists, first operand: {first}"
    )
}

/// Every row whose answer differs, so a failure names all of them.
fn mismatches(rows: &[(&str, String)]) -> Vec<String> {
    rows.iter()
        .filter_map(|(expr, want)| {
            let got = run(expr);
            (got != *want).then(|| format!("{expr}: got {got:?}, want {want:?}"))
        })
        .collect()
}

#[test]
fn repeated_first_operand_is_refused() {
    let rows = [
        ("SET c = if_not_exists(b, b)", repeat("[b]")),
        ("SET c = if_not_exists(m.x, m.x)", repeat("[m, x]")),
        ("SET c = if_not_exists(b, #n)", repeat("[b]")),
        ("SET c = if_not_exists(#n, #n)", repeat("[b]")),
        (
            "SET c = if_not_exists(b, :v), d = if_not_exists(b, b)",
            repeat("[b]"),
        ),
        (
            "SET c = if_not_exists(x, if_not_exists(b, b))",
            repeat("[b]"),
        ),
        ("SET c = :v + if_not_exists(b, b)", repeat("[b]")),
        ("SET c = if_not_exists(b, b) + :v", repeat("[b]")),
        (
            "SET c = list_append(if_not_exists(b, b), :l)",
            repeat("[b]"),
        ),
    ];
    assert_eq!(mismatches(&rows), Vec::<String>::new());
}

#[test]
fn distinct_or_non_path_operands_are_served() {
    let rows = [
        ("SET c = if_not_exists(m.x, m.child)", "OK".to_owned()),
        (
            "SET c = if_not_exists(b, if_not_exists(b, :v))",
            "OK".to_owned(),
        ),
        ("SET c = list_append(m.child, m.child)", "OK".to_owned()),
    ];
    assert_eq!(mismatches(&rows), Vec::<String>::new());
}

#[test]
fn the_repeat_is_a_fault_in_written_order() {
    let undefined = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :u".to_owned();
    let rows = [
        ("SET c = if_not_exists(b, b), d = :u", repeat("[b]")),
        ("SET d = :u, c = if_not_exists(b, b)", undefined.clone()),
        ("SET c = if_not_exists(b, :u)", undefined),
        (
            "SET c = if_not_exists(b, b, b)",
            "Invalid UpdateExpression: Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 3".to_owned(),
        ),
        (
            "SET c = if_not_exists(name, name)",
            "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: name".to_owned(),
        ),
    ];
    assert_eq!(mismatches(&rows), Vec::<String>::new());
}
