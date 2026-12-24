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

#[test]
fn repeated_first_operand_is_refused() {
    assert_eq!(run("SET c = if_not_exists(b, b)"), repeat("[b]"));
    assert_eq!(run("SET c = if_not_exists(m.x, m.x)"), repeat("[m, x]"));
    assert_eq!(run("SET c = if_not_exists(b, #n)"), repeat("[b]"));
    assert_eq!(run("SET c = if_not_exists(#n, #n)"), repeat("[b]"));
    assert_eq!(
        run("SET c = if_not_exists(b, :v), d = if_not_exists(b, b)"),
        repeat("[b]")
    );
    assert_eq!(
        run("SET c = if_not_exists(x, if_not_exists(b, b))"),
        repeat("[b]")
    );
    assert_eq!(run("SET c = :v + if_not_exists(b, b)"), repeat("[b]"));
    assert_eq!(run("SET c = if_not_exists(b, b) + :v"), repeat("[b]"));
    assert_eq!(
        run("SET c = list_append(if_not_exists(b, b), :l)"),
        repeat("[b]")
    );
}

#[test]
fn distinct_or_non_path_operands_are_served() {
    assert_eq!(run("SET c = if_not_exists(m.x, m.child)"), "OK");
    assert_eq!(run("SET c = if_not_exists(b, if_not_exists(b, :v))"), "OK");
    assert_eq!(run("SET c = list_append(m.child, m.child)"), "OK");
}

#[test]
fn the_repeat_is_a_fault_in_written_order() {
    let undefined = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :u";
    assert_eq!(run("SET c = if_not_exists(b, b), d = :u"), repeat("[b]"));
    assert_eq!(run("SET d = :u, c = if_not_exists(b, b)"), undefined);
    assert_eq!(run("SET c = if_not_exists(b, :u)"), undefined);
    assert_eq!(
        run("SET c = if_not_exists(b, b, b)"),
        "Invalid UpdateExpression: Incorrect number of operands for operator or function; operator or function: if_not_exists, number of operands: 3"
    );
    assert_eq!(
        run("SET c = if_not_exists(name, name)"),
        "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: name"
    );
}
