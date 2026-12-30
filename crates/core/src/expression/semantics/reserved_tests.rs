// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A reserved word in an `UpdateExpression` is a fault of the ordered walk, not
//! a token pass ahead of it. Each row was sent to Amazon DynamoDB twice on
//! 2026-12-15 against a table that does not exist and got the same answer.

use super::validate_update_semantics;
use crate::error::DynamoDbError;
use crate::expression::parser_common::list_index_out_of_range;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::parse_update_sections;
use crate::limits::LimitsConfig;
use crate::types::AttributeValue;
use std::collections::HashMap;

const RESERVED: &str =
    "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: out";
const RESERVED_UPPER: &str =
    "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: OUT";
const FOO: &str = "Invalid UpdateExpression: Invalid function name; function: foo";
const BEGINS_WITH: &str = "Invalid UpdateExpression: The function is not allowed in an update expression; function: begins_with";
const SIZE: &str =
    "Invalid UpdateExpression: The function is not allowed in an update expression; function: size";
const UNDEFINED_U: &str = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :u";
const UNDEFINED_NAME: &str = "Invalid UpdateExpression: An expression attribute name used in the document path is not defined; attribute name: #u";

fn run(expr: &str, enforce: bool) -> String {
    run_with_names(expr, enforce, &[])
}

fn run_with_names(expr: &str, enforce: bool, names: &[(&str, &str)]) -> String {
    let names = names
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let values = HashMap::from([
        ("n".to_owned(), AttributeValue::N("1".to_owned())),
        ("s".to_owned(), AttributeValue::S("x".to_owned())),
    ]);
    let maps = ExpressionMaps::new(names, values);
    let tokens = tokenize(expr).unwrap();
    let parsed =
        parse_update_sections(&tokens, expr, LimitsConfig::default().max_expression_depth).unwrap();
    match validate_update_semantics(&parsed, list_index_out_of_range(&tokens), &maps, enforce) {
        Ok(()) => "OK".to_owned(),
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected {other:?}"),
    }
}

#[test]
fn the_first_fault_in_written_order_wins() {
    let rows = [
        ("SET a = foo(:n), out = :n", FOO),
        ("SET a = foo(:n), out = :u", FOO),
        ("SET a = size(b), out = :n", SIZE),
        ("SET a = foo(:n) ADD out :n", FOO),
        ("SET a = foo(:n) REMOVE out", FOO),
        ("SET a = foo(:n) + out", FOO),
        ("SET a = :u, out = :n", UNDEFINED_U),
        ("SET a = :u + out", UNDEFINED_U),
        ("SET #u = :n, out = :n", UNDEFINED_NAME),
        ("SET out = :n, a = foo(:n)", RESERVED),
        ("REMOVE out SET a = foo(:n)", RESERVED),
        ("SET a = out + foo(:n)", RESERVED),
        ("SET a = foo(out)", RESERVED),
        ("SET a = size(out)", RESERVED),
        ("SET a.out = foo(:n)", RESERVED),
        ("ADD out :n ADD b :s", RESERVED),
        ("DELETE out :n", RESERVED),
        ("ADD out :s", RESERVED),
        ("SET OUT = :n, a = foo(:n)", RESERVED_UPPER),
        ("SET out.#u = :n", RESERVED),
        ("SET #u.out = :n", UNDEFINED_NAME),
        ("SET a = :n SET out = :n", RESERVED),
        ("SET a = begins_with(b, :s), out = :n", BEGINS_WITH),
    ];
    for (expr, want) in rows {
        assert_eq!(run(expr, true), want, "{expr}");
    }
}

#[test]
fn a_reserved_word_is_accepted_when_the_limit_is_off() {
    assert_eq!(run("SET out = :n", false), "OK");
    assert_eq!(run("SET a = foo(:n), out = :n", false), FOO);
}

#[test]
fn a_name_placeholder_that_maps_to_a_reserved_word_is_accepted() {
    assert_eq!(run_with_names("SET a.#o = :n", true, &[("o", "out")]), "OK");
}
