// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A reserved word in a condition or filter is a fault of the ordered walk, not
//! a token pass ahead of it. Each row was sent to Amazon DynamoDB twice on
//! 2026-12-25 as a PutItem `ConditionExpression` against a table that does not
//! exist, with `:w` S, `:b` BOOL and `:z` S, and got the same answer. UpdateItem,
//! DeleteItem, Scan, Query and TransactWriteItems answered the same rows alike.

use super::validate_condition_semantics;
use crate::error::DynamoDbError;
use crate::expression::kind::ExpressionKind;
use crate::expression::parser::parse_condition_from;
use crate::expression::parser_common::list_index_out_of_range;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::limits::LimitsConfig;
use crate::types::AttributeValue;
use std::collections::HashMap;

const PREFIX: &str = "Invalid ConditionExpression: ";
const RESERVED_NAME: &str = "Attribute name is a reserved keyword; reserved keyword: name";
const UNDEFINED_NAME: &str =
    "An expression attribute name used in the document path is not defined; attribute name: #u";
const UNDEFINED_VALUE: &str =
    "An expression attribute value used in expression is not defined; attribute value: :miss";
const BOOL_ORDER: &str =
    "Incorrect operand type for operator or function; operator or function: <, operand type: BOOL";
const FOO: &str = "Invalid function name; function: foo";
const INDEX: &str = "List index is not within the allowable range; index: [2147483648]";

fn run(expr: &str, enforce: bool) -> String {
    let values = HashMap::from([
        ("w".to_owned(), AttributeValue::S("w".to_owned())),
        ("b".to_owned(), AttributeValue::Bool(true)),
        ("z".to_owned(), AttributeValue::S("z".to_owned())),
    ]);
    let maps = ExpressionMaps::new(HashMap::new(), values);
    let tokens = tokenize(expr).unwrap();
    let parsed =
        parse_condition_from(&tokens, expr, LimitsConfig::default().max_expression_depth).unwrap();
    let result = validate_condition_semantics(
        &parsed,
        list_index_out_of_range(&tokens),
        enforce,
        &maps,
        ExpressionKind::Condition,
        false,
    );
    match result {
        Ok(()) => "OK".to_owned(),
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected {other:?}"),
    }
}

#[test]
fn the_first_fault_in_written_order_wins() {
    let rows = [
        ("#u = :w AND name = :w", UNDEFINED_NAME),
        ("name = :w AND #u = :w", RESERVED_NAME),
        ("a < :b AND name = :w", BOOL_ORDER),
        ("name = :w AND a < :b", RESERVED_NAME),
        ("foo(a) AND name = :w", FOO),
        ("name = :w AND foo(a)", RESERVED_NAME),
        ("a IN (:miss, name)", UNDEFINED_VALUE),
        (
            "a = :w AND name BETWEEN :w AND :z AND x = :miss",
            RESERVED_NAME,
        ),
        ("contains(name, :miss)", RESERVED_NAME),
        ("size(name) = :w", RESERVED_NAME),
        ("NOT name = :w", RESERVED_NAME),
        ("name.#u = :w", RESERVED_NAME),
        ("#u.name = :w", UNDEFINED_NAME),
        ("l[2147483648] = :w AND name = :w", INDEX),
        ("name = :w AND l[2147483648] = :w", RESERVED_NAME),
        (":w = name", RESERVED_NAME),
        ("a BETWEEN name AND :w", RESERVED_NAME),
        ("a BETWEEN :w AND name", RESERVED_NAME),
        ("a IN (name)", RESERVED_NAME),
        ("name IN (:w)", RESERVED_NAME),
        ("a.name = :w", RESERVED_NAME),
        ("a[0].name = :w", RESERVED_NAME),
        ("a.name.#u = :w", RESERVED_NAME),
        ("a.#u.name = :w", UNDEFINED_NAME),
    ];
    for (expr, want) in rows {
        assert_eq!(run(expr, true), format!("{PREFIX}{want}"), "{expr}");
    }
}

#[test]
fn a_reserved_word_is_accepted_when_the_limit_is_off() {
    assert_eq!(run("name = :w", false), "OK");
    assert_eq!(run("foo(a) AND name = :w", false), format!("{PREFIX}{FOO}"));
}
