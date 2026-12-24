// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Expressions whose calls nest past the depth limit get the fault the
//! service names, measured in us-east-1 on 2026-12-24 at 150, 151 and 300
//! levels, two sends each.

use std::collections::HashMap;

use super::*;
use crate::expression::test_timeout::within_10_s;
use crate::expression::tokenize_with_limit;
use crate::types::AttributeValue;

const LIMIT: usize = 150;

const UPDATE_TOO_DEEP: &str = "Invalid UpdateExpression: expression nesting depth exceeded";
const NESTED_LIST_APPEND: &str = "Invalid UpdateExpression: The function is not allowed to be used this way in an expression; function: list_append";
const UPDATE_UNDEFINED_U: &str = "Invalid UpdateExpression: An expression attribute value used in expression is not defined; attribute value: :u";
const FILTER_UNDEFINED_U: &str = "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :u";
const FILTER_NO_FOO: &str = "Invalid FilterExpression: Invalid function name; function: foo";
const FILTER_SIZE_OF_N: &str = "Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N";

fn nest(call: &str, levels: usize, inner: &str) -> String {
    format!("{}{inner}{}", call.repeat(levels), ")".repeat(levels))
}

fn maps() -> ExpressionMaps {
    let values = HashMap::from([
        ("v".to_owned(), AttributeValue::L(Vec::new())),
        ("n".to_owned(), AttributeValue::N("1".to_owned())),
    ]);
    ExpressionMaps::new(HashMap::new(), values)
}

fn message(err: Option<DynamoDbError>) -> String {
    match err {
        Some(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

fn update(expr: &str) -> Option<DynamoDbError> {
    let tokens = tokenize_with_limit(expr, usize::MAX).expect("tokens");
    update_past_depth(&tokens, expr, LIMIT, None, &maps(), true)
}

fn filter(expr: &str) -> Option<DynamoDbError> {
    let tokens = tokenize_with_limit(expr, usize::MAX).expect("tokens");
    condition_past_depth(
        &tokens,
        expr,
        LIMIT,
        None,
        &maps(),
        ExpressionKind::Filter,
        false,
    )
}

#[test]
fn update_calls_past_the_limit_answer_the_first_fault() {
    let rows = [
        (
            "SET a = ".to_owned() + &nest("list_append(a, ", 151, ":v"),
            NESTED_LIST_APPEND,
        ),
        (
            "SET a = ".to_owned() + &nest("foo(", 151, ":u"),
            UPDATE_UNDEFINED_U,
        ),
        (
            "SET a = ".to_owned() + &nest("foo(", 300, ":u"),
            UPDATE_UNDEFINED_U,
        ),
        (
            "SET a = ".to_owned() + &nest("foo(", 151, ":v"),
            "Invalid UpdateExpression: Invalid function name; function: foo",
        ),
        (
            "SET a = ".to_owned()
                + &nest("list_append(a, ", 75, &nest("if_not_exists(a, ", 76, ":v")),
            NESTED_LIST_APPEND,
        ),
        (
            "SET a = ".to_owned()
                + &nest("if_not_exists(a, ", 75, &nest("list_append(a, ", 76, ":v")),
            NESTED_LIST_APPEND,
        ),
        (
            "SET a = ".to_owned() + &nest("if_not_exists(a, ", 150, "foo(:v)"),
            "Invalid UpdateExpression: Invalid function name; function: foo",
        ),
        (
            "SET a = ".to_owned() + &nest("if_not_exists(a, ", 151, ":u"),
            UPDATE_UNDEFINED_U,
        ),
        (
            "SET a = ".to_owned() + &nest("if_not_exists(a, ", 150, "list_append(a, :v)"),
            NESTED_LIST_APPEND,
        ),
        (
            "SET a = ".to_owned()
                + &nest("if_not_exists(a, ", 150, "list_append(a, :v)")
                + ", b = :u",
            NESTED_LIST_APPEND,
        ),
        (
            "SET a = ".to_owned() + &nest("if_not_exists(a, ", 150, "size(:v)"),
            "Invalid UpdateExpression: The function is not allowed in an update expression; function: size",
        ),
    ];
    for (expr, expected) in rows {
        assert_eq!(message(update(&expr)), expected, "{expr}");
    }
}

#[test]
fn update_faults_keep_written_order_around_a_deep_value() {
    let deep = nest("if_not_exists(a, ", 151, ":v");
    let rows = [
        (
            format!("SET a = foo(:n), b = {deep}"),
            "Invalid UpdateExpression: Invalid function name; function: foo",
        ),
        (format!("SET b = {deep}, a = :u"), UPDATE_UNDEFINED_U),
        (
            format!("SET b = {deep}, out = :n"),
            "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: out",
        ),
        (
            format!("SET out = :n, b = {deep}"),
            "Invalid UpdateExpression: Attribute name is a reserved keyword; reserved keyword: out",
        ),
        (
            format!("SET b = {}, out = :n", nest("list_append(a, ", 151, ":v")),
            NESTED_LIST_APPEND,
        ),
        (
            format!("SET b = {deep} +"),
            "Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"+\"",
        ),
    ];
    for (expr, expected) in rows {
        assert_eq!(message(update(&expr)), expected, "{expr}");
    }
}

#[test]
fn a_valid_update_past_the_limit_keeps_the_depth_refusal() {
    let expr = "SET a = ".to_owned() + &nest("if_not_exists(a, ", 151, ":v");
    assert_eq!(message(update(&expr)), UPDATE_TOO_DEEP);
}

#[test]
fn expressions_within_the_limit_are_left_to_the_normal_path() {
    assert!(update(&("SET a = ".to_owned() + &nest("if_not_exists(a, ", LIMIT, ":u"))).is_none());
    assert!(filter(&(nest("foo(", LIMIT, "a") + " = :n")).is_none());
}

#[test]
fn filter_calls_past_the_limit_answer_the_first_fault() {
    let rows = [
        (nest("foo(", 150, "size(a)") + " = :n", FILTER_NO_FOO),
        (nest("foo(", 300, "size(a)") + " = :n", FILTER_NO_FOO),
        (nest("size(", 151, "a") + " > :n", FILTER_SIZE_OF_N),
        (nest("size(", 150, "foo(a)") + " > :n", FILTER_NO_FOO),
        (nest("size(", 151, ":u") + " > :n", FILTER_UNDEFINED_U),
        (nest("foo(", 151, ":u") + " = :n", FILTER_UNDEFINED_U),
        (
            format!("contains(a, {})", nest("size(", 151, "a")),
            FILTER_SIZE_OF_N,
        ),
        (
            format!("foo(a) = :n AND {} > :n", nest("size(", 151, "a")),
            FILTER_NO_FOO,
        ),
        (
            format!("{} > :n AND b = :u", nest("size(", 151, "a")),
            FILTER_SIZE_OF_N,
        ),
        (
            nest("foo(", 151, "a") + " = :n AND",
            "Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"AND\"",
        ),
    ];
    for (expr, expected) in rows {
        assert_eq!(message(filter(&expr)), expected, "{expr}");
    }
}

#[test]
fn far_past_the_limit_the_chunks_keep_the_stack_bounded() {
    let update_expr = "SET a = ".to_owned() + &nest("foo(", 50_000, ":u");
    let filter_expr = nest("foo(", 50_000, ":u") + " = :n";
    let answers = within_10_s("50,000 nested calls", move || {
        std::thread::Builder::new()
            .stack_size(1 << 20)
            .spawn(move || (message(update(&update_expr)), message(filter(&filter_expr))))
            .expect("spawn the parse thread")
            .join()
            .expect("the parse thread did not panic")
    });
    assert_eq!(
        answers,
        (UPDATE_UNDEFINED_U.to_owned(), FILTER_UNDEFINED_U.to_owned())
    );
}
