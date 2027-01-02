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
    update_past_depth(&tokens, expr, LIMIT, None, &maps(), true, false)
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

fn condition(expr: &str, max_depth: usize, function_operands: bool) -> Option<DynamoDbError> {
    let tokens = tokenize_with_limit(expr, usize::MAX).expect("tokens");
    condition_past_depth(
        &tokens,
        expr,
        max_depth,
        None,
        &maps(),
        ExpressionKind::Condition,
        function_operands,
    )
}

/// Measured 2026-12-24 with PutItem, UpdateItem and DeleteItem conditions,
/// two sends each: the condition names its own kind.
#[test]
fn condition_calls_past_the_limit_name_the_condition() {
    let rows = [
        (
            nest("size(", 151, "a") + " > :n",
            "Invalid ConditionExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N",
        ),
        (
            nest("foo(", 151, ":u") + " = :n",
            "Invalid ConditionExpression: An expression attribute value used in expression is not defined; attribute value: :u",
        ),
        (
            nest("foo(", 151, "size(a)") + " = :n",
            "Invalid ConditionExpression: Invalid function name; function: foo",
        ),
    ];
    for (expr, expected) in rows {
        assert_eq!(message(condition(&expr, LIMIT, false)), expected, "{expr}");
    }
}

/// Two deep operands, and faults behind, beside or inside chunks that hold
/// chunks of their own (measured 2026-12-24, Scan and UpdateItem, twice).
#[test]
fn faults_keep_written_order_across_chunks() {
    let filters = [
        (
            format!(
                "{} > :n AND {} > :n",
                nest("foo(", 151, "a"),
                nest("size(", 151, "a")
            ),
            FILTER_NO_FOO,
        ),
        (
            format!(
                "{} > :n AND {} > :n",
                nest("size(", 151, "a"),
                nest("foo(", 151, "a")
            ),
            FILTER_SIZE_OF_N,
        ),
        (nest("size(", 320, "a") + " > :n", FILTER_SIZE_OF_N),
        (
            nest("size(", 200, &nest("foo(", 120, "a")) + " > :n",
            FILTER_NO_FOO,
        ),
        (
            nest("size(", 160, &nest("size(", 160, "a")) + " > :n AND foo(a) = :n",
            FILTER_SIZE_OF_N,
        ),
        // Two leaves in one chunk (measured 2026-12-31, twice each order).
        (
            nest("foo(", 150, "foo(:u), foo(:w)") + " = :n",
            FILTER_UNDEFINED_U,
        ),
        (
            nest("foo(", 150, "foo(:w), foo(:u)") + " = :n",
            "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :w",
        ),
    ];
    for (expr, expected) in filters {
        assert_eq!(message(filter(&expr)), expected, "{expr}");
    }
    let deep = nest("if_not_exists(a, ", 151, ":v");
    let updates = [
        (
            format!("SET a = list_append({deep}, :u)"),
            UPDATE_UNDEFINED_U,
        ),
        (
            format!("SET a = list_append({deep}, foo(:v))"),
            "Invalid UpdateExpression: Invalid function name; function: foo",
        ),
    ];
    for (expr, expected) in updates {
        assert_eq!(message(update(&expr)), expected, "{expr}");
    }
}

/// A condition with no fault in its chunks keeps the depth refusal. A NOT
/// chain is not cut, so it keeps the refusal of the parser (#2724).
#[test]
fn a_condition_with_no_fault_keeps_the_depth_refusal() {
    let too_deep = "Invalid ConditionExpression: expression nesting depth exceeded";
    // With function operands (the PartiQL translation), a call other than
    // `size` may be an operand, so a chain of `contains` has no fault. Its
    // chunk is walked as an operand that may be such a call.
    let contains = format!(
        "contains(a, {})",
        nest("contains(a, ", 151, "attribute_exists(b)")
    );
    assert_eq!(message(condition(&contains, LIMIT, true)), too_deep);
    assert_eq!(
        message(condition(&contains, LIMIT, false)),
        "Invalid ConditionExpression: The function is not allowed to be used this way in an expression; function: attribute_exists"
    );
    assert!(condition(&("NOT ".repeat(151) + "a = :n"), LIMIT, false).is_none());
}

/// With `max_expression_depth = 0` no expression is cut, so each keeps the
/// answer of the parse that stops at the limit, faults or not.
#[test]
fn a_limit_of_zero_cuts_nothing() {
    let cut = within_10_s("max_expression_depth 0", || {
        let updates = [
            "SET a = if_not_exists(a, :v)",
            "SET a = size(:n)",
            "SET a = foo(:u)",
        ];
        let filters = [
            "size(a) = :n",
            "size(size(a)) = :n",
            "foo(:u) = :n",
            "size(a) = :u",
        ];
        let mut cut: Vec<&str> = updates
            .into_iter()
            .filter(|expr| {
                let tokens = tokenize_with_limit(expr, usize::MAX).expect("tokens");
                update_past_depth(&tokens, expr, 0, None, &maps(), true, false).is_some()
            })
            .collect();
        cut.extend(
            filters
                .into_iter()
                .filter(|expr| condition(expr, 0, false).is_some()),
        );
        cut
    });
    assert!(cut.is_empty(), "{cut:?}");
}

/// 150 calls around 700 sibling calls that each cross the limit, the shape
/// of 3956 bytes the service answers with `f` (measured 2026-12-31, Scan,
/// twice). The parse reads the whole expression once and each chunk once,
/// and each chunk keeps no room for leaves it does not have.
#[test]
fn sibling_cuts_parse_each_chunk_once() {
    let expr = format!(
        "{}{}a{} = :n",
        "f(".repeat(LIMIT),
        "f(a),".repeat(700),
        ")".repeat(LIMIT)
    );
    let tokens = tokenize_with_limit(&expr, usize::MAX).expect("tokens");
    let (mut roots, mut calls) = (0, 0);
    let chunked = parse_chunks(
        |cuts| {
            roots += 1;
            parser::parse_condition_cutting(&tokens, &expr, LIMIT, cuts)
        },
        |cuts, pos| {
            calls += 1;
            parser::parse_operand_call_cutting(&tokens, &expr, pos, LIMIT, cuts)
        },
    )
    .expect("no syntax error")
    .expect("the parse cuts calls");
    assert_eq!(
        (roots, calls, chunked.leaves.len(), chunked.chunks.len()),
        (1, 700, 700, 700)
    );
    let room: usize = chunked.chunks.iter().map(|c| c.leaves.capacity()).sum();
    assert_eq!(room, 0);
    assert_eq!(
        message(filter(&expr)),
        "Invalid FilterExpression: Invalid function name; function: f"
    );
}

/// The look-ahead for a parenthesised operand reads a call that crosses the
/// limit too. Only the parse after it takes the call as a leaf.
#[test]
fn a_parenthesised_call_is_cut_once() {
    let expr = format!("({}) AND a = :n", nest("f(", LIMIT + 1, "a"));
    let tokens = tokenize_with_limit(&expr, usize::MAX).expect("tokens");
    let chunked = parse_chunks(
        |cuts| parser::parse_condition_cutting(&tokens, &expr, LIMIT, cuts),
        |cuts, pos| parser::parse_operand_call_cutting(&tokens, &expr, pos, LIMIT, cuts),
    )
    .expect("no syntax error")
    .expect("the parse cuts a call");
    assert_eq!((chunked.leaves.len(), chunked.chunks.len()), (1, 1));
}

/// A syntax error inside a chunk comes before one after it, and gets the
/// text of the one level form (measured 2026-12-31, Scan, twice each: 151
/// nested `foo(` around `a a`, then ` = :n AND`, answers the inner `a` as
/// `foo(a a) = :n AND` does). A syntax error after the deep calls has the
/// service's text too (measured 2026-12-31, Scan, twice each: 151 nested
/// `size(` around `a`, then ` > :n :n`, answers as `size(a) > :n :n`).
#[test]
fn a_syntax_error_in_a_chunk_comes_first() {
    let one_level = "foo(a a) = :n AND";
    let tokens = tokenize_with_limit(one_level, usize::MAX).expect("tokens");
    let Err(DynamoDbError::ValidationException(expected)) =
        parser::parse_condition_from(&tokens, one_level, LIMIT)
    else {
        panic!("{one_level} parses");
    };
    let expr = nest("foo(", 151, "a a") + " = :n AND";
    assert_eq!(message(filter(&expr)), expected);
    let expr = nest("size(", 151, "a") + " > :n :n";
    assert_eq!(
        message(filter(&expr)),
        "Invalid ConditionExpression: Syntax error; token: \":n\", near: \":n :n\""
    );
}

/// An update translated from `PartiQL` may hold a sum in a function
/// operand's group past the limit too: the service runs the statement
/// (measured 2026-12-31, ExecuteStatement UPDATE with 151 nested
/// `if_not_exists(q, ` around `(a + 1) + 1`, twice), and a caller's
/// `UpdateExpression` of that shape answers the `+` (UpdateItem, twice).
#[test]
fn a_translated_update_holds_sums_past_the_limit() {
    let deep = "SET a = ".to_owned() + &nest("if_not_exists(a, ", 151, "(:n + :n)");
    let answer = |expr: &str, translated| {
        let tokens = tokenize_with_limit(expr, usize::MAX).expect("tokens");
        message(update_past_depth(
            &tokens,
            expr,
            LIMIT,
            None,
            &maps(),
            true,
            translated,
        ))
    };
    assert_eq!(answer(&deep, true), UPDATE_TOO_DEEP);
    assert_eq!(
        answer(&(deep.clone() + ", b = :u"), true),
        UPDATE_UNDEFINED_U
    );
    assert_eq!(
        answer(&deep, false),
        "Invalid UpdateExpression: Syntax error; token: \"+\", near: \":n + :n\""
    );
    // The root chunk, ahead of the deep value, holds a sum too.
    let rooted = format!(
        "SET b = if_not_exists(q, (:n + :n)), {}, c = :u",
        &deep[4..]
    );
    assert_eq!(answer(&rooted, true), UPDATE_UNDEFINED_U);
}

/// An unbalanced chain of calls ends every chunk at a syntax error, and the
/// error text reads only the tokens around the fault. At a limit of 1 the
/// parse of 64 KB ran for 12 s while each error read the whole token list.
#[test]
fn an_unbalanced_chain_at_a_small_limit_costs_little() {
    let expr = format!("{}a", "size(".repeat(12_800));
    let tokens = tokenize_with_limit(&expr, usize::MAX).expect("tokens");
    let err = within_10_s("an unbalanced chain at limit 1", move || {
        condition_past_depth(
            &tokens,
            &expr,
            1,
            None,
            &maps(),
            ExpressionKind::Condition,
            false,
        )
    });
    assert!(message(err).starts_with("Invalid ConditionExpression: Syntax error"));
}
