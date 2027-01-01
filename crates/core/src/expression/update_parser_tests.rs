// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The update-expression parser tests.

use super::*;
use crate::expression::ast::{ArithOp, Expr, PathElement, UpdateAction};
use crate::expression::tokenizer::tokenize;

fn parse(input: &str) -> Result<Vec<UpdateAction>, DynamoDbError> {
    let tokens = tokenize(input)?;
    parse_update(&tokens)
}

#[test]
fn parse_simple_set() {
    let actions = parse("SET price = :p").unwrap();
    assert_eq!(actions.len(), 1);
    assert!(matches!(&actions[0], UpdateAction::Set { path, .. } if path.len() == 1));
}

#[test]
fn parse_multiple_set_actions() {
    let actions = parse("SET a = :v1, b = :v2, c = :v3").unwrap();
    assert_eq!(actions.len(), 3);
    assert!(
        actions
            .iter()
            .all(|a| matches!(a, UpdateAction::Set { .. }))
    );
}

#[test]
fn parse_set_with_arithmetic_add() {
    let actions = parse("SET price = price + :inc").unwrap();
    assert_eq!(actions.len(), 1);
    if let UpdateAction::Set { value, .. } = &actions[0] {
        assert!(matches!(
            value,
            Expr::Arithmetic {
                op: ArithOp::Add,
                ..
            }
        ));
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn parse_set_with_arithmetic_sub() {
    let actions = parse("SET stock = stock - :dec").unwrap();
    if let UpdateAction::Set { value, .. } = &actions[0] {
        assert!(matches!(
            value,
            Expr::Arithmetic {
                op: ArithOp::Sub,
                ..
            }
        ));
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn parse_set_with_if_not_exists() {
    let actions = parse("SET price = if_not_exists(price, :default)").unwrap();
    if let UpdateAction::Set { value, .. } = &actions[0] {
        if let Expr::Function { name, args } = value {
            assert_eq!(name, "if_not_exists");
            assert_eq!(args.len(), 2);
        } else {
            panic!("Expected Function expression");
        }
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn parse_set_with_list_append() {
    let actions = parse("SET tags = list_append(tags, :newtags)").unwrap();
    if let UpdateAction::Set { value, .. } = &actions[0] {
        assert!(matches!(value, Expr::Function { name, .. } if name == "list_append"));
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn parse_simple_remove() {
    let actions = parse("REMOVE oldattr").unwrap();
    assert_eq!(actions.len(), 1);
    assert!(matches!(&actions[0], UpdateAction::Remove { .. }));
}

#[test]
fn parse_multiple_remove() {
    let actions = parse("REMOVE a, b, c").unwrap();
    assert_eq!(actions.len(), 3);
}

#[test]
fn parse_set_and_remove_combined() {
    let actions = parse("SET a = :v REMOVE b").unwrap();
    assert_eq!(actions.len(), 2);
    assert!(matches!(&actions[0], UpdateAction::Set { .. }));
    assert!(matches!(&actions[1], UpdateAction::Remove { .. }));
}

#[test]
fn parse_add_action() {
    let actions = parse("ADD counter :inc").unwrap();
    assert_eq!(actions.len(), 1);
    assert!(matches!(&actions[0], UpdateAction::Add { .. }));
}

#[test]
fn parse_delete_action() {
    let actions = parse("DELETE colors :remove_colors").unwrap();
    assert_eq!(actions.len(), 1);
    assert!(matches!(&actions[0], UpdateAction::Delete { .. }));
}

#[test]
fn parse_all_four_action_types() {
    let actions = parse("SET a = :v ADD b :inc DELETE c :rm REMOVE d").unwrap();
    assert_eq!(actions.len(), 4);
}

#[test]
fn parse_nested_path_in_set() {
    let actions = parse("SET address.city = :city").unwrap();
    if let UpdateAction::Set { path, .. } = &actions[0] {
        assert_eq!(path.len(), 2);
        assert_eq!(path[0], PathElement::Attribute("address".into()));
        assert_eq!(path[1], PathElement::Attribute("city".into()));
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn parse_list_index_in_set() {
    let actions = parse("SET items[0] = :v").unwrap();
    if let UpdateAction::Set { path, .. } = &actions[0] {
        assert_eq!(path.len(), 2);
        assert_eq!(path[1], PathElement::Index(0));
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn parse_empty_expression_rejected() {
    let tokens = tokenize("").unwrap();
    // Empty tokens, so parse_update must fail.
    let err = parse_update(&tokens).unwrap_err();
    assert!(
        matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("at least one action"))
    );
}

#[test]
fn parse_invalid_action_keyword_rejected() {
    // A token where a section keyword is required is the service's syntax
    // error; without a source the window joins the token texts.
    let err = parse("price = :v").unwrap_err();
    assert!(matches!(err, DynamoDbError::ValidationException(msg)
        if msg == "Invalid UpdateExpression: Syntax error; token: \"price\", near: \"price =\""));
}

#[test]
fn parse_name_ref_in_path() {
    let actions = parse("SET #n = :v").unwrap();
    if let UpdateAction::Set { path, .. } = &actions[0] {
        assert_eq!(path[0], PathElement::Attribute("#n".into()));
    } else {
        panic!("Expected Set action");
    }
}

#[test]
fn redundant_parens_rejected() {
    let err = parse("SET c = ((c - :v))").unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(msg) if msg.contains("redundant parentheses")),
        "Expected redundant parens error, got: {err:?}"
    );
}

#[test]
fn single_parens_accepted() {
    let actions = parse("SET c = (c - :v)").unwrap();
    assert!(matches!(&actions[0], UpdateAction::Set { .. }));
}

#[test]
fn unmatched_paren_rejected() {
    // Opening paren with no matching close must be a ValidationException,
    // not a panic or a silently-accepted expression.
    assert_eq!(upd_msg("SET c = (c - :v"), syntax("<EOF>", ":v"));
}

#[test]
fn unmatched_close_paren_rejected() {
    // A stray closing paren with no matching open must also be rejected.
    let err = parse("SET c = c - :v)").unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(_)),
        "Expected validation error for stray ')', got: {err:?}"
    );
}

// Syntax error wording measured 2026-10-25 (us-east-1) on UpdateItem.

fn upd_msg(src: &str) -> String {
    match parse_update_from(&tokenize(src).unwrap(), src, DEFAULT_MAX_DEPTH) {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

fn syntax(token: &str, near: &str) -> String {
    format!("Invalid UpdateExpression: Syntax error; token: \"{token}\", near: \"{near}\"")
}

#[test]
fn measured_update_syntax_errors() {
    assert_eq!(upd_msg("SET #v = = :v"), syntax("=", "= = :v")); // [d24]
    assert_eq!(upd_msg("SET #v = :v + + :v"), syntax("+", "+ + :v")); // [d25]
    assert_eq!(upd_msg("SET #v = :v,"), syntax("<EOF>", ",")); // [d26]
    assert_eq!(upd_msg("SET #v = :v + :v + :v"), syntax("+", ":v + :v")); // [b07]
    assert_eq!(upd_msg("SET #v = :v +"), syntax("<EOF>", "+")); // [u08]
    assert_eq!(upd_msg("SET #v = :v REMOVE"), syntax("<EOF>", "REMOVE")); // [u10]
    assert_eq!(upd_msg("SET = :v"), syntax("=", "SET = :v")); // [u11]
    assert_eq!(upd_msg("SET #v :v"), syntax(":v", "#v :v")); // [u12]
}

#[test]
fn the_window_is_found_by_token_position() {
    // [x26] measured 2026-11-19: the second `+` of the second action is the
    // offending token. A search for the token's text would find the first
    // `+` and quote "+ :b, #w".
    assert_eq!(
        upd_msg("SET #v = :a + :b, #w = :c + :d + :e"),
        syntax("+", ":d + :e")
    );
}

#[test]
fn add_and_delete_values_answer_the_syntax_error() {
    // Measured 2026-11-19 (us-east-1), probe cases in brackets: any token
    // where the value is required, and the end of input.
    let rows = [
        ("x07", "ADD #v = :v", "=", "#v = :v"),
        ("x08", "DELETE #v = :v", "=", "#v = :v"),
        ("x09", "ADD #v", "<EOF>", "#v"),
        ("x10", "DELETE #v", "<EOF>", "#v"),
        ("x11", "ADD #v #w", "#w", "#v #w"),
        ("x27", "ADD #v, #w", ",", "#v, #w"),
        ("x29", "ADD #v (:v)", "(", "#v (:v"),
        ("x30", "DELETE #v AND :v", "AND", "#v AND :v"),
    ];
    for (case, src, token, near) in rows {
        assert_eq!(upd_msg(src), syntax(token, near), "{case}");
    }
}

#[test]
fn a_group_in_a_function_operand_holds_one_operand() {
    // Measured 2026-12-24 (us-east-1), twice each, probe rows first.
    let rows = [
        ("R1", "SET a = if_not_exists(a, (:n + :n))", "+", ":n + :n"),
        ("R2", "SET a = if_not_exists(a, (:n - :n))", "-", ":n - :n"),
        ("R3", "SET a = list_append(a, (:l + :l))", "+", ":l + :l"),
        ("R4", "SET a = list_append((:l + :l), a)", "+", ":l + :l"),
        (
            "R10",
            "SET a = if_not_exists(a, (:n + :n)), b = :n",
            "+",
            ":n + :n",
        ),
        ("R11", "SET a = foo(a, (:n + :n))", "+", ":n + :n"),
        ("R12", "SET a = if_not_exists(a, (b + :n))", "+", "b + :n"),
        ("R13", "SET a = if_not_exists(a, (#b + :n))", "+", "#b + :n"),
        ("R15", "SET a = if_not_exists(a, (:n +))", "+", ":n +)"),
        (
            "R16",
            "SET a = if_not_exists(a, (if_not_exists(b, (:n + :n))))",
            "+",
            ":n + :n",
        ),
        ("R17", "SET a = if_not_exists(a, (:n + :n", "+", ":n + :n"),
        (
            "R20",
            "SET a = :n + if_not_exists(a, (:n + :n))",
            "+",
            ":n + :n",
        ),
        (
            "R21",
            "SET a = if_not_exists(a, (:n + :n + :n))",
            "+",
            ":n + :n",
        ),
        (
            "R22",
            "SET a = if_not_exists(a, (:n + :undef))",
            "+",
            ":n + :undef",
        ),
        (
            "R23",
            "SET a = if_not_exists(a, (:n + :n)) REMOVE c",
            "+",
            ":n + :n",
        ),
        (
            "R24",
            "SET a = if_not_exists(a, ( :n  +  :n ))",
            "+",
            ":n  +  :n",
        ),
        ("R27", "SET a = if_not_exists(a, (:n - b))", "-", ":n - b"),
        (
            "R28",
            "SET a = list_append(if_not_exists(b, (:l + :l)), :l)",
            "+",
            ":l + :l",
        ),
        ("Z4", "SET a = if_not_exists(a, (:n :n))", ":n", ":n :n)"),
        (
            "U6",
            "SET a = if_not_exists(a, (b.c[0] + :n))",
            "+",
            "] + :n",
        ),
        ("E2", "SET a = if_not_exists(a, ((:n) + :n))", "+", ") + :n"),
        (
            "E3",
            "SET a = list_append(a, ((:l + :l) + :l))",
            "+",
            ":l + :l",
        ),
        (
            "U11",
            "SET b = :n, a = list_append((:l - :l), :l)",
            "-",
            ":l - :l",
        ),
        ("Z5", "SET a = if_not_exists(a, (:n", "<EOF>", ":n"),
    ];
    for (case, src, token, near) in rows {
        assert_eq!(upd_msg(src), syntax(token, near), "{case}");
    }
    for src in [
        "SET a = if_not_exists(a, (:n))",
        "SET a = if_not_exists(a, (if_not_exists(b, :n)))",
        "SET a = (:n + :n)",
        "SET a = list_append(a, (:l))",
        "SET a = if_not_exists((a), :n)",
        "SET a = if_not_exists(a, (:n)) + :n",
        "SET a = list_append(a, (if_not_exists(b, :l)))",
    ] {
        assert!(parse(src).is_ok(), "{src}");
    }
}

#[test]
fn a_group_that_holds_a_sum_is_no_operand_of_a_sum() {
    // Measured 2026-12-25 (us-east-1), twice each, probe rows first.
    let rows = [
        ("U1", "SET a = s + (z + :v)", "+", "z + :v"),
        ("U2", "SET a = (z + :v) + s", "+", ") + s"),
        ("U3", "SET a = (:v + :v) + :v", "+", ") + :v"),
        ("U4", "SET a = :v - (:v + :v)", "+", ":v + :v"),
        ("U5", "SET a = n - (:v - :v)", "-", ":v - :v"),
        ("U6", "SET a = (n - :v) - :v", "-", ") - :v"),
        ("U7", "SET a = (n + :v) - :v", "-", ") - :v"),
        ("U8", "SET a = n + (:v - :v)", "-", ":v - :v"),
        ("U9", "SET a = ((n) + :v) + :v", "+", ") + :v"),
        ("U10", "SET a = (n) + ((:v) + :v)", "+", ") + :v"),
        ("U11", "SET a = (n + :v) + (n + :v)", "+", ") + ("),
        ("U12", "SET a = n + (:v + :v) + :v", "+", ":v + :v"),
        ("U13", "SET a = (#n + :v) + :v", "+", ") + :v"),
        (
            "U14",
            "SET a = if_not_exists(n, :v) + (n + :v)",
            "+",
            "n + :v",
        ),
        (
            "U15",
            "SET a = (if_not_exists(n, :v) + :v) + :v",
            "+",
            ") + :v",
        ),
        ("U17", "SET a = (n + :v) + :undef", "+", ") + :undef"),
        ("U18", "SET a = (n + :v) + :v, b = :zz", "+", ") + :v"),
        ("U19", "SET a = (out + :v) + :v", "+", ") + :v"),
        ("U21", "SET a = n + (:v + :v) REMOVE b", "+", ":v + :v"),
        ("U22", "SET b = :v, a = n + (:v + :v)", "+", ":v + :v"),
        ("U25", "SET a = (n + :v) +", "+", ") +"),
        ("U26", "SET a = (n + :v) + :v :v", "+", ") + :v"),
        ("Dgr2", "SET a = (:v) + ((:v) + (:v))", "+", ") + ("),
    ];
    for (case, src, token, near) in rows {
        assert_eq!(upd_msg(src), syntax(token, near), "{case}");
    }
    for src in [
        "SET a = (n - :v)",
        "SET a = (n) + :v",
        "SET a = n + (:v)",
        "SET a = ((:v) + :v)",
        "SET a = (:v) + (:v)",
        "SET a = (if_not_exists(n, :v)) + :v",
        "SET a = n + (if_not_exists(n, :v))",
    ] {
        assert!(parse(src).is_ok(), "{src}");
    }
}

#[test]
fn a_translated_update_keeps_a_sum_in_an_operand_group() {
    // The service runs both in a PartiQL statement (measured 2026-12-25).
    for src in ["SET #a = (#n + :v) + :v", "SET #a = #n + (:v + :v)"] {
        let tokens = tokenize(src).unwrap();
        assert!(
            parse_translated_update(&tokens, src, DEFAULT_MAX_DEPTH).is_ok(),
            "{src}"
        );
    }
}

#[test]
fn a_translated_update_keeps_a_sum_in_a_function_operand_group() {
    let src = "SET #a = if_not_exists(#q, ((#a + :v) + :v))";
    let tokens = tokenize(src).unwrap();
    assert!(parse_translated_update(&tokens, src, DEFAULT_MAX_DEPTH).is_ok());
    assert_eq!(upd_msg(src), syntax("+", "#a + :v"));
}

#[test]
fn every_update_grammar_fault_answers_the_syntax_error() {
    // Measured 2026-12-24 (us-east-1), UpdateItem, each request twice.
    let rows = [
        ("SET #v #a = :v", "#a", "#v #a ="),
        ("SET a, b = :v", ",", "a, b"),
        ("SET , b = :v", ",", "SET , b"),
        ("SET a = list_append(l, :v", "<EOF>", ":v"),
        ("SET a = if_not_exists(b, :v + :v)", "+", ":v + :v"),
        ("SET a = (:v = :v)", "=", ":v = :v"),
        ("SET a = (:v", "<EOF>", ":v"),
        ("SET a = :v + (:v", "<EOF>", ":v"),
        ("SET a..b = :v", ".", "..b"),
        ("SET a[] = :v", "]", "[] ="),
        ("REMOVE l[-1]", "-", "[-1"),
        ("SET a = 1", "1", "= 1"),
        ("SET a = 1,", "1", "= 1,"),
        ("SET a.1 = :v", "1", ".1 ="),
        ("SET some-name = :v", "-", "some-name"),
        ("SET a = :v,, b = :v", ",", ",, b"),
        ("SET a = :v, , b = :v", ",", ", , b"),
        ("SET a = list_append(), b = :v", ")", "(),"),
        ("SET a = if_not_exists(b, :v).c", ".", ").c"),
    ];
    for (src, token, near) in rows {
        assert_eq!(upd_msg(src), syntax(token, near), "{src}");
    }
}
