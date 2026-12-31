// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A syntax error and redundant parentheses come ahead of a reserved word.
//! Measured 2026-12-24 (us-east-1), each request twice: PutItem for the
//! conditions, Scan for the filter, GetItem for the projections and Query for
//! the key condition.

use super::*;
use extenddb_core::limits::LimitsConfig;

fn maps() -> ExpressionMaps {
    let values = HashMap::from([(":v".to_owned(), AttributeValue::S("x".to_owned()))]);
    build_expression_maps(None, Some(&values))
}

fn message(result: Result<impl std::fmt::Debug, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

fn syntax(kind: &str, token: &str, near: &str) -> String {
    format!("Invalid {kind}: Syntax error; token: \"{token}\", near: \"{near}\"")
}

fn reserved(kind: &str, word: &str) -> String {
    format!("Invalid {kind}: Attribute name is a reserved keyword; reserved keyword: {word}")
}

const REDUNDANT: &str = "The expression has redundant parentheses;";

fn condition(expr: &str, kind: ExpressionKind) -> String {
    let limits = LimitsConfig::default();
    message(parse_condition_checked(expr, &maps(), &limits, false, kind))
}

fn key_condition(expr: &str) -> String {
    let limits = LimitsConfig::default();
    message(parse_key_condition_expr(expr, &maps(), &limits))
}

#[test]
fn a_condition_answers_the_syntax_error_ahead_of_a_reserved_word() {
    let kind = ExpressionKind::Condition;
    let label = "ConditionExpression";
    assert_eq!(condition("status", kind), syntax(label, "<EOF>", "status"));
    assert_eq!(condition("status =", kind), syntax(label, "<EOF>", "="));
    assert_eq!(
        condition("((status = :v))", kind),
        format!("Invalid {label}: {REDUNDANT}")
    );
    assert_eq!(condition("status = :v", kind), reserved(label, "status"));
}

#[test]
fn a_filter_answers_the_syntax_error_ahead_of_a_reserved_word() {
    let kind = ExpressionKind::Filter;
    let label = "FilterExpression";
    assert_eq!(
        condition("some-name = :v", kind),
        syntax(label, "-", "some-name")
    );
    assert_eq!(condition("status = :v", kind), reserved(label, "status"));
    assert_eq!(
        condition("#v = :v AND ((status = :v))", kind),
        format!("Invalid {label}: {REDUNDANT}")
    );
}

#[test]
fn a_projection_answers_the_syntax_error_ahead_of_a_reserved_word() {
    let limits = LimitsConfig::default();
    let label = "ProjectionExpression";
    assert_eq!(
        message(parse_projection_expr("some-name", &limits)),
        syntax(label, "-", "some-name")
    );
    assert_eq!(
        message(parse_projection_expr("status", &limits)),
        reserved(label, "status")
    );
}

#[test]
fn a_key_condition_answers_the_syntax_error_ahead_of_a_reserved_word() {
    let label = "KeyConditionExpression";
    assert_eq!(key_condition("pk-name = :v"), syntax(label, "-", "pk-name"));
    assert_eq!(
        key_condition("((status = :v))"),
        format!("Invalid {label}: {REDUNDANT}")
    );
    assert_eq!(
        key_condition("pk = :v AND ((status = :v))"),
        format!("Invalid {label}: {REDUNDANT}")
    );
    assert_eq!(key_condition("status = :v"), reserved(label, "status"));
}

#[test]
fn a_reserved_word_answers_ahead_of_the_refusals_that_are_no_syntax_error() {
    // Measured 2026-12-30 (us-east-1), Scan and PutItem, each twice. The
    // service reads each of these, so the reserved word is the answer.
    let kind = ExpressionKind::Condition;
    let label = "ConditionExpression";
    for expr in [
        "status = (:v)",
        "(a) = :v AND status = :v",
        "(:v) = a AND status = :v",
        "(size(a)) = :v AND status = :v",
        "size((a)) = :v AND status = :v",
        "attribute_exists((a)) AND status = :v",
        "a IN ((:v)) AND status = :v",
    ] {
        assert_eq!(condition(expr, kind), reserved(label, "status"), "{expr}");
    }
    // A syntax error still comes first.
    assert_eq!(
        condition("(a) AND status = :v", kind),
        syntax(label, "AND", ") AND status")
    );
}

#[test]
fn without_the_reserved_word_check_a_syntax_error_still_answers() {
    let limits = LimitsConfig {
        enforce_reserved_keywords: false,
        ..LimitsConfig::default()
    };
    let kind = ExpressionKind::Condition;
    assert!(parse_condition_checked("status = :v", &maps(), &limits, false, kind).is_ok());
    assert_eq!(
        message(parse_condition_checked(
            "status",
            &maps(),
            &limits,
            false,
            kind
        )),
        syntax("ConditionExpression", "<EOF>", "status")
    );
    assert!(parse_projection_expr("status", &limits).is_ok());
}
