// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A syntax error comes ahead of a reserved word. Measured 2026-12-24
//! (us-east-1), each request twice: PutItem for the conditions, Scan for the
//! filter, GetItem for the projections and Query for the key condition.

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

fn condition(expr: &str, kind: ExpressionKind) -> String {
    let limits = LimitsConfig::default();
    message(parse_condition_checked(expr, &maps(), &limits, false, kind))
}

#[test]
fn a_condition_answers_the_syntax_error_ahead_of_a_reserved_word() {
    let kind = ExpressionKind::Condition;
    let label = "ConditionExpression";
    assert_eq!(condition("status", kind), syntax(label, "<EOF>", "status"));
    assert_eq!(condition("status =", kind), syntax(label, "<EOF>", "="));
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
    let limits = LimitsConfig::default();
    assert_eq!(
        message(parse_key_condition_expr("pk-name = :v", &maps(), &limits)),
        syntax("KeyConditionExpression", "-", "pk-name")
    );
}
