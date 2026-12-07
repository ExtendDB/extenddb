// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the refusal of a comparison, `IN` or `BETWEEN` (with or
//! without `NOT`) whose first operand path is repeated among the other
//! operands. The refusal applies to every statement kind with a WHERE.

use super::*;

fn refusal(operator: &str, name: &str) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this operator or \
         function; operator: {operator}, first operand: {name}"
    )
}

fn request(sql: &str) -> PResult<Statement> {
    parse_for_execute_statement(sql, 0)
}

fn request_err(sql: &str) -> String {
    request(sql).unwrap_err().message
}

#[test]
fn a_repeated_first_operand_is_refused_in_each_measured_form() {
    for (condition, operator, name) in [
        ("a = @a", "=", "[a]"),
        ("@pk = @pk", "=", "[pk]"),
        ("a IN <<a>>", "IN", "[a]"),
        ("a IN <<@a>>", "IN", "[a]"),
        ("pk IN [@pk]", "IN", "[pk]"),
        ("a IN (@a, 2)", "IN", "[a]"),
        ("a BETWEEN @a AND 2", "BETWEEN", "[a]"),
        ("a BETWEEN 1 AND @a", "BETWEEN", "[a]"),
    ] {
        assert_eq!(
            request_err(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {condition}"
            )),
            refusal(operator, name),
            "{condition}"
        );
    }
}

#[test]
fn the_other_comparisons_not_in_not_between_and_nested_paths_are_refused() {
    for (condition, operator, name) in [
        ("a <> a", "<>", "[a]"),
        ("a < a", "<", "[a]"),
        ("a <= a", "<=", "[a]"),
        ("a > a", ">", "[a]"),
        ("a >= a", ">=", "[a]"),
        ("a NOT IN <<a>>", "IN", "[a]"),
        ("a NOT BETWEEN a AND 2", "BETWEEN", "[a]"),
        ("a.b = a.b", "=", "[a, b]"),
        ("a[0] = a[0]", "=", "[a, [0]]"),
        ("a.b[1].c IN (a.b[1].c, 2)", "IN", "[a, b, [1], c]"),
    ] {
        assert_eq!(
            request_err(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {condition}"
            )),
            refusal(operator, name),
            "{condition}"
        );
    }
}

#[test]
fn every_statement_kind_and_request_kind_is_refused() {
    let expected = refusal("=", "[a]");
    for sql in [
        "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND a = a",
        "SELECT pk FROM \"tbl\".\"idx\" WHERE gk = gk",
        "SELECT pk FROM \"tbl\".\"nope\" WHERE gk = 'a' AND a = a",
        "UPDATE \"tbl\" SET x = 1 WHERE pk = 'a' AND a = a",
        "DELETE FROM \"tbl\" WHERE pk = 'a' AND a = a",
    ] {
        let expected = if sql.contains("gk = gk") {
            refusal("=", "[gk]")
        } else {
            expected.clone()
        };
        assert_eq!(
            request_err(sql),
            expected,
            "ExecuteStatement or batch: {sql}"
        );
        assert_eq!(
            parse_for_request(sql, 0).unwrap_err().message,
            expected,
            "transaction: {sql}"
        );
        assert_eq!(parse(sql).unwrap_err().message, expected, "{sql}");
    }
    assert_eq!(
        request_err("DELETE FROM \"tbl\" WHERE pk = pk"),
        refusal("=", "[pk]")
    );
}

#[test]
fn the_other_refusals_of_the_statement_come_first() {
    // Each of these answered with its own refusal before the distinct operand
    // check existed, and still does.
    for (sql, parameters, expected) in [
        (
            "SELECT pk FROM \"tbl\" WHERE a = a AND x = 1e999",
            0,
            "Number overflow",
        ),
        (
            "SELECT pk FROM \"tbl\" WHERE a = a AND x = ?",
            0,
            PARAMETER_COUNT_MISMATCH,
        ),
        (
            "UPDATE \"tbl\" SET x = 1 WHERE pk = 'a' AND a = a AND x = ?",
            0,
            PARAMETER_COUNT_MISMATCH,
        ),
    ] {
        let message = parse_for_execute_statement(sql, parameters)
            .unwrap_err()
            .message;
        assert!(message.starts_with(expected), "{sql}: {message}");
        let main = parse_for_execute_statement(&sql.replace("a = a", "a = b"), parameters)
            .unwrap_err()
            .message;
        assert_eq!(message, main, "{sql}");
    }
}

#[test]
fn a_projected_call_keeps_its_refusal() {
    // A COUNT(*) or null projection is refused for itself; the repeat does not
    // replace it (the projection refusal is the engine's, so the parse passes).
    for sql in [
        "SELECT COUNT(*) FROM \"tbl\" WHERE pk = 'a' AND a = a",
        "SELECT null FROM \"tbl\" WHERE pk = 'a' AND a = a",
    ] {
        let Ok(Statement::Select(select)) = request(sql) else {
            panic!("expected a SELECT that parses: {sql}");
        };
        assert!(select.projection_error.is_some(), "{sql}");
    }
}

#[test]
fn operands_that_differ_are_not_refused() {
    for condition in [
        "a = b",
        "a = 'a'",
        "a = A",
        "a = a.b",
        "a.b = a.c",
        "a[0] = a[1]",
        "a.b = a",
        "x IN (a, a)",
        "a IN <<b, 'a'>>",
        "a BETWEEN 1 AND b",
        "'a' = 'a'",
        "a <> b",
        "a NOT IN <<b>>",
        "a NOT BETWEEN b AND 2",
    ] {
        assert!(
            request(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {condition}"
            ))
            .is_ok(),
            "{condition}"
        );
    }
}

#[test]
fn a_syntax_error_in_the_statement_comes_first() {
    let m = request_err("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND a = a AND b IN");
    assert!(!m.starts_with("The first operand must be distinct"), "{m}");
}
