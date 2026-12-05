// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the refusal of a `=`, `IN` or `BETWEEN` whose first operand
//! is repeated among the other operands. Only an ExecuteStatement SELECT with
//! no index is refused, so these tests parse as an ExecuteStatement request.

use super::*;

fn refusal(operator: &str, name: &str) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this operator or \
         function; operator: {operator}, first operand: [{name}]"
    )
}

fn request(sql: &str) -> PResult<Statement> {
    parse_for_single_execute_statement(sql, 0)
}

fn request_err(sql: &str) -> String {
    request(sql).unwrap_err().message
}

#[test]
fn a_repeated_first_operand_is_refused_in_each_measured_form() {
    for (condition, operator, name) in [
        ("a = @a", "=", "a"),
        ("@pk = @pk", "=", "pk"),
        ("a IN <<a>>", "IN", "a"),
        ("a IN <<@a>>", "IN", "a"),
        ("pk IN [@pk]", "IN", "pk"),
        ("a IN (@a, 2)", "IN", "a"),
        ("a BETWEEN @a AND 2", "BETWEEN", "a"),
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
fn only_an_execute_statement_select_is_refused() {
    for sql in [
        "UPDATE \"tbl\" SET x = 1 WHERE pk = 'a' AND a = a",
        "DELETE FROM \"tbl\" WHERE pk = 'a' AND a IN <<a>>",
        "DELETE FROM \"tbl\" WHERE pk = pk",
        "SELECT pk FROM \"tbl\".\"idx\" WHERE gk = gk",
        "SELECT pk FROM \"tbl\".\"nope\" WHERE gk = 'a' AND a = a",
    ] {
        assert!(request(sql).is_ok(), "{sql}");
    }
    // The same SELECT through a batch or transaction parse is not refused.
    assert!(
        parse_for_execute_statement("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND a = a", 0).is_ok(),
        "batch"
    );
    assert!(
        parse_for_request("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND a = a", 0).is_ok(),
        "transaction"
    );
    assert!(parse("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND a = a").is_ok());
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
    ] {
        let message = parse_for_single_execute_statement(sql, parameters)
            .unwrap_err()
            .message;
        assert!(message.starts_with(expected), "{sql}: {message}");
        let main = parse_for_single_execute_statement(&sql.replace("a = a", "a = b"), parameters)
            .unwrap_err()
            .message;
        assert_eq!(message, main, "{sql}");
    }
}

#[test]
fn operands_that_differ_are_not_refused() {
    for condition in [
        "a = b",
        "a = 'a'",
        "a IN <<b, 'a'>>",
        "a BETWEEN 1 AND b",
        "'a' = 'a'",
        "a <> a",
        "a NOT IN <<a>>",
        "a NOT BETWEEN a AND 2",
        "a.b = a.b",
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
