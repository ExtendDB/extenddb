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
fn a_repeated_operand_is_not_refused_in_an_update_or_a_delete() {
    for sql in [
        "UPDATE \"tbl\" SET x = 1 WHERE pk = 'a' AND a = a",
        "DELETE FROM \"tbl\" WHERE pk = 'a' AND a IN <<a>>",
    ] {
        assert!(request(sql).is_ok(), "{sql}");
    }
}

#[test]
fn a_delete_keyed_pk_equals_pk_leaves_the_key_rule_to_the_engine() {
    // Main answers this DELETE with the key equality refusal, which the
    // engine gives (`write_key_answer` in the engine tests). The parse passes.
    assert!(request("DELETE FROM \"tbl\" WHERE pk = pk").is_ok());
}

#[test]
fn a_missing_index_is_left_to_the_engine() {
    // Main answers a SELECT on an index that does not exist with the index
    // refusal, which the engine gives. The parse passes and keeps the index.
    for sql in [
        "SELECT pk FROM \"tbl\".\"nope\" WHERE gk = 'a' AND a = a",
        "SELECT pk FROM \"tbl\".\"idx\" WHERE gk = gk",
    ] {
        let Ok(Statement::Select(select)) = request(sql) else {
            panic!("expected a SELECT: {sql}");
        };
        assert!(select.from.index.is_some(), "{sql}");
    }
}

#[test]
fn a_batch_or_transaction_select_is_not_refused() {
    // Main answers a batch SELECT with the batch key rule, which the engine
    // gives. The parse passes.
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
