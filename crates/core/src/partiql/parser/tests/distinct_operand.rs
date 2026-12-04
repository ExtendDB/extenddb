// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the refusal of a `=`, `IN` or `BETWEEN` whose first operand
//! is repeated among the other operands.

use super::*;

fn refusal(operator: &str, name: &str) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this operator or \
         function; operator: {operator}, first operand: [{name}]"
    )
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
            err(&format!(
                "SELECT pk FROM \"t\" WHERE pk = 'a' AND {condition}"
            )),
            refusal(operator, name),
            "{condition}"
        );
    }
}

#[test]
fn the_refusal_is_given_for_a_write_condition_too() {
    for sql in [
        "UPDATE \"t\" SET x = 1 WHERE pk = 'a' AND a = a",
        "DELETE FROM \"t\" WHERE pk = 'a' AND a IN <<a>>",
    ] {
        assert!(
            err(sql).starts_with("The first operand must be distinct"),
            "{sql}"
        );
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
            parse(&format!(
                "SELECT pk FROM \"t\" WHERE pk = 'a' AND {condition}"
            ))
            .is_ok(),
            "{condition}"
        );
    }
}

#[test]
fn a_syntax_error_in_the_statement_comes_first() {
    let m = err("SELECT pk FROM \"t\" WHERE pk = 'a' AND a = a AND b IN");
    assert!(!m.starts_with("The first operand must be distinct"), "{m}");
}
