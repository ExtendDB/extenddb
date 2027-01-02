// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the refusal of a comparison, `IN`, `BETWEEN` (with or
//! without `NOT`), `contains`, `begins_with` or `attribute_type` whose first
//! operand path is repeated among the other operands. The refusal applies to
//! every statement kind with a WHERE.

use super::*;

fn refusal(operator: &str, name: &str) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this operator or \
         function; operator: {operator}, first operand: {name}"
    )
}

fn request(sql: &str) -> PResult<Statement> {
    parse_for_execute_statement(sql, &[])
}

/// `count` parameters, none of them refused by an ordering operator.
fn bound(count: usize) -> Vec<AttributeValue> {
    vec![AttributeValue::S(String::new()); count]
}

fn request_with(sql: &str, parameters: &[AttributeValue]) -> PResult<Statement> {
    parse_for_execute_statement(sql, parameters)
}

const BOOL_GREATER: &str = "Incorrect operand type for operator or function; operator or \
                            function: >, operand type: BOOL";
const BOOL_BETWEEN: &str = "Incorrect operand type for operator or function; operator or \
                            function: BETWEEN, operand type: BOOL";

const BOOL_GREATER_EQUAL: &str = "Incorrect operand type for operator or function; operator or \
                                  function: >=, operand type: BOOL";
const NULL_GREATER: &str = "Incorrect operand type for operator or function; operator or \
                            function: >, operand type: NULL";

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
        ("a != a", "<>", "[a]"),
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
            parse_for_request(sql, &[]).unwrap_err().message,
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
        let message = parse_for_execute_statement(sql, &bound(parameters))
            .unwrap_err()
            .message;
        assert!(message.starts_with(expected), "{sql}: {message}");
        let main = parse_for_execute_statement(&sql.replace("a = a", "a = b"), &bound(parameters))
            .unwrap_err()
            .message;
        assert_eq!(message, main, "{sql}");
    }
}

#[test]
fn a_repeat_comes_before_the_operator_count_of_the_set_values() {
    // 301 operators in the SET values (measured in us-east-1 on 2026-12-12,
    // four times for each repeat over two tables, and on 2026-12-13 twice
    // each with `1e200` and with nested calls).
    let flat = (0..301)
        .map(|i| format!("x{i} = a + 1"))
        .collect::<Vec<_>>()
        .join(", ");
    let calls = format!(
        "x = {}1{}",
        "if_not_exists(x, ".repeat(301),
        ")".repeat(301)
    );
    for (sets, condition, expected) in [
        (flat.clone(), "pk = pk", refusal("=", "[pk]")),
        (flat.clone(), "a = a AND pk = 'q'", refusal("=", "[a]")),
        (
            format!("{flat}, y = 1e200"),
            "pk = pk",
            refusal("=", "[pk]"),
        ),
        (calls, "pk = pk", refusal("=", "[pk]")),
    ] {
        assert_eq!(
            request_err(&format!("UPDATE \"tbl\" SET {sets} WHERE {condition}")),
            expected,
            "{condition}"
        );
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

#[test]
fn the_first_repeat_in_the_statement_is_named() {
    for (condition, name) in [
        ("a = a AND b = b", "[a]"),
        ("b = b AND a = a", "[b]"),
        ("a = a OR b IN (b, 1)", "[a]"),
        ("contains(a, a) AND b = b", "[a]"),
        ("b = b AND contains(a, a)", "[b]"),
    ] {
        let message = request_err(&format!(
            "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {condition}"
        ));
        assert!(
            message.ends_with(&format!("first operand: {name}")),
            "{condition}: {message}"
        );
    }
}

#[test]
fn a_repeat_is_found_at_any_member_of_an_in_list() {
    for (condition, name) in [
        ("a IN [2, a]", "[a]"),
        ("a IN (b, a)", "[a]"),
        ("a IN (1, 2, 3, a)", "[a]"),
        ("a.b IN (1, a.b)", "[a, b]"),
        ("a NOT IN (b, a)", "[a]"),
    ] {
        assert_eq!(
            request_err(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {condition}"
            )),
            refusal("IN", name),
            "{condition}"
        );
    }
}

#[test]
fn a_repeat_in_a_condition_function_is_refused_with_the_function_named() {
    for (condition, function, name) in [
        ("contains(a, a)", "contains", "[a]"),
        ("begins_with(a, a)", "begins_with", "[a]"),
        ("attribute_type(a, a)", "attribute_type", "[a]"),
        ("contains(pk, pk)", "contains", "[pk]"),
        ("begins_with(sk, sk)", "begins_with", "[sk]"),
        ("contains(a.b, a.b)", "contains", "[a, b]"),
    ] {
        assert_eq!(
            request_err(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {condition}"
            )),
            refusal(function, name),
            "{condition}"
        );
    }
    for condition in [
        "contains(a, b)",
        "begins_with(a, 'a')",
        "attribute_type(a, 'S')",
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
fn a_repeat_in_a_call_taken_as_an_operand_is_refused_first() {
    // Measured 2026-12-13: the call comes ahead of the predicate that takes
    // it, and ahead of what is written after it.
    for (condition, function, name) in [
        ("b = contains(a, a)", "contains", "[a]"),
        ("b = begins_with(a, a)", "begins_with", "[a]"),
        ("b IN [contains(a, a)]", "contains", "[a]"),
        ("b <> attribute_type(zz, zz)", "attribute_type", "[zz]"),
        ("b = contains(m.k, m.k)", "contains", "[m, k]"),
        ("b = contains(a[0], a[0])", "contains", "[a, [0]]"),
        ("NOT (b = contains(a, a))", "contains", "[a]"),
        ("b IN [b, contains(a, a)]", "contains", "[a]"),
        ("b IN [contains(a, a), b]", "contains", "[a]"),
        ("c < contains(a, a)", "contains", "[a]"),
        ("n BETWEEN contains(a, a) AND 10", "contains", "[a]"),
        (
            "b = contains(a, a) AND c < attribute_exists(x)",
            "contains",
            "[a]",
        ),
        ("b = contains(a, a) AND c < true", "contains", "[a]"),
        (
            "b = begins_with(zz, zz) AND c = begins_with(yy, 1)",
            "begins_with",
            "[zz]",
        ),
        ("d = d AND b = contains(a, a)", "=", "[d]"),
    ] {
        assert_eq!(
            request_err(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'w' AND {condition}"
            )),
            refusal(function, name),
            "{condition}"
        );
    }
    // An ordering operand or a refused `begins_with` prefix written first, a
    // call that is not compared and operands that differ: the parse passes.
    for condition in [
        "c < attribute_exists(x) AND b = contains(a, a)",
        "c < true AND b = contains(a, a)",
        "begins_with(c, 1) AND b = contains(a, a)",
        "c = begins_with(yy, 1) AND b = begins_with(zz, zz)",
        "begins_with(c, 1) AND contains(a, a)",
        "begins_with(c, 1) AND d = d",
        "b = begins_with(c, 1) AND d = d",
        "b = contains(a, size(a))",
        "b = contains(a, b)",
    ] {
        assert!(
            request(&format!(
                "SELECT pk FROM \"tbl\" WHERE pk = 'w' AND {condition}"
            ))
            .is_ok(),
            "{condition}"
        );
    }
}

#[test]
fn a_call_with_a_fault_of_its_own_written_first_keeps_no_repeat() {
    // Measured 2026-12-14: the service names the fault of the call, which
    // the condition's checks report, so the parse keeps no repeat after it.
    // A call with no fault of its own keeps the repeat after it.
    let n = [AttributeValue::N("1".to_owned())];
    let boolean = [AttributeValue::Bool(true)];
    let string = [AttributeValue::S("x".to_owned())];
    let binary = [AttributeValue::B(b"x".to_vec())];
    let none: &[AttributeValue] = &[];
    for (condition, parameters, repeat) in [
        ("begins_with(c, ?) AND b = contains(a, a)", &n[..], None),
        (
            "begins_with(c, ?) AND b = contains(a, a)",
            &boolean[..],
            None,
        ),
        (
            "c = begins_with(yy, ?) AND b = begins_with(zz, zz)",
            &n[..],
            None,
        ),
        (
            "b = attribute_exists(a, b) AND b = contains(a, a)",
            none,
            None,
        ),
        ("b = attribute_exists(1) AND b = contains(a, a)", none, None),
        ("b = begins_with(a) AND b = contains(a, a)", none, None),
        (
            "b = attribute_type(a, 1) AND b = contains(a, a)",
            none,
            None,
        ),
        (
            "b = attribute_type(a, ?) AND b = contains(a, a)",
            &n[..],
            None,
        ),
        (
            "b = attribute_type(a, 'X') AND b = contains(a, a)",
            none,
            None,
        ),
        ("b = size(a, b) AND b = contains(a, a)", none, None),
        ("attribute_type(a, 1) AND b = contains(a, a)", none, None),
        ("attribute_type(a, ?) AND b = contains(a, a)", &n[..], None),
        ("attribute_type(a, 'X') AND b = contains(a, a)", none, None),
        ("attribute_type(a, 1) AND d = d", none, None),
        ("b IN [attribute_exists(1), contains(a, a)]", none, None),
        ("n BETWEEN begins_with(a) AND contains(a, a)", none, None),
        // Measured 2026-12-19: so is a call that the statement checks refuse
        // for an operand type, ahead of a repeat in the same predicate.
        ("c IN [begins_with(1, c), contains(a, a)]", none, None),
        ("c IN [begins_with(?, c), contains(a, a)]", &n[..], None),
        ("c IN [begins_with(size(b), c), contains(a, a)]", none, None),
        (
            "c IN [attribute_type(a, size(b)), contains(a, a)]",
            none,
            None,
        ),
        ("x BETWEEN begins_with(1, c) AND contains(a, a)", none, None),
        // Measured 2026-12-18 (#1209): an N or BOOL operand of `size` is the
        // fault of the call. A `size` call of a path or a string is not.
        ("size(1) = 1 AND d = d", none, None),
        ("size(?) = 1 AND d = d", &boolean[..], None),
        ("size(size(s)) = 1 AND d = d", none, None),
        ("size(s) = 1 AND d = d", none, Some(("=", "[d]"))),
        ("size('ab') = 1 AND d = d", none, Some(("=", "[d]"))),
        ("size(?) = 1 AND d = d", &string[..], Some(("=", "[d]"))),
        (
            "c = begins_with(yy, ?) AND b = begins_with(zz, zz)",
            &string[..],
            Some(("begins_with", "[zz]")),
        ),
        (
            "begins_with(c, ?) AND b = contains(a, a)",
            &binary[..],
            Some(("contains", "[a]")),
        ),
        (
            "b = attribute_exists(a) AND b = contains(a, a)",
            none,
            Some(("contains", "[a]")),
        ),
        (
            "b = attribute_type(a, 'S') AND b = contains(a, a)",
            none,
            Some(("contains", "[a]")),
        ),
    ] {
        let sql = format!("SELECT pk FROM \"tbl\" WHERE pk = 'w' AND {condition}");
        assert_eq!(
            request_with(&sql, parameters).err().map(|e| e.message),
            repeat.map(|(function, name)| refusal(function, name)),
            "{condition}"
        );
    }
}

#[test]
fn a_transaction_member_is_refused_for_a_call_with_a_fault_of_its_own() {
    // Measured 2026-12-14: ExecuteTransaction refuses the member for the
    // call. ExecuteStatement and BatchExecuteStatement leave the call to the
    // checks of the condition, so their parse passes.
    for (condition, fault) in [
        (
            "b = attribute_exists(1) AND b = contains(a, a)",
            "Operator or function requires a document path; operator or function: \
             attribute_exists",
        ),
        (
            "begins_with(c, 1) AND b = contains(a, a)",
            "Incorrect operand type for operator or function; operator or function: \
             begins_with, operand type: N",
        ),
        // Measured 2026-12-18 (#1209). A `size` call operand of `size` is
        // checked first, as the checks of the condition check it.
        (
            "size(1) = 1 AND begins_with(c, 1)",
            "Incorrect operand type for operator or function; operator or function: \
             size, operand type: N",
        ),
        (
            "size(1) = 1 AND b = contains(a, a)",
            "Incorrect operand type for operator or function; operator or function: \
             size, operand type: N",
        ),
        (
            "size(size(true)) = 1 AND d = d",
            "Incorrect operand type for operator or function; operator or function: \
             size, operand type: BOOL",
        ),
        (
            "size(size(a, b)) = 1 AND d = d",
            "Incorrect number of operands for operator or function; operator or function: \
             size, number of operands: 2",
        ),
    ] {
        let sql = format!("UPDATE \"tbl\" SET c = 1 WHERE pk = 'w' AND {condition}");
        assert_eq!(
            parse_for_request(&sql, &[]).unwrap_err().message,
            fault,
            "{condition}"
        );
        assert!(request(&sql).is_ok(), "{condition}");
    }
    // Measured 2026-12-18 (#1209): a `begins_with` first operand of the
    // wrong type written before a refused `size` call names `begins_with`.
    // The parse leaves both calls to the checks of the condition.
    let n = [AttributeValue::N("1".to_owned())];
    for (condition, parameters) in [
        ("begins_with(1, c) AND size(1) = 1", &[][..]),
        ("begins_with(true, c) AND size(1) = 1", &[][..]),
        ("begins_with(?, c) AND size(1) = 1", &n[..]),
        ("begins_with(1, 'a') AND size(size(s)) = 1", &[][..]),
        ("c = begins_with(1, c) AND size(size(true)) = 1", &[][..]),
        ("(begins_with(1, c) OR size(1) = 1)", &[][..]),
        // In one predicate too (measured 2026-12-18).
        ("c IN [begins_with(1, c), size(1)]", &[][..]),
        // And after a call that the statement checks leave to the checks
        // after the table lookup (measured 2026-12-18, #2517).
        (
            "begins_with(1, attribute_exists(c)) AND size(1) = 1",
            &[][..],
        ),
    ] {
        let sql = format!("UPDATE \"tbl\" SET c = 1 WHERE pk = 'w' AND {condition}");
        assert!(parse_for_request(&sql, parameters).is_ok(), "{condition}");
    }
}

#[test]
fn an_operand_an_ordering_operator_refuses_is_reported_when_it_comes_first() {
    let bool_parameter = [AttributeValue::Bool(true)];
    // The refused operand is written at or before the repeat: it is the
    // statement's first fault, so the parse passes it on to the operand type
    // check.
    for (sql, parameters) in [
        ("x > true AND a = a", &[][..]),
        ("x > ? AND a = a", &bool_parameter[..]),
        ("x BETWEEN true AND 2 AND a = a", &[][..]),
        ("a BETWEEN a AND true", &[][..]),
        ("a BETWEEN true AND a", &[][..]),
        ("x > true AND a = a AND b = b", &[][..]),
        ("size(x) > true AND a = a", &[][..]),
        ("size(x) > ? AND a = a", &bool_parameter[..]),
        ("size(x) >= true AND a = a", &[][..]),
        ("size(x) > null AND a = a", &[][..]),
        ("size(x) > true AND contains(a, a)", &[][..]),
    ] {
        let sql = format!("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {sql}");
        assert!(request_with(&sql, parameters).is_ok(), "{sql}");
        let Ok(statement) = request_with(&sql, parameters) else {
            unreachable!()
        };
        let message =
            crate::partiql::operand_types::check_ordering_operands(&statement, parameters)
                .unwrap_err();
        assert!(
            message == BOOL_GREATER
                || message == BOOL_BETWEEN
                || message == BOOL_GREATER_EQUAL
                || message == NULL_GREATER,
            "{sql}: {message}"
        );
    }
    // A repeat written first keeps the repeat.
    for (sql, parameters) in [
        ("a = a AND x > true", &[][..]),
        ("a = a AND x > ?", &bool_parameter[..]),
        ("a = a AND x BETWEEN true AND 2", &[][..]),
        ("a < a AND x > true", &[][..]),
        ("a = a AND size(x) > true", &[][..]),
    ] {
        let sql = format!("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {sql}");
        let message = request_with(&sql, parameters).unwrap_err().message;
        assert!(
            message.starts_with("The first operand must be distinct"),
            "{sql}: {message}"
        );
    }
}

#[test]
fn refused_between_bounds_written_before_the_repeat_are_reported() {
    // The parse passes the statement on to the operand type check, which
    // names the bounds.
    let reversed = [
        AttributeValue::N("9".to_owned()),
        AttributeValue::N("1".to_owned()),
    ];
    for (sql, parameters) in [
        ("score BETWEEN 9 AND 1 AND a = a", &[][..]),
        ("y BETWEEN 1 AND 'b' AND a = a", &[][..]),
        ("y NOT BETWEEN 9 AND 1 AND a = a", &[][..]),
        ("y BETWEEN ? AND ? AND a = a", &reversed[..]),
        (
            "begins_with(z, 'z') AND score BETWEEN 9 AND 1 AND a = a",
            &[][..],
        ),
        ("size(z) = 2 AND score BETWEEN 9 AND 1 AND a = a", &[][..]),
        (
            "attribute_exists(z) AND score BETWEEN 9 AND 1 AND a = a",
            &[][..],
        ),
    ] {
        let sql = format!("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {sql}");
        let statement = request_with(&sql, parameters).unwrap();
        let message =
            crate::partiql::operand_types::check_ordering_operands(&statement, parameters)
                .unwrap_err();
        assert!(
            message.starts_with("The BETWEEN operator requires"),
            "{sql}: {message}"
        );
    }
    // A repeat written first keeps the repeat.
    for sql in [
        "a = a AND score BETWEEN 9 AND 1",
        "a = a AND y BETWEEN 1 AND 'b'",
    ] {
        let sql = format!("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND {sql}");
        assert_eq!(request_err(&sql), refusal("=", "[a]"), "{sql}");
    }
}

#[test]
fn an_equality_with_a_bool_parameter_is_not_refused_for_its_type() {
    // `x = ?` accepts every type, so the repeat is the first fault.
    let sql = "SELECT pk FROM \"tbl\" WHERE pk = 'a' AND x = ? AND a = a";
    let message = request_with(sql, &[AttributeValue::Bool(true)])
        .unwrap_err()
        .message;
    assert_eq!(message, refusal("=", "[a]"));
}

#[test]
fn a_refusal_that_is_not_a_syntax_error_replaces_the_repeat() {
    // The repeat is reported only for a statement that parses: here the
    // function call is refused first. The service gives the repeat for this
    // statement (measured 2026-12-08); that is not changed here.
    let message =
        request_err("SELECT pk FROM \"tbl\" WHERE pk = 'a' AND a = @a AND attribute_exists(1)");
    assert!(
        !message.starts_with("The first operand must be distinct"),
        "{message}"
    );
}
