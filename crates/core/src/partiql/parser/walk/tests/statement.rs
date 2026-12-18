// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the order of the refusals of a statement around the walk of its condition.

use super::*;

#[test]
fn a_set_clause_comes_after_the_operator_count() {
    let many = many();
    for value in [
        "1e126",
        "[1, 1e126]",
        "{'k': 1e126}",
        "?",
        "+b",
        "b IS NULL",
        "[?]",
    ] {
        let sql = format!("UPDATE \"tbl\" SET q = {value} WHERE pk = 'a' AND {many}");
        assert_eq!(refusal(&sql, 0), too_many_operators(), "{value}");
    }
    // Also when the clause is written after the condition.
    let sql = format!("FROM \"tbl\" WHERE pk = 'a' AND {many} SET q = +b");
    assert_eq!(refusal(&sql, 0), too_many_operators());
    // And after the walk within the operator limit.
    assert_eq!(
        refusal("UPDATE \"tbl\" SET q = +b WHERE pk = 'a' AND c = 1 + 1", 0),
        PLUS
    );
    // The SET value is still checked when the condition is within it.
    assert_eq!(
        refusal("UPDATE \"tbl\" SET q = +b WHERE pk = 'a'", 0),
        "Incorrect number of operands for operator or function; operator or function: +, \
         number of operands: 1"
    );
    assert!(parse("UPDATE \"tbl\" SET q = 1e126 WHERE pk = 'a'").is_ok());
}

#[test]
fn the_table_name_rule_comes_first_for_a_request() {
    let many = many();
    let members: Vec<String> = (0..101).map(|i| i.to_string()).collect();
    for condition in [
        "b = 1 + 1".to_owned(),
        many.clone(),
        format!("c = 1e126 AND {many}"),
        format!("a IN [{}]", members.join(", ")),
        "c = ?".to_owned(),
        "a IN 1".to_owned(),
    ] {
        let sql = format!("SELECT * FROM \"tt\" WHERE {condition}");
        assert_eq!(refusal(&sql, 0), NAME_RULE, "{condition}");
    }
    // An empty FROM path component and a syntax error come before it.
    assert_eq!(
        refusal("SELECT * FROM \"\" WHERE b = 1 + 1", 0),
        "Path component cannot be an empty string"
    );
    assert_eq!(
        refusal("SELECT * FROM \"tt\" WHERE b = 1 +", 0),
        format!("{WF}Missing right-hand side expression of infix operator")
    );
    // Without a request the rule is left to the checks made once the
    // statement parses.
    assert!(parse("SELECT * FROM \"tt\" WHERE pk = 'a'").is_ok());
    assert_eq!(err("SELECT * FROM \"tt\" WHERE b = 1 + 1"), PLUS);
}

#[test]
fn an_alias_comes_before_the_walk() {
    let sql = format!("SELECT * FROM \"tbl\" AS x WHERE c = 1e126 AND {}", many());
    assert_eq!(err(&sql), "Aliasing is not supported");
}

#[test]
fn the_refusals_found_while_reading_still_come_before_the_operator_count() {
    let many = "NOT ".repeat(300) + "a = 1";
    for (tail, expected) in [
        (
            "a = 1 AND b = 1 + 1 AND c = 1e126".to_owned(),
            PLUS.to_owned(),
        ),
        (
            "a = 1 AND foo(b) AND c = 1e126".to_owned(),
            format!(
                "Unrecognized function: foo at 1:{}:3",
                SELECT.len() + many.len() + " AND a = 1 AND ".len() + 1
            ),
        ),
        ("a = 1 AND b = MISSING".to_owned(), MISSING_VALUE.to_owned()),
        (format!("a = 1 AND b = {}", deep()), nesting()),
        (
            "a = 1 AND".to_owned(),
            format!("{WF}Missing right-hand side expression of infix operator"),
        ),
        // The argument count of a call is checked after the operator count.
        ("a = 1 AND size(b, c) = 1".to_owned(), too_many_operators()),
    ] {
        let sql = format!("{SELECT}{many} AND {tail}");
        assert_eq!(err(&sql), expected, "{tail}");
    }
}

#[test]
fn a_select_with_a_call_in_its_select_list_leaves_its_condition_to_the_engine() {
    for condition in ["pk = 1e126".to_owned(), "b = 1 + 1".to_owned(), many()] {
        let sql = format!("SELECT COUNT(*) FROM \"tbl\" WHERE {condition}");
        let Ok(Statement::Select(select)) = parse_for_request(&sql, &[]) else {
            panic!("{sql}");
        };
        assert_eq!(
            select.projection_error.as_deref(),
            Some("Unexpected path component at 1:8:5"),
            "{condition}"
        );
    }
    // What comes before the condition still comes first.
    assert_eq!(
        refusal("SELECT COUNT(*) FROM \"tbl\" AS x WHERE b = 1 + 1", 0),
        "Aliasing is not supported"
    );
    assert_eq!(
        refusal("SELECT COUNT(*) FROM \"tt\" WHERE b = 1 + 1", 0),
        NAME_RULE
    );
}

#[test]
fn the_table_name_rule_comes_before_a_select_list_alias_and_an_update_of_an_index() {
    for sql in [
        "SELECT a AS b FROM \"tt\" WHERE pk = 'a'",
        "UPDATE \"tt\".\"idx\" SET q = 1 WHERE pk = 'a'",
        "FROM \"tt\".\"idx\" WHERE pk = 'a' SET q = 1",
    ] {
        assert_eq!(refusal(sql, 0), NAME_RULE, "{sql}");
    }
    // Both still come before the walk, and an alias on the table before
    // the rule.
    assert_eq!(
        refusal("SELECT a AS b FROM \"tbl\" WHERE b = 1 + 1", 0),
        "Aliasing is not supported"
    );
    assert_eq!(
        refusal("UPDATE \"tbl\".\"idx\" SET q = 1 WHERE b = 1 + 1", 0),
        "This operation is not supported on an index"
    );
    assert_eq!(
        refusal("UPDATE \"tt\" AS x SET q = 1 WHERE pk = 'a'", 0),
        "Aliasing is not supported"
    );
    // A DELETE of an index is not measured against the rule.
    assert_eq!(
        refusal("DELETE FROM \"tt\".\"idx\" WHERE pk = 'a'", 0),
        "This operation is not supported on an index"
    );
}

#[test]
fn a_request_outside_a_transaction_refuses_exists_ahead_of_its_other_refusals() {
    use crate::partiql::parser::{EXISTS_OUTSIDE_TRANSACTION, parse_for_execute_statement};
    // ExecuteStatement and BatchExecuteStatement answer the EXISTS refusal
    // for each statement with the parameters given (measured on a table
    // name of 40 characters: 2026-11-02 for the first, 2026-11-13 and
    // 2026-11-14 from the alias to `l[99999999999]`, 2026-11-18 for the
    // last).
    let t = format!("\"{}\"", "t".repeat(40));
    for (statement, given) in [
        (
            "EXISTS(SELECT * FROM \"tt\" WHERE pk = 'a' AND b = 1 + 1)",
            0,
        ),
        (
            "EXISTS(SELECT * FROM \"tbl\" WHERE pk = 'a' AND b = 1e126)",
            0,
        ),
        ("EXISTS(SELECT * FROM <t> AS x WHERE pk = 1)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE attribute_exists(1))", 0),
        ("EXISTS(SELECT * FROM <t>.\"\" WHERE pk = 1)", 0),
        ("EXISTS(SELECT * FROM <t>.\"i\".\"x\" WHERE pk = 1)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE pk = ?)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE pk = ? AND foo(1))", 0),
        ("EXISTS(SELECT * FROM <t> WHERE foo(1) AND pk = ?)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE pk = 1 AND s < true)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE pk = 1 AND x = 99e999)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE pk = <<>>)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE x = [?])", 0),
        ("EXISTS(SELECT * FROM <t> WHERE l[99999999999] = 1)", 0),
        ("EXISTS(SELECT * FROM <t> WHERE pk = 1)", 1),
    ] {
        let sql = statement.replace("<t>", &t);
        assert_eq!(
            parse_for_execute_statement(&sql, &bound(given))
                .unwrap_err()
                .message,
            EXISTS_OUTSIDE_TRANSACTION,
            "{sql}"
        );
        // ExecuteTransaction keeps the order of the statement's checks.
        assert_ne!(
            parse_for_request(&sql, &bound(given))
                .map(drop)
                .map_err(|e| e.message),
            Err(EXISTS_OUTSIDE_TRANSACTION.to_owned()),
            "{sql}"
        );
    }
    assert_eq!(
        refusal(
            "EXISTS(SELECT * FROM \"tt\" WHERE pk = 'a' AND b = 1 + 1)",
            0
        ),
        NAME_RULE
    );
    // A syntax error anywhere in the statement comes first, also after a
    // refusal the parse otherwise stops at (measured 2026-11-13 and
    // 2026-11-14 for the first, 2026-11-18 for the others).
    for statement in [
        "EXISTS(SELECT * FROM <t> WHERE pk = )",
        "EXISTS(SELECT * FROM <t> AS x WHERE pk = )",
        "EXISTS(SELECT * FROM <t> WHERE attribute_exists(1) AND pk = )",
    ] {
        let sql = statement.replace("<t>", &t);
        assert_eq!(
            parse_for_execute_statement(&sql, &[]).unwrap_err().message,
            format!("{WF}Unexpected term"),
            "{sql}"
        );
    }
}

#[test]
fn an_exists_in_any_position_is_refused_outside_a_transaction() {
    use crate::partiql::parser::{EXISTS_OUTSIDE_TRANSACTION, parse_for_execute_statement};
    // Measured 2026-11-30 on ExecuteStatement and BatchExecuteStatement.
    let e = "EXISTS(SELECT * FROM \"t\" WHERE pk = 'a')";
    let nested =
        "EXISTS(SELECT * FROM \"t\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"t\" WHERE pk = 'a'))";
    // ExecuteTransaction keeps its merge-base answer for each form.
    let wf = |m: &str| Err(format!("{WF}{m}"));
    for (sql, transaction) in [
        (format!("({e})"), wf("Unexpected term")),
        (format!("NOT {e}"), wf("Unexpected term")),
        (
            format!("{e} AND 1 = 1"),
            wf("Unexpected token after expression"),
        ),
        (
            format!("{e} OR 1 = 1"),
            wf("Unexpected token after expression"),
        ),
        (nested.to_owned(), wf("Unexpected term")),
        (format!("(({e}))"), wf("Unexpected term")),
        (format!("NOT (({e}))"), wf("Unexpected term")),
        (format!("(NOT {e})"), wf("Unexpected term")),
        (format!("({e} = true)"), wf("Unexpected term")),
        (
            format!("{e} AND (1 = 1)"),
            wf("Unexpected token after expression"),
        ),
        (format!("NOT {e} = true"), wf("Unexpected term")),
        (format!("({e}) IN [true]"), wf("Unexpected term")),
    ] {
        assert_eq!(
            parse_for_execute_statement(&sql, &[]).unwrap_err().message,
            EXISTS_OUTSIDE_TRANSACTION,
            "{sql}"
        );
        assert_eq!(
            parse_for_request(&sql, &[])
                .map(drop)
                .map_err(|e| e.message),
            transaction,
            "{sql}"
        );
    }
    // ExecuteTransaction answers an unclosed EXISTS with the parenthesis and
    // defers the refusal of a presence operand behind a syntax error
    // (measured 2026-12-15).
    for (sql, message) in [
        (
            "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a'",
            "Expected RIGHT_PAREN",
        ),
        (
            "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE attribute_exists(1) AND pk = )",
            "Unexpected term",
        ),
    ] {
        assert_eq!(
            parse_for_request(sql, &[]).map(drop).map_err(|e| e.message),
            wf(message),
            "{sql}"
        );
    }
    assert_eq!(
        parse_for_request("EXISTS(SELECT * FROM \"tttttttttttt\" WHERE sk IN 1)", &[])
            .map(drop)
            .map_err(|e| e.message),
        Err(crate::partiql::parser::IN_OPERANDS.to_owned())
    );
    // The nested EXISTS, and the refusals of an IN and an IS MISSING that
    // wait behind it, are for ExecuteStatement alone.
    for sql in [
        "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE attribute_exists(1))",
        "EXISTS(SELECT * FROM \"t\" WHERE 1 IN [EXISTS(SELECT * FROM \"t\" WHERE pk = 'a')])",
        "EXISTS(SELECT * FROM \"t\" WHERE size(EXISTS(SELECT * FROM \"t\" WHERE pk = 'a')) = 1)",
    ] {
        assert_ne!(
            parse_for_request(sql, &[]).map(drop).map_err(|e| e.message),
            Err(EXISTS_OUTSIDE_TRANSACTION.to_owned()),
            "{sql}"
        );
    }
    assert_eq!(
        parse_for_request(
            "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE attribute_exists(1))",
            &[]
        )
        .map(drop)
        .map_err(|e| e.message),
        Err(
            "Operator or function requires a document path; operator or function: attribute_exists"
                .to_owned()
        )
    );
    // A refusal inside the EXISTS is deferred behind the EXISTS text.
    let inner = "EXISTS(SELECT * FROM \"t\" WHERE attribute_exists(1))";
    for sql in [
        format!("({inner})"),
        format!("NOT {inner}"),
        format!("{inner} AND 1 = 1"),
        format!("(({e}))"),
        format!("NOT (({e}))"),
        format!("(NOT {e})"),
        format!("({e} AND 1 = 1)"),
        format!("({e} = true)"),
        format!("{e} AND (1 = 1)"),
        format!("{e} OR (pk = 'a')"),
        format!("NOT {e} = true"),
        format!("NOT {e} IN [1]"),
        format!("NOT {e} BETWEEN 1 AND 2"),
        format!("({e}) = true"),
        format!("({e}) IN [true]"),
        format!("{e} AND a = 1"),
        // The refusals the parse stops at elsewhere wait in an EXISTS
        // (measured 2026-12-15; `1 IS MISSING` is `attribute_not_exists`).
        "NOT EXISTS(SELECT * FROM \"tttttttttttt\" WHERE sk IN 1)".to_owned(),
        "NOT EXISTS(SELECT * FROM \"tttttttttttt\" WHERE 1 IS MISSING)".to_owned(),
        "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE sk IN 1)".to_owned(),
        format!("EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a' AND {e} AND sk IN 1)"),
        // A nested EXISTS with a path step, a bracket, a LIMIT or as the source.
        format!("EXISTS(SELECT * FROM \"tttttttttttt\" WHERE {e}[0] = 1)"),
        "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a' LIMIT 1))"
            .to_owned(),
        format!("EXISTS(SELECT * FROM {e} WHERE pk = 'a')"),
        // The flag of the outer EXISTS is back once the nested one is read.
        format!("NOT EXISTS(SELECT * FROM \"tttttttttttt\" WHERE {e} AND attribute_exists(1))"),
        // A nested EXISTS read by a path step, after a nested FROM.
        "EXISTS(SELECT * FROM \"t\" WHERE EXISTS(SELECT * FROM \"t\" WHERE pk = 'a').a = 1)"
            .to_owned(),
        // The operators of the EXISTS do not count for the statement.
        format!(
            "NOT EXISTS(SELECT * FROM \"t\" WHERE a = 1{})",
            " OR a = 1".repeat(150)
        ),
    ] {
        assert_eq!(
            parse_for_execute_statement(&sql, &[]).unwrap_err().message,
            EXISTS_OUTSIDE_TRANSACTION,
            "{sql}"
        );
    }
    // A syntax error in the EXISTS, nested or not, still comes first.
    for (sql, message) in [
        (
            "NOT EXISTS(SELECT * FROM \"t\" WHERE pk = )",
            "Unexpected term",
        ),
        (
            "(EXISTS(SELECT * FROM \"t\" WHERE attribute_exists(1) AND pk = ))",
            "Unexpected term",
        ),
        (
            "EXISTS(SELECT * FROM \"t\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"t\" WHERE pk = ))",
            "Unexpected term",
        ),
        (
            "(EXISTS(SELECT * FROM \"t\" WHERE pk = 'a')",
            "Expected RIGHT_PAREN",
        ),
        (
            "NOT EXISTS(SELECT * FROM \"t\" WHERE pk = 'a'",
            "Expected RIGHT_PAREN",
        ),
        (
            "EXISTS(SELECT * FROM \"t\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"t\" WHERE pk = 'a')",
            "Expected RIGHT_PAREN",
        ),
        (
            "NOT EXISTS(SELECT * FROM \"tttttttttttt\" WHERE sk IN 1 AND pk = )",
            "Unexpected term",
        ),
        (
            "NOT EXISTS(SELECT * FROM \"tttttttttttt\" WHERE 'x' IS NOT MISSING AND pk = )",
            "Unexpected term",
        ),
        (
            "EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a' LIMIT ))",
            "Unexpected term",
        ),
        (
            "NOT EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"tttttttttttt\" WHERE pk = 'a') AND attribute_exists(1) AND pk = )",
            "Unexpected term",
        ),
        // A nested EXISTS in a select list is read too.
        (
            "NOT EXISTS(SELECT EXISTS(SELECT FROM \"T\") FROM \"T\")",
            "Expected identifier or an expression but found unexpected keyword 'from' in a select list.",
        ),
    ] {
        assert_eq!(
            parse_for_execute_statement(sql, &[]).unwrap_err().message,
            format!("{WF}{message}"),
            "{sql}"
        );
    }
}

#[test]
fn a_limit_clause_comes_after_the_table_name_rule_and_before_the_walk() {
    let members: Vec<String> = (0..101).map(|i| i.to_string()).collect();
    for condition in [
        "c = 1e126".to_owned(),
        "c = ?".to_owned(),
        "b = 1 + 1".to_owned(),
        many(),
        format!("a IN [{}]", members.join(", ")),
    ] {
        let sql = format!("{SELECT}{condition} LIMIT 2");
        // The token after LIMIT is named.
        let column = sql.find("LIMIT 2").unwrap() + "LIMIT ".len() + 1;
        assert_eq!(
            refusal(&sql, 0),
            format!("Unsupported clause: LIMIT at 1:{column}:1"),
            "{condition}"
        );
    }
    assert_eq!(
        refusal("SELECT * FROM \"tt\" WHERE pk = 'a' LIMIT 2", 0),
        NAME_RULE
    );
}

#[test]
fn a_select_list_call_comes_before_an_in_with_no_list() {
    let call = "Unexpected path component at 1:8:5";
    for sql in [
        "SELECT COUNT(*) FROM \"tbl\" WHERE a IN 1",
        "SELECT COUNT(*) FROM \"tbl\" WHERE c = 1e126 AND a IN 1",
    ] {
        assert_eq!(refusal(sql, 0), call, "{sql}");
    }
    // Without a call, and in an EXISTS, the IN keeps its refusal.
    assert_eq!(refusal(&format!("{SELECT}a IN 1"), 0), IN_OPERANDS);
    assert_eq!(
        refusal("EXISTS(SELECT COUNT(*) FROM \"tbl\" WHERE a IN 1)", 0),
        IN_OPERANDS
    );
    // What comes before the condition still comes first.
    assert_eq!(
        refusal("SELECT COUNT(*) FROM \"tt\" WHERE a IN 1", 0),
        NAME_RULE
    );
}

#[test]
fn a_sign_in_a_set_clause_comes_after_its_numbers() {
    const SIGN: &str = "Incorrect number of operands for operator or function; operator or \
                        function: +, number of operands: 1";
    for sets in [
        "q = 1e126, r = +b",
        "r = +b, q = 1e126",
        "r = +b, q = [1e126]",
    ] {
        let sql = format!("UPDATE \"tbl\" SET {sets} WHERE pk = 'a'");
        let expected = if sets.contains('[') {
            format!("{OVERFLOW_MESSAGE} under root[0]")
        } else {
            overflow()
        };
        assert_eq!(refusal(&sql, 0), expected, "{sets}");
    }
    assert_eq!(
        refusal("UPDATE \"tbl\" SET r = +b, q = 1 WHERE pk = 'a'", 0),
        SIGN
    );
    // The other refusals of the clause keep their order.
    assert_eq!(
        refusal("UPDATE \"tbl\" SET r = +b, s = b IS NULL WHERE pk = 'a'", 0),
        SIGN
    );
    assert_eq!(
        refusal(
            "UPDATE \"tbl\" SET s = b IS NULL, q = 1e126, r = +b WHERE pk = 'a'",
            0
        ),
        "IS operator is not supported in update expressions"
    );
    // A number alone is left to the checks made once the statement
    // parses.
    assert!(parse("UPDATE \"tbl\" SET q = 1e126 WHERE pk = 'a'").is_ok());
}

#[test]
fn a_negative_zero_decimal_keeps_its_place_among_the_refusals_of_a_value() {
    let zero = |sql: &str, path: &str| {
        let column = sql.find("-0.0").unwrap() + 2;
        format!("Negative zero decimal is not supported under key {path} at 1:{column}:3")
    };
    // With a parameter inside a literal, the one written first.
    let sql = "INSERT INTO \"tbl\" VALUE {'pk':'a','x':[-0.0, ?]}";
    assert_eq!(refusal(sql, 1), zero(sql, "root[0]"));
    let sql = "INSERT INTO \"tbl\" VALUE {'pk':'a','x':[?, -0.0]}";
    assert_eq!(refusal(sql, 1), parameter_in_a_list(sql));
    // Ahead of a sign before a SET value that is not a number.
    let sql = "UPDATE \"tbl\" SET x = +b, y = -0.0 WHERE pk = 'a'";
    assert_eq!(refusal(sql, 0), zero(sql, "root"));
    // After what the walk of the condition meets.
    assert_eq!(
        refusal(
            "UPDATE \"tbl\" SET x = -0.0 WHERE pk = 'a' AND a = 1 + 1",
            0
        ),
        PLUS
    );
}
