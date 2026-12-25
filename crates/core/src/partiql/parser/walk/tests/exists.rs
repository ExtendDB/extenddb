// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for an `EXISTS(SELECT ...)` in any position of a statement of
//! ExecuteStatement and BatchExecuteStatement, and for the answers that stay
//! the same in ExecuteTransaction.
//!
//! The service's answers are the ones measured on 2026-11-30, 2026-12-15 and
//! 2026-12-24 (each statement twice, ExecuteStatement and
//! BatchExecuteStatement alike). An answer given as `main` is the one the
//! parser gave before the reading of an EXISTS in any position, which is
//! kept where the service's answer is not known.

use super::*;
use crate::partiql::parser::{EXISTS_OUTSIDE_TRANSACTION, parse_for_execute_statement};

const TBL: &str = "\"tttttttttttt\"";

/// The EXISTS of the measurements.
fn e() -> String {
    format!("EXISTS(SELECT * FROM {TBL} WHERE pk = 'a')")
}

/// An EXISTS over `TBL` with the WHERE condition `condition`.
fn w(condition: &str) -> String {
    format!("EXISTS(SELECT * FROM {TBL} WHERE {condition})")
}

/// The answer of ExecuteStatement.
fn statement(sql: &str) -> String {
    parse_for_execute_statement(sql, &[])
        .map(drop)
        .map_or_else(|e| e.message, |()| "parsed".to_owned())
}

/// The answer of ExecuteTransaction.
fn transaction(sql: &str) -> String {
    parse_for_request(sql, &[])
        .map(drop)
        .map_or_else(|e| e.message, |()| "parsed".to_owned())
}

fn assert_all(rows: &[(String, String)], answer: fn(&str) -> String) {
    for (sql, expected) in rows {
        assert_eq!(&answer(sql), expected, "{sql}");
    }
}

fn refused(rows: impl IntoIterator<Item = String>) -> Vec<(String, String)> {
    rows.into_iter()
        .map(|sql| (sql, EXISTS_OUTSIDE_TRANSACTION.to_owned()))
        .collect()
}

fn well_formed(rows: impl IntoIterator<Item = (String, &'static str)>) -> Vec<(String, String)> {
    rows.into_iter()
        .map(|(sql, message)| (sql, format!("{WF}{message}")))
        .collect()
}

#[test]
fn an_exists_in_any_position_is_refused_outside_a_transaction() {
    let e = e();
    let limit = w("pk = 'a' LIMIT 1");
    assert_all(
        &refused([
            // The four forms of the title, measured 2026-11-30.
            format!("({e})"),
            format!("NOT {e}"),
            format!("{e} AND 1 = 1"),
            format!("{e} OR 1 = 1"),
            format!("EXISTS(SELECT * FROM {TBL} WHERE pk = 'a' AND {e})"),
            // Groups, and what follows an EXISTS (measured 2026-12-15).
            format!("(({e}))"),
            format!("(((({e}))))"),
            format!("NOT (({e}))"),
            format!("(NOT {e})"),
            format!("({e} AND 1 = 1)"),
            format!("({e} = true)"),
            format!("({e} OR a = 1)"),
            format!("{e} AND (1 = 1)"),
            format!("{e} OR (pk = 'a')"),
            format!("{e} AND NOT (1 = 1)"),
            format!("{e} AND (({e}))"),
            format!("NOT {e} = true"),
            format!("NOT {e} IN [1]"),
            format!("NOT {e} BETWEEN 1 AND 2"),
            format!("({e}) = true"),
            format!("({e}) IN [true]"),
            // An EXISTS as an operand, a step or an operand of an operator
            // (measured 2026-12-24).
            format!("{e} AND 1 = {e}"),
            format!("NOT {e} + 1"),
            format!("NOT {e}.a"),
            format!("NOT {e}[a]"),
            // A nested EXISTS with steps and tests (measured 2026-12-15 and
            // 2026-12-24).
            w(&format!("{e}[a] = 1")),
            w(&format!("{e}.a[0] = 1")),
            w(&format!("{e}['a'] = 1")),
            w(&format!("({e})[0] = 1")),
            w(&format!("{e}[0] = 1")),
            w(&format!("{e}.a = 1")),
            w(&format!("{e} IS MISSING")),
            w(&format!("{e} IS NOT MISSING")),
            w(&format!("(({e}.a)) IS MISSING")),
            // A LIMIT in the EXISTS, the statement's own or nested.
            limit.clone(),
            format!("NOT {limit}"),
            format!("({limit})"),
            w(&format!("pk = 'a' AND {limit}")),
            // A refusal inside waits for a syntax error that follows.
            w("attribute_exists(1)"),
            format!("({})", w("attribute_exists(1)")),
            format!("NOT {}", w("attribute_exists(1)")),
            format!("NOT {}", w(&format!("{e} AND attribute_exists(1)"))),
            format!("NOT {}", w("sk IN 1")),
            format!("NOT {}", w("1 IS MISSING")),
            w(&format!("pk = 'a' AND {e} AND sk IN 1")),
            w(&format!("1 IN [{e}]")),
            format!("EXISTS(SELECT * FROM {e} WHERE pk = 'a')"),
            // The operators inside do not count for the statement.
            format!("NOT {}", w(&format!("a = 1{}", " OR a = 1".repeat(150)))),
            // The leading form, with a refusal inside that waits behind the
            // EXISTS (measured 2026-11-18, #1111, and 2026-12-15).
            w("sk IN 1"),
            w("1 IS MISSING"),
        ]),
        statement,
    );
}

#[test]
fn a_table_name_outside_the_rule_in_an_exists_gets_the_exists_text() {
    // A 2-character name gets the EXISTS text in the four forms and nested
    // (measured on the service in the review of #1539): the name rule of the
    // EXISTS's FROM is not checked for a statement refused by its form.
    let short = "EXISTS(SELECT * FROM \"ab\" WHERE pk = 'a')";
    assert_all(
        &refused([
            format!("({short})"),
            format!("(({short}))"),
            format!("NOT {short}"),
            format!("{short} AND 1 = 1"),
            format!("{short} OR 1 = 1"),
            w(&format!("pk = 'a' AND {short}")),
            format!("NOT {}", w(&format!("pk = 'a' AND {short}"))),
        ]),
        statement,
    );
}

#[test]
fn a_chain_of_nested_exists_at_the_length_limit_parses_on_a_small_stack() {
    use crate::partiql::parser::limits::MAX_STATEMENT_LENGTH;
    // In the select list and as the FROM source, each level is read, and
    // counts against the depth budget, so the parse moves to a thread of its
    // own past the inline budget.
    let fill = |open: &str, inner: &str, close: &str| {
        let times = (MAX_STATEMENT_LENGTH - inner.len()) / (open.len() + close.len());
        format!("{}{inner}{}", open.repeat(times), close.repeat(times))
    };
    for sql in [
        fill("EXISTS(SELECT ", "*", " FROM \"TestTable\")"),
        fill("EXISTS(SELECT*FROM ", "\"TestTable\"", ")"),
    ] {
        assert!(sql.len() > MAX_STATEMENT_LENGTH - 40);
        let got = std::thread::Builder::new()
            .stack_size(1 << 20)
            .spawn(move || statement(&sql))
            .unwrap()
            .join()
            .unwrap();
        assert_eq!(got, EXISTS_OUTSIDE_TRANSACTION);
    }
}

#[test]
fn a_group_round_an_exists_is_refused_down_to_the_nesting_limit() {
    use crate::partiql::parser::limits::{MAX_GROUP_DEPTH, TOO_DEEP};
    let e = e();
    let deep = |levels: usize| format!("{}{e}{}", "(".repeat(levels), ")".repeat(levels));
    assert_eq!(
        statement(&deep(MAX_GROUP_DEPTH)),
        EXISTS_OUTSIDE_TRANSACTION
    );
    // Past the limit the statement keeps its answer, a refusal of its depth.
    assert_eq!(
        statement(&deep(MAX_GROUP_DEPTH + 1)),
        format!("{WF}{TOO_DEEP}")
    );
}

#[test]
fn a_syntax_error_in_an_exists_comes_before_its_refusal() {
    let e = e();
    assert_all(
        &well_formed([
            (w("pk = "), "Unexpected term"),
            (format!("NOT {}", w("pk = ")), "Unexpected term"),
            (
                format!("({})", w("attribute_exists(1) AND pk = ")),
                "Unexpected term",
            ),
            (
                w(&format!("pk = 'a' AND {}", w("pk = "))),
                "Unexpected term",
            ),
            (
                w(&format!("pk = 'a' AND {} AND pk = ", w("a < b < c"))),
                "Unexpected term",
            ),
            (format!("NOT {}", w("sk IN 1 AND pk = ")), "Unexpected term"),
            (
                format!("NOT {}", w("'x' IS NOT MISSING AND pk = ")),
                "Unexpected term",
            ),
            (
                w(&format!("pk = 'a' AND {}", w("pk = 'a' LIMIT )"))),
                "Unexpected term",
            ),
            (
                format!(
                    "NOT {}",
                    w(&format!("{e} AND attribute_exists(1) AND pk = "))
                ),
                "Unexpected term",
            ),
            // After a nested EXISTS (measured 2026-12-24).
            (w(&format!("{e} IS MISSING AND")), "Unexpected term"),
            (w(&format!("(({e}.a)) IS MISSING AND")), "Unexpected term"),
            // An EXISTS or a group left unclosed at the end of the statement
            // answers the parenthesis (measured 2026-12-15).
            (format!("({e}"), "Expected RIGHT_PAREN"),
            (
                format!("NOT EXISTS(SELECT * FROM {TBL} WHERE pk = 'a'"),
                "Expected RIGHT_PAREN",
            ),
            (
                format!("EXISTS(SELECT * FROM {TBL} WHERE pk = 'a' AND {e}"),
                "Expected RIGHT_PAREN",
            ),
            (
                format!("EXISTS(SELECT * FROM {TBL} WHERE pk = 'a'"),
                "Expected RIGHT_PAREN",
            ),
            // A nested EXISTS in a select list is read too.
            (
                format!("NOT EXISTS(SELECT EXISTS(SELECT FROM {TBL}) FROM {TBL})"),
                "Expected identifier or an expression but found unexpected keyword 'from' in a select list.",
            ),
        ]),
        statement,
    );
}

#[test]
fn a_construct_the_reading_does_not_cover_keeps_the_answer_of_main() {
    let e = e();
    let unread = |c: &str| {
        [
            (
                format!("NOT EXISTS(SELECT * FROM \"T\" WHERE {c} AND pk = )"),
                "Unexpected term",
            ),
            (
                format!("(EXISTS(SELECT * FROM \"T\" WHERE {c} AND pk = ))"),
                "Unexpected term",
            ),
            (
                format!(
                    "EXISTS(SELECT * FROM \"T\" WHERE pk = 'a' AND EXISTS(SELECT * FROM \"T\" WHERE {c}) AND pk = )"
                ),
                "Unexpected term",
            ),
        ]
    };
    // A construct inside the EXISTS that is not read stops the reading, and
    // the statement is answered as `main` answered it (measured 2026-12-24 for
    // `main`: the service answers these `Unexpected term` as well).
    let mut rows = Vec::new();
    for c in [
        "a < b < c",
        "contains(a, 'x') IN [1]",
        "begins_with(a, 'x') = 1",
        "a IN [1] IN [1]",
        "a IN (SELECT a FROM \"T\")",
        "size(a) IN 1",
    ] {
        rows.extend(unread(c));
    }
    rows.extend([
        (
            format!("(EXISTS(SELECT (a > 1) FROM {TBL} WHERE pk = 'a') = 1 OR a"),
            "Expected RIGHT_PAREN",
        ),
        (
            format!("(EXISTS(SELECT {e} = true FROM {TBL} WHERE pk = 'a') AND ())"),
            "Unexpected term",
        ),
        // The service answers the EXISTS text for the next four, and `main`
        // gives its own text: the reading stops at what it does not cover.
        (
            format!("{e} AND a IN (SELECT a FROM {TBL}) = 1"),
            "Unexpected token after expression",
        ),
        (format!("(<<1>> OR [{e}])"), "Expected RIGHT_PAREN"),
        (format!("(a OR size({e}))"), "Expected RIGHT_PAREN"),
        (format!("({e}, 1)"), "Unexpected term"),
        (format!("{e} AND"), "Unexpected token after expression"),
        // Positions the change does not claim.
        (format!("{e} = true"), "Unexpected token after expression"),
        (format!("size({e})"), "Unexpected term"),
        (format!("1 = {e}"), "Unexpected term"),
        // The right side of IN after an EXISTS is not read as one (the
        // service's answer is not measured).
        (
            format!("{e} AND a IN {e}"),
            "Unexpected token after expression",
        ),
        // An EXISTS outside the WHERE of the EXISTS that holds it.
        (
            w(&format!("pk = 'a' LIMIT {e}")),
            "Expected ) to close function call",
        ),
        // A LIMIT that is not read to its end.
        (w("pk = 'a' LIMIT 1 2"), "Expected ) to close function call"),
        (w("pk = 'a' LIMIT )"), "Expected ) to close function call"),
    ]);
    assert_all(&well_formed(rows), statement);
}

#[test]
fn a_transaction_keeps_its_answer_for_an_exists() {
    let e = e();
    // Each answers as before the reading of an EXISTS in any position: the
    // refusal of a presence operand stops the parse at a comparison after the
    // call, a nested EXISTS is not read, and only an unclosed EXISTS answers
    // the parenthesis (measured 2026-12-24: the service answers the first
    // four with the `attribute_exists` text; the third and fourth answer the
    // texts below on main a0fa9fbad and 1aaeec1c5 too).
    let presence =
        "Operator or function requires a document path; operator or function: attribute_exists";
    let mut rows = vec![
        (w("attribute_exists(1) <> 1"), presence.to_owned()),
        (w("attribute_exists(1) IN [1]"), presence.to_owned()),
        (
            w("1 + 1 AND attribute_exists(1) <> 1"),
            "Unsupported operator in Condition Expression. Operator: +".to_owned(),
        ),
        (
            w("NOT '' OR attribute_exists(1) OR exists(select * from \"T\")"),
            "The argument to NOT must be a Type or Expression".to_owned(),
        ),
        (w("attribute_exists(1) AND pk = "), presence.to_owned()),
        (w("attribute_exists(1)"), presence.to_owned()),
        (w("sk IN 1"), IN_OPERANDS.to_owned()),
        (w("sk IN 1 AND pk = "), IN_OPERANDS.to_owned()),
        (
            w("1 IS MISSING AND pk = "),
            "Operator or function requires a document path; operator or function: attribute_not_exists".to_owned(),
        ),
        (w("pk = 'a' LIMIT 1"), format!("{WF}Expected ) to close function call")),
        (w("pk = 'a'"), "parsed".to_owned()),
    ];
    for sql in [
        format!("({e})"),
        format!("NOT {e}"),
        w(&format!("pk = 'a' AND {e}")),
        w(&format!("{e}[0] = 1")),
        w(&format!("1 IN [{e}]")),
        w(&format!("size({e}) = 1")),
        format!("EXISTS(SELECT * FROM {e} WHERE pk = 'a')"),
        format!("NOT {}", w("pk = 'a' LIMIT 1")),
    ] {
        rows.push((sql, format!("{WF}Unexpected term")));
    }
    rows.extend([
        (
            format!("{e} AND 1 = 1"),
            format!("{WF}Unexpected token after expression"),
        ),
        // Only an unclosed EXISTS changes: the service names the parenthesis.
        (
            format!("EXISTS(SELECT * FROM {TBL} WHERE pk = 'a'"),
            format!("{WF}Expected RIGHT_PAREN"),
        ),
        (
            format!("NOT EXISTS(SELECT * FROM {TBL} WHERE pk = 'a'"),
            format!("{WF}Unexpected term"),
        ),
    ]);
    assert_all(&rows, transaction);
}
