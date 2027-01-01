// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Each row was sent twice to the service in us-east-1 on 2026-12-31, on a
//! table that exists and on one that does not, with the same answer.

use super::repeated_first_operand;
use crate::partiql::ast::Statement;
use crate::partiql::parse;
use crate::types::AttributeValue;

const B: &str = "The first operand must be distinct from the remaining operands for this \
                 operator or function; operator: if_not_exists, first operand: [b]";
const MX: &str = "The first operand must be distinct from the remaining operands for this \
                  operator or function; operator: if_not_exists, first operand: [m, x]";
const L0: &str = "The first operand must be distinct from the remaining operands for this \
                  operator or function; operator: if_not_exists, first operand: [l, [0]]";

fn repeat(set: &str, params: &[AttributeValue]) -> Option<String> {
    let sql = format!("UPDATE \"t\" SET {set} WHERE pk = 'k1'");
    match parse(&sql).unwrap() {
        Statement::Update(update) => repeated_first_operand(&update, params),
        other => panic!("expected an update, got {other:?}"),
    }
}

/// Every row that differs, so a failure names all of them.
fn mismatches(rows: &[(&str, Option<&str>)], params: &[AttributeValue]) -> Vec<String> {
    rows.iter()
        .filter_map(|(set, want)| {
            let got = repeat(set, params);
            (got.as_deref() != *want).then(|| format!("{set}: got {got:?}, want {want:?}"))
        })
        .collect()
}

#[test]
fn a_repeated_path_at_any_depth_is_refused() {
    let rows = [
        ("c = if_not_exists(b, b)", Some(B)),
        ("c = IF_NOT_EXISTS(b, b)", Some(B)),
        ("c = if_not_exists(\"b\", b)", Some(B)),
        ("c = if_not_exists(m.x, m.x)", Some(MX)),
        ("c = if_not_exists(m['x'], m.x)", Some(MX)),
        ("c = if_not_exists(m.x, m['x'])", Some(MX)),
        ("c = if_not_exists(l[0], l[0])", Some(L0)),
        ("c = if_not_exists(x, if_not_exists(b, b))", Some(B)),
        ("c = if_not_exists(b, if_not_exists(b, b))", Some(B)),
        ("c = list_append(if_not_exists(b, b), [1])", Some(B)),
        ("c = if_not_exists(b, b) - 1", Some(B)),
        ("c = if_not_exists(b, b) + if_not_exists(m, m)", Some(B)),
        ("pk = 'z', c = if_not_exists(b, b)", Some(B)),
        (
            "ss = set_add(ss, <<'b'>>), c = if_not_exists(b, b)",
            Some(B),
        ),
        ("d = s + 1, c = if_not_exists(b, b)", Some(B)),
    ];
    assert_eq!(mismatches(&rows, &[]), Vec::<String>::new());
}

#[test]
fn distinct_operands_are_not_refused() {
    let rows = [
        ("c = if_not_exists(m, m.x)", None),
        ("c = if_not_exists(m.x, m.y)", None),
        ("c = if_not_exists(l[0], l[1])", None),
        ("c = if_not_exists(b, b + 1)", None),
        ("c = list_append(l, l)", None),
        ("c = b + b", None),
    ];
    assert_eq!(mismatches(&rows, &[]), Vec::<String>::new());
}

#[test]
fn an_operand_type_written_first_stops_the_walk() {
    let rows = [
        ("d = 'x' + 1, c = if_not_exists(b, b)", None),
        ("d = 'x' - 1, c = if_not_exists(b, b)", None),
        ("d = true + 1, c = if_not_exists(b, b)", None),
        ("d = list_append('x', [1]), c = if_not_exists(b, b)", None),
        ("c = if_not_exists(b, b), d = 'x' + 1", Some(B)),
        (
            "c = if_not_exists(b, b), d = list_append('x', [1])",
            Some(B),
        ),
        ("c = if_not_exists(b, b) + 'x'", Some(B)),
        ("c = 'x' + if_not_exists(b, b)", Some(B)),
    ];
    assert_eq!(mismatches(&rows, &[]), Vec::<String>::new());
}

#[test]
fn a_parameter_that_is_not_a_number_stops_the_walk() {
    let params = [AttributeValue::S("x".to_owned())];
    let rows = [
        ("d = ? + 1, c = if_not_exists(b, b)", None),
        ("c = if_not_exists(b, b), d = ? + 1", Some(B)),
    ];
    assert_eq!(mismatches(&rows, &params), Vec::<String>::new());
}

#[test]
fn values_past_the_operator_limit_are_not_read() {
    let many = (0..301)
        .map(|i| format!("x{i} = a + 1"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        repeat(&format!("c = if_not_exists(b, b), {many}"), &[]).as_deref(),
        Some(B)
    );
    assert_eq!(
        repeat(&format!("{many}, c = if_not_exists(b, b)"), &[]),
        None
    );
}
