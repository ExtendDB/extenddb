// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests for the legacy condition validator; every expected message was
//! measured against Amazon DynamoDB on 2026-10-23, 2026-10-24, 2026-11-12,
//! 2026-11-24 and 2026-11-25.

use std::collections::BTreeMap;

use super::*;

fn msg(op: &str, values: &[AttributeValue]) -> Option<String> {
    match validate_legacy_condition(op, values, "scanFilter.x") {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

fn refusal(text: &str) -> Option<String> {
    Some(format!("{INVALID_PARAMS}{text}"))
}

fn type_refusal(op: &str, ty: &str) -> Option<String> {
    refusal(&format!(
        "ComparisonOperator {op} is not valid for {ty} AttributeValue type"
    ))
}

fn one_of_each() -> Vec<(&'static str, AttributeValue)> {
    vec![
        ("S", AttributeValue::S("a".to_owned())),
        ("N", AttributeValue::N("1".to_owned())),
        ("B", AttributeValue::B(vec![1])),
        ("SS", AttributeValue::SS(["a".to_owned()].into())),
        ("NS", AttributeValue::NS(["1".to_owned()].into())),
        ("BS", AttributeValue::BS([vec![1]].into())),
        ("BOOL", AttributeValue::Bool(true)),
        ("NULL", AttributeValue::Null),
        ("L", AttributeValue::L(Vec::new())),
        ("M", AttributeValue::M(BTreeMap::new())),
    ]
}

/// The operator by type grid measured on 2026-10-23 (ScanFilter,
/// QueryFilter and KeyConditions gave the same rows).
#[test]
fn operator_by_type_grid() {
    let accepted = |op: &str, ty: &str| match op {
        "EQ" | "NE" => true,
        "BEGINS_WITH" => matches!(ty, "S" | "B"),
        "CONTAINS" | "NOT_CONTAINS" => matches!(ty, "S" | "N" | "B" | "BOOL" | "NULL"),
        _ => matches!(ty, "S" | "N" | "B"),
    };
    for op in [
        "EQ",
        "NE",
        "LE",
        "LT",
        "GE",
        "GT",
        "CONTAINS",
        "NOT_CONTAINS",
        "BEGINS_WITH",
        "IN",
        "BETWEEN",
    ] {
        for (ty, value) in one_of_each() {
            let values = if op == "BETWEEN" {
                vec![value.clone(), value]
            } else {
                vec![value]
            };
            let expected = if accepted(op, ty) {
                None
            } else {
                type_refusal(op, ty)
            };
            assert_eq!(msg(op, &values), expected, "{op} with {ty}");
        }
    }
    for op in ["NULL", "NOT_NULL"] {
        assert_eq!(msg(op, &[]), None);
    }
}

#[test]
fn value_counts() {
    let s = AttributeValue::S("a".to_owned());
    let count = |op: &str| {
        refusal(&format!(
            "Invalid number of argument(s) for the {op} ComparisonOperator"
        ))
    };
    for op in [
        "EQ",
        "NE",
        "LE",
        "LT",
        "GE",
        "GT",
        "CONTAINS",
        "NOT_CONTAINS",
        "BEGINS_WITH",
    ] {
        assert_eq!(msg(op, &[]), count(op), "{op} with 0");
        assert_eq!(msg(op, &[s.clone(), s.clone()]), count(op), "{op} with 2");
    }
    for op in ["NULL", "NOT_NULL"] {
        assert_eq!(msg(op, std::slice::from_ref(&s)), count(op), "{op} with 1");
    }
    assert_eq!(msg("IN", &[]), count("IN"));
    assert_eq!(msg("IN", &[s.clone(), s.clone(), s.clone()]), None);
    assert_eq!(msg("BETWEEN", std::slice::from_ref(&s)), count("BETWEEN"));
    assert_eq!(
        msg("BETWEEN", &[s.clone(), s.clone(), s.clone()]),
        count("BETWEEN")
    );
    for op in ["FOO", "eq", " EQ", ""] {
        assert_eq!(
            msg(op, std::slice::from_ref(&s)),
            Some(format!(
                "Value '{op}' at 'scanFilter.x.member.comparisonOperator' failed to satisfy \
                 constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, \
                 NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]"
            ))
        );
    }
}

#[test]
fn mixed_types_and_ranges() {
    let s = AttributeValue::S("a".to_owned());
    let n = AttributeValue::N("1".to_owned());
    let l = AttributeValue::L(Vec::new());
    let b = AttributeValue::Bool(true);
    let same = refusal("AttributeValues inside AttributeValueList must be of same type");
    // The first value's type is checked; the rest are held to it.
    assert_eq!(msg("BETWEEN", &[s.clone(), n.clone()]), same);
    assert_eq!(msg("BETWEEN", &[n.clone(), l.clone()]), same);
    assert_eq!(
        msg("BETWEEN", &[l.clone(), n.clone()]),
        type_refusal("BETWEEN", "L")
    );
    assert_eq!(
        msg("BETWEEN", &[b, l.clone()]),
        type_refusal("BETWEEN", "BOOL")
    );
    assert_eq!(msg("IN", &[s.clone(), n.clone()]), same);
    assert_eq!(msg("IN", &[l, s.clone()]), type_refusal("IN", "L"));
    assert_eq!(msg("IN", &[s.clone(), AttributeValue::L(Vec::new())]), same);
    let range = refusal(
        "The BETWEEN condition was provided a range where the lower bound is greater than the upper bound",
    );
    assert_eq!(
        msg("BETWEEN", &[AttributeValue::N("2".to_owned()), n.clone()]),
        range
    );
    assert_eq!(
        msg(
            "BETWEEN",
            &[
                AttributeValue::N("10".to_owned()),
                AttributeValue::N("9".to_owned())
            ]
        ),
        range
    );
    assert_eq!(
        msg("BETWEEN", &[AttributeValue::S("b".to_owned()), s.clone()]),
        range
    );
    assert_eq!(
        msg("BETWEEN", &[n.clone(), AttributeValue::N("10".to_owned())]),
        None
    );
    assert_eq!(msg("BETWEEN", &[n.clone(), n]), None);
}

#[test]
fn desugar_filter_refuses_before_desugaring() {
    let mut filter = HashMap::new();
    filter.insert(
        "f".to_owned(),
        Condition {
            comparison_operator: "BEGINS_WITH".to_owned(),
            attribute_value_list: vec![AttributeValue::N("1".to_owned())],
        },
    );
    let err = desugar_filter(&filter, ConditionalOperator::And, "scanFilter").unwrap_err();
    assert!(
        matches!(&err, DynamoDbError::ValidationException(m) if Some(m.clone()) == type_refusal("BEGINS_WITH", "N")),
        "{err:?}"
    );
}

fn cond(op: &str, values: Vec<AttributeValue>) -> Condition {
    Condition {
        comparison_operator: op.to_owned(),
        attribute_value_list: values,
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_owned())
}

/// A number that does not parse is reported before the operator name, the
/// count, the operator type, the same-type check and the range, inside sets,
/// lists and maps too (measured 2026-10-24).
#[test]
fn numbers_are_checked_before_the_operator_checks() {
    let bad = |raw: &str| {
        Some(format!(
            "The parameter cannot be converted to a numeric value: {raw}"
        ))
    };
    assert_eq!(msg("EQ", &[n("abc")]), bad("abc"));
    assert_eq!(msg("EQ", &[n("")]), bad(""));
    // An empty number keeps the separator inside a set, a list and a map too
    // (measured 2026-11-12).
    for nested in [
        AttributeValue::NS([String::new()].into()),
        AttributeValue::NS(["1".to_owned(), String::new()].into()),
        AttributeValue::L(vec![n("")]),
        AttributeValue::M([("k".to_owned(), n(""))].into()),
        AttributeValue::L(vec![AttributeValue::M([("k".to_owned(), n(""))].into())]),
    ] {
        assert_eq!(msg("EQ", &[nested]), bad(""));
    }
    assert_eq!(msg("EQ", &[n("12e")]), bad("12e"));
    assert_eq!(msg("BEGINS_WITH", &[n("abc")]), bad("abc"));
    assert_eq!(msg("FOO", &[n("abc")]), bad("abc"));
    assert_eq!(msg("EQ", &[n("abc"), s("x")]), bad("abc"));
    assert_eq!(msg("EQ", &[s("x"), n("abc")]), bad("abc"));
    assert_eq!(msg("IN", &[s("x"), n("abc")]), bad("abc"));
    assert_eq!(msg("NULL", &[n("abc")]), bad("abc"));
    assert_eq!(msg("BETWEEN", &[n("2"), n("abc")]), bad("abc"));
    assert_eq!(msg("BETWEEN", &[n("abc"), n("2")]), bad("abc"));
    assert_eq!(
        msg(
            "EQ",
            &[AttributeValue::NS(
                ["1".to_owned(), "abc".to_owned()].into()
            )]
        ),
        bad("abc")
    );
    assert_eq!(msg("EQ", &[AttributeValue::L(vec![n("abc")])]), bad("abc"));
    assert_eq!(
        msg(
            "EQ",
            &[AttributeValue::M([("k".to_owned(), n("abc"))].into())]
        ),
        bad("abc")
    );
    assert_eq!(msg("LT", &[AttributeValue::L(vec![n("abc")])]), bad("abc"));
    assert_eq!(
        msg("EQ", &[n("1e400")]),
        Some(
            "Number overflow. Attempting to store a number with magnitude larger than supported range"
                .to_owned()
        )
    );
    assert_eq!(msg("EQ", &[n("1")]), None);
    assert_eq!(msg("EQ", &[n("-1.5e3")]), None);
    // The service reads a Unicode decimal digit of the Basic Multilingual
    // Plane as the digit it stands for, inside a set, a list and a map too,
    // and names a refused value with those digits read. It refuses the other
    // characters outside ASCII here (measured 2026-11-24 for a top-level
    // U+FF11 and 2026-11-25 for the rest).
    for digits in [
        n("\u{ff11}"),
        AttributeValue::NS(["\u{ff11}".to_owned()].into()),
        AttributeValue::L(vec![n("\u{ff11}")]),
        AttributeValue::M([("k".to_owned(), n("\u{ff11}"))].into()),
    ] {
        assert_eq!(msg("EQ", std::slice::from_ref(&digits)), None, "{digits:?}");
    }
    for (value, named) in [
        (n("a\u{ff11}"), "a1"),
        (n("\u{e9}"), "\u{e9}"),
        (n("1\u{e9}"), "1\u{e9}"),
        (n("\u{b2}"), "\u{b2}"),
        (n("\u{bd}"), "\u{bd}"),
        (n("\u{2160}"), "\u{2160}"),
        (n("\u{ff0d}1"), "\u{ff0d}1"),
        (n("1\u{ff0e}5"), "1\u{ff0e}5"),
        (n("\u{1d7cf}"), "\u{1d7cf}"),
        (AttributeValue::NS(["\u{e9}".to_owned()].into()), "\u{e9}"),
        (AttributeValue::L(vec![n("\u{e9}")]), "\u{e9}"),
        (
            AttributeValue::M([("k".to_owned(), n("\u{e9}"))].into()),
            "\u{e9}",
        ),
        (AttributeValue::L(vec![n("a\u{ff11}")]), "a1"),
    ] {
        assert_eq!(
            msg("EQ", std::slice::from_ref(&value)),
            bad(named),
            "{value:?}"
        );
    }
}

#[path = "legacy_filter_key_schema_tests.rs"]
mod key_schema;

const NESTING: &str = "Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit";

fn in_maps(levels: usize, leaf: AttributeValue) -> AttributeValue {
    (0..levels).fold(leaf, |v, _| {
        AttributeValue::M(BTreeMap::from([("n".to_owned(), v)]))
    })
}

fn in_lists(levels: usize, leaf: AttributeValue) -> AttributeValue {
    (0..levels).fold(leaf, |v, _| AttributeValue::L(vec![v]))
}

fn filter_answer(conditions: &[(&str, Condition)]) -> Option<String> {
    let filter = conditions
        .iter()
        .map(|(name, c)| ((*name).to_owned(), c.clone()))
        .collect();
    match desugar_filter(&filter, ConditionalOperator::And, "scanFilter") {
        Ok(_) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

/// A filter value nested 32 levels is served and 33 levels are refused, in
/// maps, lists and both, an empty map or list at the bottom counting as a
/// level (measured 2026-12-10).
#[test]
fn a_filter_value_nested_past_32_levels_is_refused() {
    let nesting = Some(NESTING.to_owned());
    let mixed = |levels: usize| {
        (0..levels).fold(s("leaf"), |v, i| {
            if i % 2 == 0 {
                AttributeValue::L(vec![v])
            } else {
                AttributeValue::M(BTreeMap::from([("n".to_owned(), v)]))
            }
        })
    };
    for (value, want) in [
        (in_maps(31, s("leaf")), None),
        (in_maps(32, s("leaf")), None),
        (in_lists(32, n("1")), None),
        (mixed(32), None),
        (in_maps(33, s("leaf")), nesting.clone()),
        (in_lists(33, n("1")), nesting.clone()),
        (mixed(33), nesting.clone()),
        (
            in_maps(32, AttributeValue::M(BTreeMap::new())),
            nesting.clone(),
        ),
        (in_lists(32, AttributeValue::L(Vec::new())), nesting.clone()),
        (in_maps(63, s("leaf")), nesting.clone()),
    ] {
        assert_eq!(
            filter_answer(&[("a", cond("EQ", vec![value.clone()]))]),
            want,
            "{value:?}"
        );
    }
}

/// Each value's depth is checked after its own numbers and ahead of the next
/// value, the operator, the value count and the value types, and in a
/// condition after one that passes (measured 2026-12-10).
#[test]
fn the_depth_comes_after_the_numbers_and_ahead_of_the_operator() {
    let nesting = Some(NESTING.to_owned());
    let deep = || in_maps(33, s("leaf"));
    for op in [
        "EQ",
        "NE",
        "IN",
        "CONTAINS",
        "NOT_CONTAINS",
        "BEGINS_WITH",
        "LT",
        "LE",
        "GT",
        "GE",
        "NULL",
        "NOT_NULL",
        "BADOP",
    ] {
        assert_eq!(
            filter_answer(&[("a", cond(op, vec![deep()]))]),
            nesting,
            "{op}"
        );
    }
    assert_eq!(
        filter_answer(&[("a", cond("BETWEEN", vec![deep(), deep()]))]),
        nesting
    );
    assert_eq!(
        filter_answer(&[("a", cond("EQ", vec![deep(), deep()]))]),
        nesting
    );
    assert_eq!(
        filter_answer(&[("a", cond("IN", vec![s("x"), deep()]))]),
        nesting
    );
    assert_eq!(
        filter_answer(&[
            ("a", cond("EQ", vec![s("x")])),
            ("z", cond("EQ", vec![deep()]))
        ]),
        nesting
    );
    let bob = Some("The parameter cannot be converted to a numeric value: bob".to_owned());
    assert_eq!(
        filter_answer(&[("a", cond("EQ", vec![in_maps(33, n("bob"))]))]),
        bob
    );
    assert_eq!(
        filter_answer(&[("a", cond("IN", vec![deep(), n("bob")]))]),
        nesting
    );
    assert_eq!(
        filter_answer(&[("a", cond("BETWEEN", vec![in_lists(33, n("1")), n("bob")]))]),
        nesting
    );
    assert_eq!(
        filter_answer(&[("a", cond("IN", vec![n("bob"), deep()]))]),
        bob
    );
}
