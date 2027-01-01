// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Legacy `NOT_CONTAINS` in `ScanFilter`, `QueryFilter` and `Expected`
//! against the expression `NOT contains(path, :v)`. Every expected answer was
//! measured against Amazon DynamoDB in us-east-1 on 2026-12-11.

use std::collections::{BTreeMap, HashMap};

use extenddb_core::expression::{ExpressionMaps, evaluate_condition, parse_condition, tokenize};
use extenddb_core::types::{
    AttributeValue, Condition, ConditionalOperator, ExpectedAttributeValue,
};

use crate::expected::desugar_expected;
use crate::legacy_filter::desugar_filter;

type Item = BTreeMap<String, AttributeValue>;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_owned())
}

/// The items of the measured table, by sort key: attribute `a` of each type.
fn typed_items() -> Vec<(&'static str, Item)> {
    let with = |v: Option<AttributeValue>| -> Item {
        v.into_iter().map(|v| ("a".to_owned(), v)).collect()
    };
    vec![
        ("ty-missing", with(None)),
        ("ty-s-abc", with(Some(s("abc")))),
        ("ty-s-xyz", with(Some(s("xyz")))),
        ("ty-n-5", with(Some(n("5")))),
        ("ty-n-15", with(Some(n("15")))),
        ("ty-b", with(Some(AttributeValue::B(b"ab".to_vec())))),
        (
            "ty-ss-ab",
            with(Some(AttributeValue::SS(
                ["a".to_owned(), "b".to_owned()].into(),
            ))),
        ),
        (
            "ty-ss-xy",
            with(Some(AttributeValue::SS(
                ["x".to_owned(), "y".to_owned()].into(),
            ))),
        ),
        (
            "ty-ns-15",
            with(Some(AttributeValue::NS(
                ["1".to_owned(), "5".to_owned()].into(),
            ))),
        ),
        ("ty-bool", with(Some(AttributeValue::Bool(true)))),
        ("ty-null", with(Some(AttributeValue::Null))),
        (
            "ty-l-a",
            with(Some(AttributeValue::L(vec![s("a"), n("5")]))),
        ),
        ("ty-l-x", with(Some(AttributeValue::L(vec![s("x")])))),
        (
            "ty-m",
            with(Some(AttributeValue::M([("a".to_owned(), s("a"))].into()))),
        ),
    ]
}

/// The sort keys a `ScanFilter` of `a NOT_CONTAINS value` selected, by value.
/// The expression `NOT contains(a, :v)` selected the same keys plus
/// `ty-missing` for every value.
fn measured_not_contains() -> Vec<(AttributeValue, Vec<&'static str>)> {
    let all_but = |out: &[&str]| -> Vec<&'static str> {
        typed_items()
            .into_iter()
            .map(|(k, _)| k)
            .filter(|k| *k != "ty-missing" && !out.contains(k))
            .collect()
    };
    vec![
        (s("a"), all_but(&["ty-s-abc", "ty-ss-ab", "ty-l-a"])),
        (s("x"), all_but(&["ty-s-xyz", "ty-ss-xy", "ty-l-x"])),
        (n("5"), all_but(&["ty-ns-15", "ty-l-a"])),
        (AttributeValue::B(b"a".to_vec()), all_but(&["ty-b"])),
        (AttributeValue::Bool(true), all_but(&[])),
        (AttributeValue::Null, all_but(&[])),
    ]
}

fn not_contains(value: AttributeValue) -> Condition {
    Condition {
        comparison_operator: "NOT_CONTAINS".to_owned(),
        attribute_value_list: vec![value],
    }
}

fn filter_selects(filter: &HashMap<String, Condition>, item: &Item) -> bool {
    let (expr, maps) =
        desugar_filter(filter, ConditionalOperator::And, "scanFilter").expect("desugar");
    evaluate_condition(&expr, item, &maps).expect("evaluate")
}

#[test]
fn filter_not_contains_matches_the_measured_grid() {
    for (value, selected) in measured_not_contains() {
        let filter = HashMap::from([("a".to_owned(), not_contains(value.clone()))]);
        let got: Vec<&str> = typed_items()
            .into_iter()
            .filter(|(_, item)| filter_selects(&filter, item))
            .map(|(k, _)| k)
            .collect();
        assert_eq!(got, selected, "NOT_CONTAINS {value:?}");
    }
}

#[test]
fn filter_expression_not_contains_holds_of_a_missing_attribute() {
    let tokens = tokenize("NOT contains(a, :v)").expect("tokenize");
    let expr = parse_condition(&tokens).expect("parse");
    for (value, mut selected) in measured_not_contains() {
        let maps = ExpressionMaps::new(
            HashMap::new(),
            HashMap::from([("v".to_owned(), value.clone())]),
        );
        let got: Vec<&str> = typed_items()
            .into_iter()
            .filter(|(_, item)| evaluate_condition(&expr, item, &maps).expect("evaluate"))
            .map(|(k, _)| k)
            .collect();
        selected.insert(0, "ty-missing");
        assert_eq!(got, selected, "NOT contains(a, {value:?})");
    }
}

fn entry(op: &str, values: Vec<AttributeValue>) -> ExpectedAttributeValue {
    ExpectedAttributeValue {
        value: None,
        exists: None,
        comparison_operator: Some(op.to_owned()),
        attribute_value_list: if values.is_empty() {
            None
        } else {
            Some(values)
        },
    }
}

fn expected_holds(
    expected: &[(&str, ExpectedAttributeValue)],
    op: ConditionalOperator,
    item: &Item,
) -> bool {
    let map: HashMap<String, ExpectedAttributeValue> = expected
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    let (expr, maps) = desugar_expected(&map, op).expect("desugar");
    evaluate_condition(&expr, item, &maps).expect("evaluate")
}

fn item(attrs: &[(&str, AttributeValue)]) -> Item {
    attrs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}

#[test]
fn expected_not_contains_on_each_measured_item() {
    let nc = || ("a", entry("NOT_CONTAINS", vec![s("x")]));
    let other = s("o");
    let and = ConditionalOperator::And;
    // (item, whether the write applied)
    let rows = [
        (item(&[("other", other.clone())]), false),
        (item(&[]), false),
        (item(&[("a", s("y")), ("other", other.clone())]), true),
        (item(&[("a", s("xx")), ("other", other.clone())]), false),
        (item(&[("a", n("5")), ("other", other.clone())]), true),
        (
            item(&[(
                "a",
                AttributeValue::SS(["x".to_owned(), "y".to_owned()].into()),
            )]),
            false,
        ),
        (
            item(&[(
                "a",
                AttributeValue::SS(["p".to_owned(), "q".to_owned()].into()),
            )]),
            true,
        ),
    ];
    for (it, applied) in rows {
        assert_eq!(expected_holds(&[nc()], and, &it), applied, "{it:?}");
    }
}

#[test]
fn expected_not_contains_joined_with_another_condition() {
    let nc = || ("a", entry("NOT_CONTAINS", vec![s("x")]));
    let other_is = |v: &str| ("other", entry("EQ", vec![s(v)]));
    let stored = item(&[("other", s("o"))]);
    let or = ConditionalOperator::Or;
    assert!(expected_holds(&[nc(), other_is("o")], or, &stored));
    assert!(!expected_holds(&[nc(), other_is("zzz")], or, &stored));
    assert!(!expected_holds(
        &[nc(), other_is("o")],
        ConditionalOperator::And,
        &stored
    ));
    // No item on the key: OR with `other NULL` applied.
    assert!(expected_holds(
        &[nc(), ("other", entry("NULL", vec![]))],
        or,
        &item(&[])
    ));
}
