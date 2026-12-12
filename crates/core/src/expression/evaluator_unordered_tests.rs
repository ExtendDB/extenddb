// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Comparisons of two attributes whose type has no order.
//!
//! Live (us-east-1, 2026-12-11, each request twice): for two equal stored
//! values of type BOOL, NULL, L, M, SS, NS or BS, a FilterExpression,
//! ConditionExpression or PartiQL WHERE matches `a = b` and no other
//! comparison: `a <= b`, `a >= b` and `a BETWEEN b AND b` match no item, as
//! `a < b` and `a > b` do. Two different values of one of these types match
//! only `a <> b`. Two equal S, N or B values match `<=`, `>=` and `BETWEEN`.

use super::*;
use crate::expression::parser::parse_condition;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use std::collections::HashMap;

fn eval(expr_str: &str, item: &BTreeMap<String, AttributeValue>) -> bool {
    let tokens = tokenize(expr_str).unwrap();
    let expr = parse_condition(&tokens).unwrap();
    let maps = ExpressionMaps::new(HashMap::new(), HashMap::new());
    evaluate_condition(&expr, item, &maps).unwrap()
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.into())
}

/// One value of each type with no order.
fn unordered_values() -> Vec<(&'static str, AttributeValue)> {
    let mut map = BTreeMap::new();
    map.insert("a".to_owned(), s("1"));
    vec![
        ("BOOL", AttributeValue::Bool(true)),
        ("NULL", AttributeValue::Null),
        ("L", AttributeValue::L(vec![s("1")])),
        ("M", AttributeValue::M(map)),
        (
            "SS",
            AttributeValue::SS(["a".to_owned(), "b".to_owned()].into()),
        ),
        (
            "NS",
            AttributeValue::NS(["1".to_owned(), "2".to_owned()].into()),
        ),
        ("BS", AttributeValue::BS([vec![1], vec![2]].into())),
    ]
}

fn pair(a: AttributeValue, b: AttributeValue) -> BTreeMap<String, AttributeValue> {
    let mut item = BTreeMap::new();
    item.insert("a".to_owned(), a);
    item.insert("b".to_owned(), b);
    item
}

#[test]
fn equal_unordered_values_match_only_equality() {
    for (ty, v) in unordered_values() {
        let item = pair(v.clone(), v);
        for expr in [
            "a <= b",
            "a >= b",
            "a BETWEEN b AND b",
            "a < b",
            "a > b",
            "a <> b",
        ] {
            assert!(
                !eval(expr, &item),
                "{ty}: `{expr}` matched two equal values"
            );
        }
        assert!(eval("a = b", &item), "{ty}: `a = b` did not match");
    }
}

/// Two different values of each type with no order except NULL, which has
/// one value.
fn unequal_unordered_pairs() -> Vec<(&'static str, AttributeValue, AttributeValue)> {
    let map = |v: &str| AttributeValue::M([("a".to_owned(), s(v))].into());
    let strings = |a: &str, b: &str| -> std::collections::BTreeSet<String> {
        [a.to_owned(), b.to_owned()].into()
    };
    vec![
        (
            "BOOL",
            AttributeValue::Bool(true),
            AttributeValue::Bool(false),
        ),
        (
            "L",
            AttributeValue::L(vec![s("1")]),
            AttributeValue::L(vec![s("2")]),
        ),
        ("M", map("1"), map("2")),
        (
            "SS",
            AttributeValue::SS(strings("a", "b")),
            AttributeValue::SS(strings("a", "c")),
        ),
        (
            "NS",
            AttributeValue::NS(strings("1", "2")),
            AttributeValue::NS(strings("1", "3")),
        ),
        (
            "BS",
            AttributeValue::BS([vec![1], vec![2]].into()),
            AttributeValue::BS([vec![1], vec![3]].into()),
        ),
    ]
}

#[test]
fn unequal_unordered_values_match_only_inequality() {
    for (ty, a, b) in unequal_unordered_pairs() {
        let item = pair(a, b);
        for expr in [
            "a <= b",
            "a >= b",
            "a BETWEEN b AND b",
            "a < b",
            "a > b",
            "a = b",
        ] {
            assert!(
                !eval(expr, &item),
                "{ty}: `{expr}` matched two different values"
            );
        }
        assert!(
            eval("a <> b", &item),
            "{ty}: `a <> b` did not match two different values"
        );
    }
}

#[test]
fn equal_ordered_values_still_match_inclusive_operators() {
    for (ty, v) in [
        ("S", s("12")),
        ("N", AttributeValue::N("1".into())),
        ("B", AttributeValue::B(vec![1])),
    ] {
        let item = pair(v.clone(), v);
        for expr in ["a <= b", "a >= b", "a BETWEEN b AND b", "a = b"] {
            assert!(
                eval(expr, &item),
                "{ty}: `{expr}` did not match two equal values"
            );
        }
        for expr in ["a < b", "a > b", "a <> b"] {
            assert!(
                !eval(expr, &item),
                "{ty}: `{expr}` matched two equal values"
            );
        }
    }
}

#[test]
fn values_of_different_types_match_only_inequality() {
    let item = pair(s("12"), AttributeValue::N("1".into()));
    for expr in [
        "a <= b",
        "a >= b",
        "a BETWEEN b AND b",
        "a < b",
        "a > b",
        "a = b",
    ] {
        assert!(!eval(expr, &item), "`{expr}` matched S against N");
    }
    assert!(eval("a <> b", &item));
}
