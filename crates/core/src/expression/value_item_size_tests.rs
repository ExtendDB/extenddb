// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The item size refusal of one `ExpressionAttributeValues` value.

use std::collections::HashMap;

use super::check_expression_value_item_sizes;
use crate::limits::LimitsConfig;
use crate::types::AttributeValue;

fn s(n: usize) -> AttributeValue {
    AttributeValue::S("x".repeat(n))
}

fn check(values: &[(&str, AttributeValue)]) -> Result<(), String> {
    check_expression_value_item_sizes(
        values.iter().map(|(k, v)| (*k, v)),
        &LimitsConfig::default(),
    )
    .map_err(|e| e.to_string())
}

fn map(members: Vec<(&str, AttributeValue)>) -> AttributeValue {
    AttributeValue::M(
        members
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect(),
    )
}

type Shape = fn(usize) -> AttributeValue;

/// Largest string a shape holds, measured 2026-12-24 in us-east-1.
#[test]
fn the_limit_sits_at_the_measured_bytes() {
    let cases: [(&str, Shape, usize); 6] = [
        ("L[S]", |n| AttributeValue::L(vec![s(n)]), 409_600),
        ("M{x:S}", |n| map(vec![("x", s(n))]), 409_599),
        (
            "L[L[S]]",
            |n| AttributeValue::L(vec![AttributeValue::L(vec![s(n)])]),
            409_596,
        ),
        (
            "M{x:M{y:S}}",
            |n| map(vec![("x", map(vec![("y", s(n))]))]),
            409_594,
        ),
        (
            "L[S,N1]",
            |n| AttributeValue::L(vec![s(n), AttributeValue::N("1".into())]),
            409_598,
        ),
        (
            "M{x:L[S]}",
            |n| map(vec![("x", AttributeValue::L(vec![s(n)]))]),
            409_595,
        ),
    ];
    for (name, make, last_ok) in cases {
        assert!(
            check(&[(":a", make(last_ok))]).is_ok(),
            "{name} at {last_ok}"
        );
        let err = check(&[(":a", make(last_ok + 1))]).expect_err(name);
        assert_eq!(
            err,
            "ExpressionAttributeValues contains invalid value: Item size has exceeded the \
             maximum allowed size for key :a",
            "{name}"
        );
    }
}

#[test]
fn a_top_level_scalar_or_set_is_not_checked() {
    let big = [
        s(420_000),
        AttributeValue::B(vec![0; 420_000]),
        AttributeValue::SS(["x".repeat(420_000)].into()),
    ];
    for value in big {
        assert!(check(&[(":a", value)]).is_ok());
    }
}

#[test]
fn a_list_of_many_small_members_counts_one_byte_each() {
    let list = |n| AttributeValue::L(vec![AttributeValue::Null; n]);
    assert!(check(&[(":a", list(409_600))]).is_ok());
    assert!(check(&[(":a", list(409_601))]).is_err());
}

#[test]
fn of_two_refused_values_the_first_in_the_values_order_is_named() {
    let big = map(vec![("x", s(409_600))]);
    let values: HashMap<String, AttributeValue> = [":aa", ":b"]
        .iter()
        .map(|k| ((*k).to_owned(), big.clone()))
        .collect();
    let err = check_expression_value_item_sizes(&values, &LimitsConfig::default()).unwrap_err();
    assert!(err.to_string().ends_with("key :b"));
}

#[test]
fn a_statement_parameter_is_not_checked() {
    let limits = LimitsConfig {
        max_expression_values_bytes: usize::MAX,
        ..LimitsConfig::default()
    };
    let big = map(vec![("x", s(409_600))]);
    assert!(check_expression_value_item_sizes([(":v0", &big)], &limits).is_ok());
}
