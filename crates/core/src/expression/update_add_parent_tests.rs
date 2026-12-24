// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! ADD on a nested path needs every element above the leaf to exist with the
//! container type the next element needs (measured 2026-10-26).

use super::*;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::parse_update;
use std::collections::HashMap;

const INVALID: &str = "The document path provided in the update expression is invalid for update";

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_owned())
}

fn m(entries: &[(&str, AttributeValue)]) -> AttributeValue {
    AttributeValue::M(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

fn add(expr: &str, item: &mut BTreeMap<String, AttributeValue>) -> Result<(), DynamoDbError> {
    let actions = parse_update(&tokenize(expr)?)?;
    let maps = ExpressionMaps::new(HashMap::new(), HashMap::from([("one".to_owned(), n("1"))]));
    apply_update(&actions, item, &maps)
}

/// The callers discard the image on an error, so only the error is checked.
fn refused(expr: &str, mut item: BTreeMap<String, AttributeValue>) {
    match add(expr, &mut item) {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, INVALID, "{expr}"),
        other => panic!("{expr}: {other:?}"),
    }
}

#[test]
fn a_member_of_an_existing_map_is_added() {
    let mut item = BTreeMap::from([("m".to_owned(), m(&[]))]);
    add("ADD m.a :one", &mut item).unwrap();
    assert_eq!(item["m"], m(&[("a", n("1"))]));
}

#[test]
fn a_missing_parent_is_refused() {
    refused("ADD z.a :one", BTreeMap::new());
    refused("ADD m.a.b :one", BTreeMap::from([("m".to_owned(), m(&[]))]));
    refused(
        "ADD x :one, z.a :one",
        BTreeMap::from([("x".to_owned(), n("1"))]),
    );
}

#[test]
fn a_parent_that_is_not_a_map_is_refused() {
    let list = AttributeValue::L(vec![n("1")]);
    refused("ADD s.a :one", BTreeMap::from([("s".to_owned(), n("1"))]));
    refused(
        "ADD l.a :one",
        BTreeMap::from([("l".to_owned(), list.clone())]),
    );
    refused("ADD l[5].a :one", BTreeMap::from([("l".to_owned(), list)]));
    refused(
        "ADD m[0] :one",
        BTreeMap::from([("m".to_owned(), m(&[("a", n("1"))]))]),
    );
}

/// A list of maps, so an index clamped to the last element would be accepted.
#[test]
fn an_index_past_the_end_of_a_list_of_maps_is_refused() {
    let maps = AttributeValue::L(vec![m(&[])]);
    refused("ADD l[5].a :one", BTreeMap::from([("l".to_owned(), maps)]));
    refused(
        "ADD l[0].a :one",
        BTreeMap::from([("l".to_owned(), AttributeValue::L(Vec::new()))]),
    );
}

#[test]
fn a_map_inside_a_list_is_reached() {
    let mut item = BTreeMap::from([("l".to_owned(), AttributeValue::L(vec![m(&[])]))]);
    add("ADD l[0].a :one", &mut item).unwrap();
    assert_eq!(item["l"], AttributeValue::L(vec![m(&[("a", n("1"))])]));
    refused(
        "ADD l[0].a.b :one",
        BTreeMap::from([("l".to_owned(), AttributeValue::L(vec![m(&[])]))]),
    );
}

fn l(items: Vec<AttributeValue>) -> BTreeMap<String, AttributeValue> {
    BTreeMap::from([("a".to_owned(), AttributeValue::L(items))])
}

fn ns(v: &str) -> AttributeValue {
    AttributeValue::NS(std::collections::BTreeSet::from([v.to_owned()]))
}

/// Measured on live DynamoDB 2026-12-23: ADD at an index of a list adds to
/// the element, and an index at or past the end appends the value.
#[test]
fn a_list_element_is_added_to_or_appended() {
    let cases = [
        ("ADD a[0] :one", vec![], vec![n("1")]),
        ("ADD a[3] :one", vec![], vec![n("1")]),
        ("ADD a[0] :one", vec![n("5")], vec![n("6")]),
        ("ADD a[1] :one", vec![n("4"), n("5")], vec![n("4"), n("6")]),
        (
            "ADD a[2] :one",
            vec![n("4"), n("5")],
            vec![n("4"), n("5"), n("1")],
        ),
        (
            "ADD a[5] :one",
            vec![n("4"), n("5")],
            vec![n("4"), n("5"), n("1")],
        ),
        (
            "ADD a[0] :one, a[1] :one",
            vec![n("5")],
            vec![n("6"), n("1")],
        ),
        (
            "ADD a[1] :one, a[3] :one",
            vec![n("5")],
            vec![n("5"), n("1"), n("1")],
        ),
    ];
    for (expr, before, after) in cases {
        let mut item = l(before);
        add(expr, &mut item).unwrap();
        assert_eq!(item["a"], AttributeValue::L(after), "{expr}");
    }
}

#[test]
fn a_list_element_nested_in_lists_and_maps_is_added_to() {
    let mut item = l(vec![AttributeValue::L(vec![n("1")])]);
    add("ADD a[0][0] :one", &mut item).unwrap();
    add("ADD a[0][3] :one", &mut item).unwrap();
    assert_eq!(
        item["a"],
        AttributeValue::L(vec![AttributeValue::L(vec![n("2"), n("1")])])
    );
    let mut item = BTreeMap::from([("m".to_owned(), m(&[("l", AttributeValue::L(vec![n("4")]))]))]);
    add("ADD m.l[5] :one", &mut item).unwrap();
    assert_eq!(
        item["m"],
        m(&[("l", AttributeValue::L(vec![n("4"), n("1")]))])
    );
}

#[test]
fn a_set_is_added_to_a_list_element_or_appended() {
    let mut item = l(vec![ns("1")]);
    let actions = parse_update(&tokenize("ADD a[0] :s, a[1] :s").unwrap()).unwrap();
    let maps = ExpressionMaps::new(HashMap::new(), HashMap::from([("s".to_owned(), ns("2"))]));
    apply_update(&actions, &mut item, &maps).unwrap();
    let both = AttributeValue::NS(["1", "2"].map(str::to_owned).into());
    assert_eq!(item["a"], AttributeValue::L(vec![both, ns("2")]));
}

#[test]
fn a_list_element_of_another_type_is_refused() {
    for before in [
        vec![AttributeValue::S("x".to_owned())],
        vec![m(&[("x", n("1"))])],
        vec![ns("1")],
    ] {
        match add("ADD a[0] :one", &mut l(before)) {
            Err(DynamoDbError::ValidationException(msg)) => {
                assert_eq!(
                    msg,
                    "An operand in the update expression has an incorrect data type"
                );
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn a_list_element_under_a_missing_parent_is_refused() {
    refused("ADD a[0] :one", BTreeMap::new());
    refused("ADD a[0] :one", BTreeMap::from([("a".to_owned(), n("1"))]));
    refused("ADD a[1][0] :one", l(vec![AttributeValue::L(vec![])]));
}
