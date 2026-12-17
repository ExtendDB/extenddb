// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Every path of an update names a place in the pre-update item (measured in
//! us-east-1 on 2026-12-11, each request twice).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::super::apply_update;
use crate::error::DynamoDbError;
use crate::expression::resolver::ExpressionMaps;
use crate::expression::tokenizer::tokenize;
use crate::expression::update_parser::parse_update;
use crate::types::AttributeValue;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_owned())
}

fn l(items: &[AttributeValue]) -> AttributeValue {
    AttributeValue::L(items.to_vec())
}

fn m(entries: &[(&str, AttributeValue)]) -> AttributeValue {
    AttributeValue::M(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

fn ss(items: &[&str]) -> AttributeValue {
    AttributeValue::SS(
        items
            .iter()
            .map(|v| (*v).to_owned())
            .collect::<BTreeSet<_>>(),
    )
}

fn strs(items: &[&str]) -> AttributeValue {
    l(&items.iter().map(|v| s(v)).collect::<Vec<_>>())
}

/// Apply `expr` to `item` with the values `:x`, `:y`, `:ten`, `:d`, `:m`
/// (`{n: 5}`), `:ma` (`{n: 5, a: {}}`) and `:one`.
fn update(expr: &str, item: &[(&str, AttributeValue)]) -> BTreeMap<String, AttributeValue> {
    try_update(expr, item).unwrap()
}

fn try_update(
    expr: &str,
    item: &[(&str, AttributeValue)],
) -> Result<BTreeMap<String, AttributeValue>, DynamoDbError> {
    let mut item: BTreeMap<String, AttributeValue> = item
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect();
    let actions = parse_update(&tokenize(expr).unwrap()).unwrap();
    let values = HashMap::from([
        ("x".to_owned(), s("X")),
        ("y".to_owned(), s("Y")),
        ("ten".to_owned(), n("10")),
        ("d".to_owned(), ss(&["x", "z"])),
        ("m".to_owned(), m(&[("n", n("5"))])),
        ("ma".to_owned(), m(&[("n", n("5")), ("a", m(&[]))])),
        ("one".to_owned(), n("1")),
    ]);
    let maps = ExpressionMaps::new(HashMap::from([("n".to_owned(), "l".to_owned())]), values);
    apply_update(&actions, &mut item, &maps)?;
    Ok(item)
}

#[test]
fn two_indexes_of_one_list_are_both_removed() {
    let item = update("REMOVE l[0], l[1]", &[("l", strs(&["a", "b"]))]);
    assert_eq!(item["l"], strs(&[]));
    let abcd = strs(&["a", "b", "c", "d"]);
    let item = update("REMOVE l[0], l[2]", &[("l", abcd.clone())]);
    assert_eq!(item["l"], strs(&["b", "d"]));
    let item = update("REMOVE l[2], l[0]", &[("l", abcd)]);
    assert_eq!(item["l"], strs(&["b", "d"]));
    let abcde = strs(&["a", "b", "c", "d", "e"]);
    let item = update("REMOVE l[3], l[1], #n[2]", &[("l", abcde)]);
    assert_eq!(item["l"], strs(&["a", "e"]));
}

#[test]
fn nested_lists_and_two_lists_resolve_against_the_old_item() {
    let item = update(
        "REMOVE a.l[0], a.l[1]",
        &[("a", m(&[("l", strs(&["a", "b", "c"]))]))],
    );
    assert_eq!(item["a"], m(&[("l", strs(&["c"]))]));
    let nested = l(&[s("first"), strs(&["a", "b"])]);
    let item = update("REMOVE nested[0], nested[1][0]", &[("nested", nested)]);
    assert_eq!(item["nested"], l(&[strs(&["b"])]));
    let nested = l(&[strs(&["a", "b", "c"]), s("z")]);
    let item = update("REMOVE nested[0][2], nested[0][0]", &[("nested", nested)]);
    assert_eq!(item["nested"], l(&[strs(&["b"]), s("z")]));
    let maps = l(&[
        m(&[("m", s("m0")), ("n", s("n0"))]),
        m(&[("m", s("m1")), ("n", s("n1"))]),
    ]);
    let item = update("REMOVE l[0], l[1].m", &[("l", maps)]);
    assert_eq!(item["l"], l(&[m(&[("n", s("n1"))])]));
    let two = [("l", strs(&["a", "b", "c"])), ("k", strs(&["x", "y", "z"]))];
    let item = update("REMOVE l[0], k[1], l[2], k[0]", &two);
    assert_eq!(item["l"], strs(&["b"]));
    assert_eq!(item["k"], strs(&["z"]));
}

#[test]
fn an_index_past_the_end_of_the_old_list_is_a_no_op() {
    let item = update("REMOVE l[5], l[0]", &[("l", strs(&["a", "b"]))]);
    assert_eq!(item["l"], strs(&["b"]));
    let item = update("REMOVE l[0], l[2]", &[("l", strs(&["a", "b"]))]);
    assert_eq!(item["l"], strs(&["b"]));
    // A SET past the end appends; a REMOVE of the index it landed on names
    // nothing in the old item.
    let item = update(
        "SET l[5] = :x REMOVE l[3]",
        &[("l", strs(&["a", "b", "c"]))],
    );
    assert_eq!(item["l"], strs(&["a", "b", "c", "X"]));
    let expr = "SET l[7] = :x, l[8] = :y REMOVE l[4], l[0]";
    let item = update(expr, &[("l", strs(&["a", "b", "c"]))]);
    assert_eq!(item["l"], strs(&["b", "c", "X", "Y"]));
}

#[test]
fn set_into_the_list_names_the_old_index() {
    let abc = strs(&["a", "b", "c"]);
    let item = update("SET l[1] = :x REMOVE l[0]", &[("l", abc.clone())]);
    assert_eq!(item["l"], strs(&["X", "c"]));
    let item = update("SET l[2] = :x REMOVE l[0], l[1]", &[("l", abc.clone())]);
    assert_eq!(item["l"], strs(&["X"]));
    let item = update("SET l[5] = :x REMOVE l[0]", &[("l", abc)]);
    assert_eq!(item["l"], strs(&["b", "c", "X"]));
}

#[test]
fn add_and_delete_name_the_old_index() {
    let item = update(
        "REMOVE l[0] ADD l[1].n :ten",
        &[("l", l(&[m(&[("n", n("1"))]), m(&[("n", n("2"))])]))],
    );
    assert_eq!(item["l"], l(&[m(&[("n", n("12"))])]));
    let sets = l(&[m(&[("s", ss(&["x", "y"]))]), m(&[("s", ss(&["z", "w"]))])]);
    let item = update("REMOVE l[0] DELETE l[1].s :d", &[("l", sets)]);
    assert_eq!(item["l"], l(&[m(&[("s", ss(&["w"]))])]));
    let item = update(
        "REMOVE l[0], l[1] ADD c :ten",
        &[("l", strs(&["a", "b", "c"])), ("c", n("1"))],
    );
    assert_eq!(item["l"], strs(&["c"]));
    assert_eq!(item["c"], n("11"));
}

#[test]
fn add_or_delete_through_a_parent_a_set_appended_is_refused() {
    let invalid = "The document path provided in the update expression is invalid for update";
    let one = || l(&[m(&[("n", n("1"))])]);
    let sets = || l(&[m(&[("s", ss(&["x", "z"]))])]);
    for (expr, item) in [
        ("SET l[2] = :m REMOVE l[0] ADD l[1].n :one", one()),
        (
            "SET l[5] = :m REMOVE l[0] ADD l[2].n :one",
            l(&[s("a"), m(&[("n", n("1"))])]),
        ),
        ("SET l[3] = :m ADD l[1].n :one", one()),
        ("SET l[3] = :m ADD l[1].k :one", one()),
        ("SET l[2] = :m REMOVE l[0] DELETE l[1].s :d", sets()),
        ("SET l[4] = :m DELETE l[1].s :d", sets()),
    ] {
        match try_update(expr, &[("l", item)]) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, invalid, "{expr}"),
            other => panic!("{expr}: {other:?}"),
        }
    }
}

#[test]
fn add_or_delete_through_a_parent_that_existed_is_applied() {
    let pair = l(&[m(&[("n", n("1"))]), m(&[("n", n("9"))])]);
    let item = update("SET l[1] = :m ADD l[0].n :one", &[("l", pair)]);
    assert_eq!(item["l"], l(&[m(&[("n", n("2"))]), m(&[("n", n("5"))])]));
    let item = update("SET m.a = :x ADD m.b :one", &[("m", m(&[]))]);
    assert_eq!(item["m"], m(&[("a", s("X")), ("b", n("1"))]));
    let item = update("ADD l[0].n :one", &[("l", l(&[m(&[("n", n("1"))])]))]);
    assert_eq!(item["l"], l(&[m(&[("n", n("2"))])]));
    let sets = l(&[m(&[("s", ss(&["x", "y"]))])]);
    let item = update("DELETE l[0].s :d", &[("l", sets)]);
    assert_eq!(item["l"], l(&[m(&[("s", ss(&["y"]))])]));
    let item = update("ADD c :one", &[("l", strs(&["a"]))]);
    assert_eq!(item["c"], n("1"));
}

#[test]
fn remove_through_a_parent_a_set_appended_is_refused() {
    let invalid = "The document path provided in the update expression is invalid for update";
    let one = || l(&[m(&[("n", n("1"))])]);
    let nested = l(&[m(&[("k", l(&[m(&[("n", n("1"))])]))])]);
    for (expr, item) in [
        ("SET l[5] = :m REMOVE l[1].n", one()),
        ("SET l[5] = :m REMOVE l[3].k", strs(&["a", "b", "c"])),
        ("SET l[5] = :x REMOVE l[3][0]", strs(&["a", "b", "c"])),
        ("SET l[0].k[3] = :m REMOVE l[0].k[1].n", nested),
    ] {
        match try_update(expr, &[("l", item)]) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, invalid, "{expr}"),
            other => panic!("{expr}: {other:?}"),
        }
    }
}

#[test]
fn remove_through_a_parent_that_existed_is_applied() {
    let item = update(
        "SET l[3] = :m REMOVE l[1]",
        &[("l", l(&[m(&[("n", n("1"))])]))],
    );
    assert_eq!(item["l"], l(&[m(&[("n", n("1"))]), m(&[("n", n("5"))])]));
    let nk = l(&[m(&[("n", n("1")), ("k", n("2"))])]);
    let item = update("SET l[3] = :m REMOVE l[0].n", &[("l", nk)]);
    assert_eq!(item["l"], l(&[m(&[("k", n("2"))]), m(&[("n", n("5"))])]));
    let pair = l(&[m(&[("n", n("1"))]), m(&[("n", n("2"))])]);
    let item = update("SET l[5] = :m REMOVE l[1].n, l[0]", &[("l", pair)]);
    assert_eq!(item["l"], l(&[m(&[]), m(&[("n", n("5"))])]));
    let item = update(
        "SET l[3] = :m REMOVE l[0].zz",
        &[("l", l(&[m(&[("n", n("1"))])]))],
    );
    assert_eq!(item["l"], l(&[m(&[("n", n("1"))]), m(&[("n", n("5"))])]));
    let ab = m(&[("a", m(&[("b", s("B"))]))]);
    let item = update("SET m.c = :x REMOVE m.a.b", &[("m", ab)]);
    assert_eq!(item["m"], m(&[("a", m(&[])), ("c", s("X"))]));
}

#[test]
fn paths_below_an_element_a_set_appended_are_refused_at_any_depth() {
    let invalid = "The document path provided in the update expression is invalid for update";
    let one = || l(&[m(&[("n", n("1"))])]);
    for (expr, item) in [
        ("SET l[5] = :m REMOVE l[1].a.b", one()),
        ("SET l[5] = :m DELETE l[1].a.s :d", one()),
        ("SET l[5] = :m ADD l[1].a.c :one", one()),
        ("SET l[5] = :m REMOVE l[1].a.b.c", one()),
        ("SET l[5] = :ma REMOVE l[1].a.b.c", one()),
        ("SET l[5] = :ma ADD l[1].a.b.c :one", one()),
        (
            "SET l[0].k[3] = :m REMOVE l[0].k[1].a.b",
            l(&[m(&[("k", strs(&["x"]))])]),
        ),
    ] {
        match try_update(expr, &[("l", item)]) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, invalid, "{expr}"),
            other => panic!("{expr}: {other:?}"),
        }
    }
}

#[test]
fn paths_below_elements_that_existed_are_applied_at_any_depth() {
    let five = || m(&[("n", n("5"))]);
    let abc = l(&[m(&[("a", m(&[("b", s("B")), ("c", s("C"))]))])]);
    let item = update("SET l[3] = :m REMOVE l[0].a.b", &[("l", abc)]);
    assert_eq!(item["l"], l(&[m(&[("a", m(&[("c", s("C"))]))]), five()]));
    let ab = l(&[m(&[("a", m(&[("b", s("B"))]))])]);
    let item = update("SET l[3] = :m ADD l[0].a.c :one", &[("l", ab)]);
    let added = m(&[("a", m(&[("b", s("B")), ("c", n("1"))]))]);
    assert_eq!(item["l"], l(&[added, five()]));
    let xy = l(&[m(&[("a", m(&[("s", ss(&["x", "y"]))]))])]);
    let item = update("SET l[3] = :m DELETE l[0].a.s :d", &[("l", xy)]);
    let deleted = m(&[("a", m(&[("s", ss(&["y"]))]))]);
    assert_eq!(item["l"], l(&[deleted, five()]));
    let cd = m(&[("b", m(&[("c", s("C")), ("d", s("D"))]))]);
    let item = update(
        "SET l[3] = :m REMOVE l[0].a.b.c",
        &[("l", l(&[m(&[("a", cd)])]))],
    );
    let removed = m(&[("a", m(&[("b", m(&[("d", s("D"))]))]))]);
    assert_eq!(item["l"], l(&[removed, five()]));
}
