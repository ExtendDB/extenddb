// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UPDATED_OLD` and `UPDATED_NEW` give the touched elements of one list as
//! one list in index order, each read at its written path in the old or the
//! new item (measured in us-east-1 on 2026-12-11, each request twice).

use std::collections::{BTreeMap, HashMap};

use extenddb_core::expression::{ExpressionMaps, apply_update_validated, parse_update, tokenize};
use extenddb_core::types::{AttributeValue, Item};

use super::super::filter_to_updated_attrs;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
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

fn strs(items: &[&str]) -> AttributeValue {
    l(&items.iter().map(|v| s(v)).collect::<Vec<_>>())
}

fn item(entries: &[(&str, AttributeValue)]) -> Item {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect::<BTreeMap<_, _>>()
}

/// The `(UPDATED_OLD, UPDATED_NEW)` images of `expr` on `old`, with the
/// values `:x` and `:y`.
fn images(expr: &str, old: &[(&str, AttributeValue)]) -> (Item, Item) {
    images_with_names(expr, old, HashMap::new())
}

fn images_with_names(
    expr: &str,
    old: &[(&str, AttributeValue)],
    names: HashMap<String, String>,
) -> (Item, Item) {
    let old = item(old);
    let actions = parse_update(&tokenize(expr).unwrap()).unwrap();
    let values = HashMap::from([("x".to_owned(), s("X")), ("y".to_owned(), s("Y"))]);
    let maps = ExpressionMaps::new(names, values);
    let mut new = old.clone();
    apply_update_validated(&actions, &mut new, &maps, &[], &[]).unwrap();
    (
        filter_to_updated_attrs(&old, &actions, &maps),
        filter_to_updated_attrs(&new, &actions, &maps),
    )
}

#[test]
fn removed_elements_of_one_list_come_back_in_index_order() {
    let abcd = [("l", strs(&["a", "b", "c", "d"]))];
    for expr in ["REMOVE l[0], l[2]", "REMOVE l[2], l[0]"] {
        let (old, new) = images(expr, &abcd);
        assert_eq!(old, item(&[("l", strs(&["a", "c"]))]), "{expr}");
        assert_eq!(new, item(&[("l", strs(&["b"]))]), "{expr}");
    }
    let abcde = [("l", strs(&["a", "b", "c", "d", "e"]))];
    let (old, new) = images("REMOVE l[3], l[1], l[2]", &abcde);
    assert_eq!(old, item(&[("l", strs(&["b", "c", "d"]))]));
    assert_eq!(new, item(&[("l", strs(&["e"]))]));
    let (old, new) = images("REMOVE l[0], l[1]", &[("l", strs(&["a", "b"]))]);
    assert_eq!(old, item(&[("l", strs(&["a", "b"]))]));
    assert_eq!(new, item(&[]));
}

#[test]
fn set_elements_of_one_list_come_back_in_index_order() {
    let l012 = [("l", strs(&["l0", "l1", "l2"]))];
    let (old, new) = images("SET l[2] = :x, l[0] = :y", &l012);
    assert_eq!(old, item(&[("l", strs(&["l0", "l2"]))]));
    assert_eq!(new, item(&[("l", strs(&["Y", "X"]))]));
    let (old, new) = images(
        "SET l[1] = :x REMOVE l[0]",
        &[("l", strs(&["a", "b", "c"]))],
    );
    assert_eq!(old, item(&[("l", strs(&["a", "b"]))]));
    assert_eq!(new, item(&[("l", strs(&["X", "c"]))]));
    let maps = [(
        "l",
        l(&[m(&[("a", s("a0")), ("b", s("b0")), ("c", s("c0"))])]),
    )];
    let (old, new) = images("SET l[0].a = :x, l[0].b = :y", &maps);
    assert_eq!(
        old,
        item(&[("l", l(&[m(&[("a", s("a0")), ("b", s("b0"))])]))])
    );
    assert_eq!(
        new,
        item(&[("l", l(&[m(&[("a", s("X")), ("b", s("Y"))])]))])
    );
}

#[test]
fn nested_and_two_lists_merge_per_list() {
    let nested = [("nested", l(&[s("first"), strs(&["a", "b"])]))];
    let (old, new) = images("REMOVE nested[0], nested[1][0]", &nested);
    assert_eq!(old, item(&[("nested", l(&[s("first"), strs(&["a"])]))]));
    assert_eq!(new, item(&[("nested", l(&[strs(&["b"])]))]));
    let two = [("l", strs(&["a", "b", "c"])), ("k", strs(&["x", "y", "z"]))];
    let (old, new) = images("REMOVE l[0], k[1], l[2], k[0]", &two);
    assert_eq!(
        old,
        item(&[("l", strs(&["a", "c"])), ("k", strs(&["x", "y"]))])
    );
    assert_eq!(new, item(&[("l", strs(&["b"])), ("k", strs(&["z"]))]));
    let mixed = [(
        "l",
        l(&[
            m(&[("m", s("m0")), ("n", s("n0"))]),
            m(&[("m", s("m1")), ("n", s("n1"))]),
        ]),
    )];
    let (old, new) = images("REMOVE l[0], l[1].m", &mixed);
    let first = m(&[("m", s("m0")), ("n", s("n0"))]);
    assert_eq!(old, item(&[("l", l(&[first, m(&[("m", s("m1"))])]))]));
    assert_eq!(new, item(&[("l", l(&[m(&[("n", s("n1"))])]))]));
}

#[test]
fn a_name_placeholder_on_a_list_path_resolves() {
    let names = HashMap::from([
        ("x".to_owned(), "l".to_owned()),
        ("k".to_owned(), "m".to_owned()),
    ]);
    let abcd = [("l", strs(&["a", "b", "c", "d"]))];
    let (old, new) = images_with_names("REMOVE #x[2], #x[0]", &abcd, names.clone());
    assert_eq!(old, item(&[("l", strs(&["a", "c"]))]));
    assert_eq!(new, item(&[("l", strs(&["b"]))]));
    let maps = [("l", l(&[m(&[("m", s("m0")), ("n", s("n0"))])]))];
    let (old, new) = images_with_names("SET #x[0].#k = :x", &maps, names);
    assert_eq!(old, item(&[("l", l(&[m(&[("m", s("m0"))])]))]));
    assert_eq!(new, item(&[("l", l(&[m(&[("m", s("X"))])]))]));
}
