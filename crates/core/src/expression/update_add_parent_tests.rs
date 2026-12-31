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

fn nl(items: &[&str]) -> AttributeValue {
    AttributeValue::L(items.iter().map(|v| n(v)).collect())
}

fn run(
    expr: &str,
    mut item: BTreeMap<String, AttributeValue>,
    vals: &[(&str, &str)],
) -> BTreeMap<String, AttributeValue> {
    let actions = parse_update(&tokenize(expr).unwrap()).unwrap();
    let values = vals.iter().map(|(k, v)| ((*k).to_owned(), n(v))).collect();
    let maps = ExpressionMaps::new(HashMap::new(), values);
    apply_update(&actions, &mut item, &maps).unwrap();
    item
}

const XYZ: &[(&str, &str)] = &[("x", "10"), ("y", "20"), ("z", "30")];

/// Measured on live DynamoDB 2026-12-23, each request twice: every index of
/// one list resolves against the list as it was before the update. An index
/// at or past the end appends, in ascending index order, whatever the order
/// the actions were written in. A SET at such an index joins the same order.
#[test]
fn indexes_past_the_end_append_in_index_order() {
    let cases: Vec<(&str, AttributeValue, AttributeValue)> = vec![
        ("ADD a[1] :x, a[0] :y", nl(&[]), nl(&["20", "10"])),
        ("ADD a[5] :x, a[0] :y", nl(&[]), nl(&["20", "10"])),
        (
            "ADD a[0] :x, a[2] :x, a[1] :x",
            nl(&[]),
            nl(&["10", "10", "10"]),
        ),
        (
            "ADD a[2] :x, a[0] :z, a[1] :y",
            nl(&[]),
            nl(&["30", "20", "10"]),
        ),
        (
            "ADD a[4] :x, a[1] :y, a[0] :z",
            nl(&["9"]),
            nl(&["39", "20", "10"]),
        ),
        (
            "ADD a[3] :x, a[2] :y",
            nl(&["9", "8"]),
            nl(&["9", "8", "20", "10"]),
        ),
        ("ADD a[3] :x, a[2] :y", nl(&["0"]), nl(&["0", "20", "10"])),
        (
            "ADD a[2] :x, a[1] :y REMOVE a[0]",
            nl(&["7"]),
            nl(&["20", "10"]),
        ),
        (
            "ADD a[4] :x, a[3] :y REMOVE a[0]",
            nl(&["5", "6"]),
            nl(&["6", "20", "10"]),
        ),
        (
            "SET a[3] = :x ADD a[1] :y",
            nl(&["5"]),
            nl(&["5", "20", "10"]),
        ),
        (
            "SET a[1] = :x ADD a[3] :y",
            nl(&["5"]),
            nl(&["5", "10", "20"]),
        ),
        ("SET a[3] = :x ADD a[0] :y", nl(&["5"]), nl(&["25", "10"])),
        ("SET a[0] = :x ADD a[1] :y", nl(&["5"]), nl(&["10", "20"])),
        (
            "SET a[5] = :x ADD a[3] :y, a[1] :z",
            nl(&[]),
            nl(&["30", "20", "10"]),
        ),
        (
            "SET a[2] = :x ADD a[4] :y, a[3] :z",
            nl(&["5"]),
            nl(&["5", "10", "30", "20"]),
        ),
    ];
    for (expr, before, after) in cases {
        let item = run(expr, BTreeMap::from([("a".to_owned(), before)]), XYZ);
        assert_eq!(item["a"], after, "{expr}");
    }
}

#[test]
fn nested_and_separate_lists_keep_their_own_index_order() {
    let item = BTreeMap::from([("m".to_owned(), m(&[("l", nl(&[]))]))]);
    let item = run("ADD m.l[2] :x, m.l[1] :y", item, XYZ);
    assert_eq!(item["m"], m(&[("l", nl(&["20", "10"]))]));

    let item = BTreeMap::from([("m".to_owned(), m(&[("l", nl(&["1"]))]))]);
    let item = run("ADD m.l[3] :x, m.l[2] :y, m.l[0] :z", item, XYZ);
    assert_eq!(item["m"], m(&[("l", nl(&["31", "20", "10"]))]));

    let inner = AttributeValue::L(vec![nl(&[]), nl(&[])]);
    let item = run(
        "ADD a[1][3] :x, a[1][1] :y, a[0][2] :z",
        BTreeMap::from([("a".to_owned(), inner)]),
        XYZ,
    );
    assert_eq!(
        item["a"],
        AttributeValue::L(vec![nl(&["30"]), nl(&["20", "10"])])
    );

    let item = BTreeMap::from([("a".to_owned(), nl(&[])), ("b".to_owned(), nl(&[]))]);
    let item = run("ADD a[1] :x, b[1] :y, a[0] :z, b[0] :x", item, XYZ);
    assert_eq!(item["a"], nl(&["30", "10"]));
    assert_eq!(item["b"], nl(&["10", "20"]));

    let item = BTreeMap::from([("a".to_owned(), AttributeValue::L(vec![nl(&["1"])]))]);
    let item = run("ADD a[2] :x, a[0][0] :y", item, XYZ);
    assert_eq!(item["a"], AttributeValue::L(vec![nl(&["21"]), n("10")]));
}

#[test]
fn sets_append_in_index_order() {
    let mut item = l(vec![]);
    let actions = parse_update(&tokenize("ADD a[1] :s, a[0] :t").unwrap()).unwrap();
    let values = HashMap::from([("s".to_owned(), ns("1")), ("t".to_owned(), ns("2"))]);
    apply_update(
        &actions,
        &mut item,
        &ExpressionMaps::new(HashMap::new(), values),
    )
    .unwrap();
    assert_eq!(item["a"], AttributeValue::L(vec![ns("2"), ns("1")]));
}

/// Measured on live DynamoDB 2026-12-23, twice: an append and a SET of another
/// attribute in one expression both apply.
#[test]
fn an_append_and_a_set_of_another_attribute_both_apply() {
    let item = BTreeMap::from([("a".to_owned(), nl(&[]))]);
    let item = run("ADD a[0] :one SET b = :one", item, &[("one", "1")]);
    assert_eq!(item["a"], nl(&["1"]));
    assert_eq!(item["b"], n("1"));
}

/// Measured on live DynamoDB 2026-12-23, twice: a SET past the end joins the
/// index order when the expression holds any ADD, in range or on another list.
#[test]
fn sets_past_the_end_append_in_index_order_when_the_add_is_in_range() {
    let cases: Vec<(&str, AttributeValue, &[&str])> = vec![
        (
            "SET a[3] = :x, a[2] = :y ADD a[0] :z",
            nl(&["5"]),
            &["35", "20", "10"],
        ),
        (
            "SET a[9] = :x, a[4] = :y, a[6] = :z ADD a[0] :x",
            nl(&["1"]),
            &["11", "20", "30", "10"],
        ),
        (
            "SET a[3] = :x, a[2] = :y ADD b[0] :z",
            nl(&["5"]),
            &["5", "20", "10"],
        ),
    ];
    for (expr, before, after) in cases {
        let item = BTreeMap::from([("a".to_owned(), before), ("b".to_owned(), nl(&["1"]))]);
        let item = run(expr, item, XYZ);
        assert_eq!(item["a"], nl(after), "{expr}");
    }
}

/// Measured on live DynamoDB 2026-12-23, twice: the operand fault of a SET
/// past the end wins over the type fault of an ADD.
#[test]
fn a_set_operand_fault_past_the_end_wins_over_an_add_fault() {
    let mut item = BTreeMap::from([(
        "a".to_owned(),
        AttributeValue::L(vec![AttributeValue::S("s".to_owned())]),
    )]);
    match add("SET a[5] = b ADD a[0] :one, a[7] :one", &mut item) {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(
            msg,
            "The provided expression refers to an attribute that does not exist in the item"
        ),
        other => panic!("{other:?}"),
    }
}

/// A DELETE at a list index does nothing (#812), so it is refused beside an
/// ADD at a list index, as main refused the pair before ADD took the index.
#[test]
fn a_delete_at_a_list_index_beside_an_add_at_one_is_refused() {
    let list = AttributeValue::L(vec![AttributeValue::SS(["a".to_owned()].into())]);
    for expr in [
        "ADD a[3] :one DELETE a[0] :one",
        "SET a[2] = :one ADD a[3] :one DELETE a[0] :one",
    ] {
        refused(expr, BTreeMap::from([("a".to_owned(), list.clone())]));
    }
}

const MISSING: &str =
    "The provided expression refers to an attribute that does not exist in the item";
const TYPE: &str = "An operand in the update expression has an incorrect data type";

fn fault(expr: &str, item: BTreeMap<String, AttributeValue>) -> String {
    let actions = parse_update(&tokenize(expr).unwrap()).unwrap();
    let values = HashMap::from([
        ("x".to_owned(), n("1")),
        ("t".to_owned(), AttributeValue::SS(["t".to_owned()].into())),
    ]);
    match apply_update(
        &actions,
        &mut item.clone(),
        &ExpressionMaps::new(HashMap::new(), values),
    ) {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("{expr}: {other:?}"),
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

/// Measured on live DynamoDB 2026-12-31, each request twice: plain SETs, then
/// ADD paths and plain ADD types in written order, then the operands of SETs
/// past the end, then the types of ADDs at a list index.
#[test]
fn faults_come_in_the_order_the_service_reports_them() {
    let a1 = || BTreeMap::from([("a".to_owned(), nl(&["1"]))]);
    let a1n = || BTreeMap::from([("a".to_owned(), nl(&["1"])), ("n".to_owned(), s("s"))]);
    let cases: Vec<(&str, BTreeMap<String, AttributeValue>, &str)> = vec![
        ("SET a[3] = b ADD a[2] :x, c[0] :x", a1(), INVALID),
        ("SET a[3] = :x ADD c[0] :x", a1(), INVALID),
        ("SET a[3] = b ADD m.c :x", a1(), INVALID),
        ("SET a[3] = b ADD n :x, c[0] :x", a1n(), TYPE),
        ("SET a[3] = b ADD a[2] :x, a[1] :x", a1(), MISSING),
        ("SET a[3] = b, x = c ADD a[0] :x", a1(), MISSING),
        ("SET x = b ADD c[0] :x", a1(), MISSING),
        ("ADD n :x, c[0] :x", a1n(), TYPE),
    ];
    for (expr, item, msg) in cases {
        assert_eq!(fault(expr, item), msg, "{expr}");
    }
}

/// Measured on live DynamoDB 2026-12-31, each request twice: the refusal of a
/// DELETE at a list index beside an ADD at one comes after the SETs and the
/// earlier ADDs, as on main, and a DELETE of a plain path is not refused.
#[test]
fn the_delete_refusal_comes_after_earlier_faults() {
    let a1 = || BTreeMap::from([("a".to_owned(), nl(&["1"]))]);
    let cases: Vec<(&str, BTreeMap<String, AttributeValue>, &str)> = vec![
        ("SET b = c ADD a[0] :x DELETE a[1] :t", a1(), MISSING),
        (
            "SET b = c ADD a[0] :x DELETE a[1] :t",
            BTreeMap::new(),
            MISSING,
        ),
        ("ADD a[0] :x DELETE a[1] :t SET b = c", a1(), MISSING),
        (
            "SET x = c + :x ADD a[0] :x DELETE a[1] :t",
            BTreeMap::from([("a".to_owned(), nl(&["1"])), ("c".to_owned(), s("s"))]),
            TYPE,
        ),
        (
            "ADD n :x, a[0] :x DELETE a[1] :t",
            BTreeMap::from([("a".to_owned(), nl(&["1"])), ("n".to_owned(), s("s"))]),
            TYPE,
        ),
        ("SET a[3] = b ADD a[1] :x DELETE a[2] :t", a1(), MISSING),
        ("ADD c[0] :x DELETE a[1] :t", a1(), INVALID),
    ];
    for (expr, item, msg) in cases {
        assert_eq!(fault(expr, item), msg, "{expr}");
    }
    let mut item = BTreeMap::from([
        ("a".to_owned(), nl(&["1"])),
        (
            "s".to_owned(),
            AttributeValue::SS(["t".to_owned(), "u".to_owned()].into()),
        ),
    ]);
    let actions = parse_update(&tokenize("ADD a[0] :x DELETE s :t").unwrap()).unwrap();
    let values = HashMap::from([
        ("x".to_owned(), n("1")),
        ("t".to_owned(), AttributeValue::SS(["t".to_owned()].into())),
    ]);
    apply_update(
        &actions,
        &mut item,
        &ExpressionMaps::new(HashMap::new(), values),
    )
    .unwrap();
    assert_eq!(item["a"], nl(&["2"]));
    assert_eq!(item["s"], AttributeValue::SS(["u".to_owned()].into()));
}
