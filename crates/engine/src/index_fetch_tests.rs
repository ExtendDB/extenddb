// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests of the secondary index projection rules in `index_fetch`. The
//! expected answers were measured in us-east-1 on 2026-12-28, each request
//! twice, on a table keyed on `pk` and `sk` with the GSIs `gkx` (`KEYS_ONLY`)
//! and `gix` (`INCLUDE` `a`) on `g`, and the LSIs `lkx` (`KEYS_ONLY`) and
//! `lix` (`INCLUDE` `a`) on `l`.

use std::collections::HashMap;

use super::*;
use extenddb_core::expression::parse_projection;
use extenddb_core::expression::tokenize;
use extenddb_core::types::{AttributeValue, Capacity, KeyType, Projection, ProjectionType as Pt};

fn key(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    }
}

fn base() -> Vec<KeySchemaElement> {
    vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)]
}

fn index(name: &str, index_type: IndexType, projection_type: Pt, include: &[&str]) -> IndexInfo {
    let key_schema = match index_type {
        IndexType::Lsi => vec![key("pk", KeyType::Hash), key("l", KeyType::Range)],
        _ => vec![key("g", KeyType::Hash)],
    };
    IndexInfo {
        index_name: name.to_owned(),
        index_id: format!("{name}-id"),
        index_type,
        key_schema,
        projection: Projection {
            projection_type,
            non_key_attributes: (!include.is_empty())
                .then(|| include.iter().map(|s| (*s).to_owned()).collect()),
        },
    }
}

fn gix() -> IndexInfo {
    index("gix", IndexType::Gsi, Pt::Include, &["a"])
}

fn lkx() -> IndexInfo {
    index("lkx", IndexType::Lsi, Pt::KeysOnly, &[])
}

fn roots(expr: &str, names: &[(&str, &str)]) -> Vec<String> {
    let paths = parse_projection(&tokenize(expr).unwrap()).unwrap();
    let names: HashMap<String, String> = names
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    projection_path_roots(
        &paths,
        &ExpressionMaps::new(names, HashMap::new()),
        &HashMap::new(),
    )
}

fn gsi_refusal(info: &IndexInfo, expr: &str) -> Option<String> {
    refuse_unprojected_gsi_read(info, &base(), &roots(expr, &[]))
        .err()
        .map(|e| e.message().to_owned())
}

#[test]
fn a_gsi_refusal_names_the_unprojected_attributes_in_written_order() {
    let rows = [
        ("pk, c", Some("[c]")),
        ("d, c, small", Some("[d, c, small]")),
        ("c.x, a", Some("[c]")),
        ("c[0], a.x", Some("[c]")),
        ("c.x, c.y", Some("[c]")),
        ("a, g, pk, sk", None),
    ];
    for (expr, missing) in rows {
        let expected = missing.map(|m| {
            format!("One or more parameter values were invalid: Global secondary index gix does not project {m}")
        });
        assert_eq!(gsi_refusal(&gix(), expr), expected, "{expr}");
    }
    let gkx = index("gkx", IndexType::Gsi, Pt::KeysOnly, &[]);
    assert_eq!(
        gsi_refusal(&gkx, "a").as_deref(),
        Some(
            "One or more parameter values were invalid: Global secondary index gkx does not project [a]"
        )
    );
}

#[test]
fn a_name_reference_and_an_attributes_to_get_name_are_resolved() {
    assert_eq!(roots("#n, a", &[("n", "c")]), ["c", "a"]);
    let paths = parse_projection(&tokenize("#_ag0, #_ag1").unwrap()).unwrap();
    let extra = HashMap::from([
        ("#_ag0".to_owned(), "d".to_owned()),
        ("#_ag1".to_owned(), "c".to_owned()),
    ]);
    let got = projection_path_roots(&paths, &ExpressionMaps::default(), &extra);
    assert_eq!(got, ["d", "c"]);
}

#[test]
fn no_index_but_a_gsi_that_leaves_attributes_out_is_refused() {
    let named = ["c".to_owned()];
    for info in [
        index("gall", IndexType::Gsi, Pt::All, &[]),
        lkx(),
        index("lix", IndexType::Lsi, Pt::Include, &["a"]),
    ] {
        assert!(refuse_unprojected_gsi_read(&info, &base(), &named).is_ok());
    }
}

#[test]
fn an_lsi_read_reaches_the_table_for_all_attributes_or_an_unprojected_name() {
    let names = |list: &[&str]| -> Vec<String> { list.iter().map(|s| (*s).to_owned()).collect() };
    let lix = index("lix", IndexType::Lsi, Pt::Include, &["a"]);
    let lall = index("lall", IndexType::Lsi, Pt::All, &[]);
    let all = Some(&Select::AllAttributes);
    let rows: [(&IndexInfo, Option<&Select>, Vec<String>, bool); 10] = [
        (&lkx(), None, names(&["small"]), true),
        (&lkx(), None, names(&["nope"]), true),
        (&lkx(), all, vec![], true),
        (&lkx(), None, names(&["sk", "l", "pk"]), false),
        (&lkx(), None, vec![], false),
        (&lkx(), Some(&Select::Count), vec![], false),
        (&lix, None, names(&["a"]), false),
        (&lix, None, names(&["a", "small"]), true),
        (&lall, all, names(&["small"]), false),
        (&gix(), all, names(&["small"]), false),
    ];
    for (info, select, projected, reads) in rows {
        assert_eq!(
            reads_table_items(info, &base(), select, &projected),
            reads,
            "{} {select:?} {projected:?}",
            info.index_name
        );
    }
}

#[test]
fn table_units_round_each_item_up_and_charge_a_block_for_none() {
    let item = |bytes: usize| -> Item {
        Item::from([("d".to_owned(), AttributeValue::S("x".repeat(bytes - 1)))])
    };
    let blocks: u64 = [1024, 5120, 9216]
        .into_iter()
        .map(|b| table_item_blocks(Some(&item(b))))
        .sum();
    assert_eq!(blocks, 6);
    assert_eq!(table_item_blocks(Some(&item(4096))), 1);
    assert_eq!(table_item_blocks(Some(&item(4097))), 2);
    assert_eq!(table_item_blocks(None), 0);
    assert!((table_read_units(6, true) - 6.0).abs() < f64::EPSILON);
    assert!((table_read_units(6, false) - 3.0).abs() < f64::EPSILON);
    assert!((table_read_units(0, true) - 1.0).abs() < f64::EPSILON);
    assert!((table_read_units(0, false) - 0.5).abs() < f64::EPSILON);
}

#[test]
fn the_table_read_lands_on_the_table_arm_and_the_total() {
    let mut cc = ConsumedCapacity::read_on_index("t", "lkx", 1.0, false);
    let added = add_table_read(Some(&mut cc), Some(6), true);
    assert!((added - 6.0).abs() < f64::EPSILON);
    assert!((cc.capacity_units - 7.0).abs() < f64::EPSILON);
    let table: &Capacity = cc.table.as_ref().unwrap();
    assert!((table.capacity_units - 6.0).abs() < f64::EPSILON);
    let mut total = ConsumedCapacity::read("t", 1.0, false);
    add_table_read(Some(&mut total), Some(6), true);
    assert!((total.capacity_units - 7.0).abs() < f64::EPSILON);
    assert!(total.table.is_none());
    assert!((add_table_read(None, Some(0), false) - 0.5).abs() < f64::EPSILON);
    let mut untouched = ConsumedCapacity::read_on_index("t", "lkx", 1.0, false);
    assert!(add_table_read(Some(&mut untouched), None, true).abs() < f64::EPSILON);
    assert!((untouched.capacity_units - 1.0).abs() < f64::EPSILON);
}
