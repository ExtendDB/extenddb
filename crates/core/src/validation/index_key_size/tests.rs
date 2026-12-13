// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The sentences and orders below are the service's, measured in us-east-1 on
//! 2026-12-13 (see the module documentation).

use std::collections::HashMap;

use super::*;
use crate::types::{AttributeDefinition, AttributeValue, ScalarAttributeType};
use crate::validation::{validate_index_key_literal_operands, validate_index_keys};

fn ks(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    }
}

fn s(n: usize) -> AttributeValue {
    AttributeValue::S("x".repeat(n))
}

fn item(attrs: &[(&str, AttributeValue)]) -> Item {
    attrs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.clone()))
        .collect()
}

fn message(e: DynamoDbError) -> String {
    match e {
        DynamoDbError::ValidationException(m) => m,
        other => panic!("not a ValidationException: {other:?}"),
    }
}

struct Schemas {
    gsi_h: Vec<KeySchemaElement>,
    gsi_r: Vec<KeySchemaElement>,
    gsi_m: Vec<KeySchemaElement>,
    gsi_b: Vec<KeySchemaElement>,
}

fn schemas() -> Schemas {
    Schemas {
        gsi_h: vec![ks("g", KeyType::Hash)],
        gsi_r: vec![ks("h", KeyType::Hash), ks("s", KeyType::Range)],
        gsi_m: vec![ks("m1", KeyType::Hash), ks("m2", KeyType::Hash)],
        gsi_b: vec![ks("b", KeyType::Hash)],
    }
}

fn refs(sc: &Schemas) -> Vec<IndexKeyRef<'_>> {
    vec![
        IndexKeyRef {
            index_name: "gsiR",
            key_schema: &sc.gsi_r,
        },
        IndexKeyRef {
            index_name: "gsiM",
            key_schema: &sc.gsi_m,
        },
        IndexKeyRef {
            index_name: "gsiH",
            key_schema: &sc.gsi_h,
        },
        IndexKeyRef {
            index_name: "gsiB",
            key_schema: &sc.gsi_b,
        },
    ]
}

fn defs() -> Vec<AttributeDefinition> {
    [
        ("g", ScalarAttributeType::S),
        ("h", ScalarAttributeType::S),
        ("s", ScalarAttributeType::S),
        ("m1", ScalarAttributeType::S),
        ("m2", ScalarAttributeType::S),
        ("b", ScalarAttributeType::B),
    ]
    .into_iter()
    .map(|(n, t)| AttributeDefinition {
        attribute_name: n.to_owned(),
        attribute_type: t,
    })
    .collect()
}

#[test]
fn limits_are_inclusive_and_name_the_index() {
    let sc = schemas();
    let r = refs(&sc);
    assert!(validate_index_key_sizes(&item(&[("g", s(2048))]), &r).is_ok());
    assert!(validate_index_key_sizes(&item(&[("h", s(1)), ("s", s(1024))]), &r).is_ok());
    assert_eq!(
        message(validate_index_key_sizes(&item(&[("g", s(2049))]), &r).unwrap_err()),
        "One or more parameter values were invalid: Size limit exceeded for Index Key g \
         Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: gsiH"
    );
    // The range limit applies without the index's hash attribute.
    assert_eq!(
        message(validate_index_key_sizes(&item(&[("s", s(1025))]), &r).unwrap_err()),
        "One or more parameter values were invalid: Size limit exceeded for Index Key s \
         Actual Size: 1025 bytes Max Size: 1024 bytes IndexName: gsiR"
    );
    let b = item(&[("b", AttributeValue::B(vec![2; 2049]))]);
    assert!(
        message(validate_index_key_sizes(&b, &r).unwrap_err())
            .ends_with("Index Key b Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: gsiB")
    );
}

#[test]
fn a_string_is_sized_by_its_utf8_bytes() {
    let sc = schemas();
    let g = item(&[("g", AttributeValue::S("\u{e9}".repeat(1025)))]);
    assert!(
        message(validate_index_key_sizes(&g, &refs(&sc)).unwrap_err())
            .contains("Actual Size: 2050 bytes")
    );
}

#[test]
fn a_multi_attribute_index_adds_up_each_key_type() {
    let sc = schemas();
    let r = refs(&sc);
    let both = item(&[("m1", s(1025)), ("m2", s(1025))]);
    assert_eq!(
        message(validate_index_key_sizes(&both, &r).unwrap_err()),
        "One or more parameter values were invalid: Aggregate size for HASH key attributes \
         [m1, m2] of index gsiM has exceeded limit 2048 bytes, with actual size 2050 bytes"
    );
    let one = item(&[("m1", s(2049))]);
    assert!(
        message(validate_index_key_sizes(&one, &r).unwrap_err()).ends_with(
            "[m1, m2] of index gsiM has exceeded limit 2048 bytes, with actual size 2049 bytes"
        )
    );
    let range = vec![
        ks("h", KeyType::Hash),
        ks("r1", KeyType::Range),
        ks("r2", KeyType::Range),
    ];
    let mr = [IndexKeyRef {
        index_name: "gsiMR",
        key_schema: &range,
    }];
    assert!(validate_index_key_sizes(&item(&[("r1", s(512)), ("r2", s(512))]), &mr).is_ok());
    assert_eq!(
        message(
            validate_index_key_sizes(&item(&[("r1", s(600)), ("r2", s(600))]), &mr).unwrap_err()
        ),
        "One or more parameter values were invalid: Aggregate size for RANGE key attributes \
         [r1, r2] of index gsiMR has exceeded limit 1024 bytes, with actual size 1200 bytes"
    );
    // The single HASH attribute of that index takes the aggregate sentence.
    assert!(
        message(validate_index_key_sizes(&item(&[("h", s(2049))]), &mr).unwrap_err())
            .contains("Aggregate size for HASH key attributes [h] of index gsiMR")
    );
}

#[test]
fn indexes_go_in_name_order_and_hash_before_range() {
    let sc = schemas();
    let r = refs(&sc);
    // gsiH sorts before gsiR.
    let e = validate_index_key_sizes(&item(&[("g", s(2049)), ("s", s(1025))]), &r).unwrap_err();
    assert!(message(e).ends_with("IndexName: gsiH"));
    let e = validate_index_key_sizes(&item(&[("h", s(2049)), ("s", s(1025))]), &r).unwrap_err();
    assert!(message(e).contains("Index Key h "));
    // An earlier index's range fault wins over a later index's hash fault.
    let la = vec![ks("pk", KeyType::Hash), ks("la", KeyType::Range)];
    let mut r2 = refs(&sc);
    r2.push(IndexKeyRef {
        index_name: "aLsi",
        key_schema: &la,
    });
    let e = validate_index_key_sizes(&item(&[("la", s(1025)), ("g", s(2049))]), &r2).unwrap_err();
    assert!(message(e).ends_with("IndexName: aLsi"));
}

#[test]
fn a_put_reports_the_size_ahead_of_a_type_or_empty_fault() {
    let sc = schemas();
    let r = refs(&sc);
    // gsiB's wrong-typed key sorts first, the size of gsiH still wins.
    let wrong = item(&[("b", AttributeValue::S("v".into())), ("g", s(2049))]);
    assert!(
        message(validate_index_keys(&wrong, &r, &defs()).unwrap_err()).ends_with("IndexName: gsiH")
    );
    let empty = item(&[("b", AttributeValue::B(Vec::new())), ("g", s(2049))]);
    assert!(
        message(validate_index_keys(&empty, &r, &defs()).unwrap_err())
            .starts_with("One or more parameter values were invalid: Size limit exceeded")
    );
}

#[test]
fn fit_is_false_for_an_over_limit_key() {
    let sc = schemas();
    assert!(index_key_sizes_fit(&item(&[("g", s(2048))]), &sc.gsi_h));
    assert!(!index_key_sizes_fit(&item(&[("g", s(2049))]), &sc.gsi_h));
    assert!(!index_key_sizes_fit(&item(&[("s", s(1025))]), &sc.gsi_r));
    assert!(index_key_sizes_fit(&item(&[("s", s(1025))]), &sc.gsi_h));
}

#[test]
fn after_update_uses_the_computed_value_sentence() {
    let sc = schemas();
    let e =
        validate_index_key_sizes_after_update(&item(&[("g", s(2049))]), &refs(&sc)).unwrap_err();
    assert_eq!(message(e), INDEX_KEY_BEYOND_SIZE_LIMITS);
}

fn set(name: &str, value: Expr) -> UpdateAction {
    UpdateAction::Set {
        path: vec![PathElement::Attribute(name.to_owned())],
        value,
    }
}

fn ph(name: &str) -> Expr {
    Expr::Placeholder(name.to_owned())
}

fn maps(values: &[(&str, AttributeValue)]) -> ExpressionMaps {
    let mut names = HashMap::new();
    names.insert("n".to_owned(), "g".to_owned());
    ExpressionMaps::new(
        names,
        values
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect(),
    )
}

#[test]
fn literal_set_operands_are_sized() {
    let sc = schemas();
    let r = refs(&sc);
    let m = maps(&[
        (":g", s(2049)),
        (":v", s(1)),
        (":n", AttributeValue::N("1".into())),
    ]);
    let e =
        validate_index_key_literal_operands(&[set("#n", ph(":g"))], &r, &defs(), &m).unwrap_err();
    assert!(message(e).ends_with("Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: gsiH"));
    // An attribute copy is not a literal: the finished item check takes it.
    let copy = set("g", Expr::Path(vec![PathElement::Attribute("big".into())]));
    assert!(validate_index_key_literal_operands(&[copy], &r, &defs(), &m).is_ok());
    // The aggregate of a multi-attribute index adds up the literals.
    let e = validate_index_key_literal_operands(
        &[set("m1", ph(":g")), set("m2", ph(":v"))],
        &r,
        &defs(),
        &m,
    )
    .unwrap_err();
    assert!(message(e).ends_with("with actual size 2050 bytes"));
    // A literal of the wrong type is reported ahead of an over-limit literal.
    let e = validate_index_key_literal_operands(
        &[set("g", ph(":g")), set("h", ph(":n"))],
        &r,
        &defs(),
        &m,
    )
    .unwrap_err();
    assert!(message(e).starts_with("One or more parameter values were invalid: Type mismatch"));
}

#[test]
fn legacy_puts_take_the_table_key_sentences() {
    let sc = schemas();
    let r = refs(&sc);
    let put = |v: AttributeValue| AttributeValueUpdate {
        value: Some(v),
        action: "PUT".to_owned(),
    };
    let one = |n: &str, v| HashMap::from([(n.to_owned(), put(v))]);
    assert_eq!(
        message(validate_attribute_updates_index_key_sizes(&one("g", s(2049)), &r).unwrap_err()),
        "One or more parameter values were invalid: \
         Size of hashkey has exceeded the maximum size limit of2048 bytes"
    );
    assert_eq!(
        message(validate_attribute_updates_index_key_sizes(&one("s", s(1025)), &r).unwrap_err()),
        "One or more parameter values were invalid: \
         Aggregated size of all range keys has exceeded the size limit of 1024 bytes"
    );
    assert!(validate_attribute_updates_index_key_sizes(&one("g", s(2048)), &r).is_ok());
    let both = HashMap::from([
        ("m1".to_owned(), put(s(1025))),
        ("m2".to_owned(), put(s(1025))),
    ]);
    assert!(
        message(validate_attribute_updates_index_key_sizes(&both, &r).unwrap_err())
            .contains("Aggregate size for HASH key attributes [m1, m2] of index gsiM")
    );
    // Only a PUT value is sized here: an ADD or DELETE value is not the
    // attribute's new value, and the finished item is checked later.
    for action in ["ADD", "DELETE"] {
        let other = HashMap::from([(
            "g".to_owned(),
            AttributeValueUpdate {
                value: Some(AttributeValue::SS(["x".repeat(2049)].into())),
                action: action.to_owned(),
            },
        )]);
        assert!(
            validate_attribute_updates_index_key_sizes(&other, &r).is_ok(),
            "{action}"
        );
    }
}

#[test]
fn a_number_is_sized_by_its_digit_pairs() {
    let sc = schemas();
    let r = refs(&sc);
    // Measured: m1 of 2049 bytes beside m2 as a number (the service sizes the
    // value whatever its type; the declared type is checked after the size).
    for (n, total) in [
        ("1", 2051),
        ("150", 2052),
        ("-1.5E+10", 2053),
        ("1E+125", 2051),
    ] {
        let it = item(&[("m1", s(2049)), ("m2", AttributeValue::N(n.to_owned()))]);
        assert!(
            message(validate_index_key_sizes(&it, &r).unwrap_err())
                .ends_with(&format!("with actual size {total} bytes")),
            "{n}"
        );
    }
}

#[test]
fn a_set_list_or_map_is_sized_by_its_whole_size() {
    let sc = schemas();
    let r = refs(&sc);
    let mut map = std::collections::BTreeMap::new();
    map.insert("a".to_owned(), s(2049));
    for (value, size) in [
        (AttributeValue::SS(["x".repeat(2049)].into()), 2049),
        (AttributeValue::M(map), 2054),
        (AttributeValue::L(vec![s(2049)]), 2053),
    ] {
        assert_eq!(
            message(validate_index_key_sizes(&item(&[("g", value)]), &r).unwrap_err()),
            format!(
                "One or more parameter values were invalid: Size limit exceeded for Index Key g \
                 Actual Size: {size} bytes Max Size: 2048 bytes IndexName: gsiH"
            )
        );
    }
    // Within the limit, the value's type is the fault.
    let small = item(&[("g", AttributeValue::SS(["x".to_owned()].into()))]);
    assert!(
        message(validate_index_keys(&small, &r, &defs()).unwrap_err())
            .contains("Type mismatch for Index Key g Expected: S Actual: SS")
    );
}

fn named<'a>(names: &'a [String], schema: &'a [KeySchemaElement]) -> Vec<IndexKeyRef<'a>> {
    names
        .iter()
        .map(|n| IndexKeyRef {
            index_name: n,
            key_schema: schema,
        })
        .collect()
}

fn first_named(it: &Item, indexes: &[IndexKeyRef<'_>], order: IndexKeyOrder) -> String {
    let m = message(validate_index_key_sizes_in(it, indexes, order).unwrap_err());
    m.rsplit(' ').next().unwrap_or_default().to_owned()
}

#[test]
fn name_hash_order_is_the_slot_order_of_the_name_hash() {
    let g = [ks("g", KeyType::Hash)];
    let rg = [ks("r", KeyType::Hash), ks("g", KeyType::Range)];
    let it = item(&[("g", s(2049))]);
    // Measured tables: aaH (g) and zzR (r, g) with g of 2049 bytes; aaH and
    // zzP both on g; zzC and aaC (one slot) both on g.
    let pair = [
        IndexKeyRef {
            index_name: "aaH",
            key_schema: &g,
        },
        IndexKeyRef {
            index_name: "zzR",
            key_schema: &rg,
        },
    ];
    assert_eq!(first_named(&it, &pair, IndexKeyOrder::Name), "aaH");
    assert_eq!(first_named(&it, &pair, IndexKeyOrder::NameHash), "zzR");
    let names = ["aaH".to_owned(), "zzP".to_owned()];
    assert_eq!(
        first_named(&it, &named(&names, &g), IndexKeyOrder::NameHash),
        "zzP"
    );
    let names = ["zzC".to_owned(), "aaC".to_owned()];
    assert_eq!(
        first_named(&it, &named(&names, &g), IndexKeyOrder::NameHash),
        "aaC"
    );
}

#[test]
fn name_hash_slots_grow_with_the_index_count() {
    // byA, byG, byW and ixY over g, with indexes on absent attributes beside
    // them (16, 32, 64 and 128 slots put a different one first): measured
    // byG first among 4 and 5 indexes, byW among 6 to 10, byA among 11 to
    // 21, ixY among 22 to 25.
    let g = [ks("g", KeyType::Hash)];
    let other = [ks("f", KeyType::Hash)];
    let it = item(&[("g", s(2049))]);
    let faulty = ["byA", "byG", "byW", "ixY"].map(str::to_owned);
    for (count, first) in [
        (4, "byG"),
        (5, "byG"),
        (6, "byW"),
        (10, "byW"),
        (11, "byA"),
        (21, "byA"),
        (22, "ixY"),
        (25, "ixY"),
    ] {
        let fill: Vec<String> = (0..count - 4).map(|i| format!("fill{i}")).collect();
        let mut indexes = named(&fill, &other);
        indexes.extend(named(&faulty, &g));
        assert_eq!(
            first_named(&it, &indexes, IndexKeyOrder::NameHash),
            first,
            "{count}"
        );
    }
}
