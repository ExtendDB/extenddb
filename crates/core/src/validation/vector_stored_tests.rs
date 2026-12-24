// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the stored vector check, from the answers DynamoDB gave in
//! us-east-1 on 13 Dec 2026.

use super::*;
use std::collections::HashMap;

use crate::expression::{ExpressionMaps, apply_update_validated, parse_update, tokenize};
use crate::types::{AttributeValue, CancellationReason, Projection, ProjectionType};

fn index() -> VectorIndexKeyInfo {
    VectorIndexKeyInfo {
        index_name: "vix".to_owned(),
        dimensions: 3,
        vector_attribute_name: "emb".to_owned(),
        search_schema: Vec::new(),
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        active: true,
    }
}

fn n(v: &str) -> AttributeValue {
    AttributeValue::N(v.to_owned())
}

fn vector() -> AttributeValue {
    AttributeValue::L(vec![n("1"), n("0"), n("0")])
}

/// The stored values the service refused a changing update over.
fn not_vectors() -> Vec<AttributeValue> {
    vec![
        AttributeValue::S("not a vector".to_owned()),
        n("5"),
        AttributeValue::L(vec![
            AttributeValue::S("a".to_owned()),
            AttributeValue::S("b".to_owned()),
            AttributeValue::S("c".to_owned()),
        ]),
        AttributeValue::L(vec![n("1"), n("2")]),
        AttributeValue::L(Vec::new()),
        AttributeValue::Null,
        AttributeValue::L(vec![n("1E39"), n("0"), n("0")]),
    ]
}

fn item(emb: Option<AttributeValue>) -> Item {
    let mut item = Item::new();
    item.insert("pk".to_owned(), AttributeValue::S("a".to_owned()));
    if let Some(emb) = emb {
        item.insert("emb".to_owned(), emb);
    }
    item
}

/// Apply `expression` to `start` as UpdateItem does, with `:o` = S "x" and
/// `:v` = a valid vector.
fn update(start: &Item, expression: &str, names: &[(&str, &str)]) -> Result<Item, DynamoDbError> {
    let values = HashMap::from([
        ("o".to_owned(), AttributeValue::S("x".to_owned())),
        ("v".to_owned(), vector()),
    ]);
    let names = names
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    let maps = ExpressionMaps::new(names, values);
    let actions = parse_update(&tokenize(expression)?)?;
    let mut out = start.clone();
    apply_update_validated(&actions, &mut out, &maps, &[index()], &[])?;
    Ok(out)
}

fn schema_violation(result: Result<Item, DynamoDbError>) {
    match result {
        Err(DynamoDbError::ValidationException(m)) => {
            assert_eq!(m, STORED_VECTOR_SCHEMA_VIOLATION);
        }
        other => panic!("expected Schema violation, got {other:?}"),
    }
}

#[test]
fn an_update_that_changes_the_item_and_keeps_a_stored_non_vector_is_a_schema_violation() {
    for stored in not_vectors() {
        let start = item(Some(stored));
        schema_violation(update(&start, "SET extra = :o", &[]));
        let mut with_extra = start.clone();
        with_extra.insert("extra".to_owned(), AttributeValue::S("y".to_owned()));
        schema_violation(update(&with_extra, "REMOVE extra", &[]));
        // Naming the vector attribute beside the change does not exempt it.
        schema_violation(update(&start, "SET #e = #e, extra = :o", &[("e", "emb")]));
    }
}

#[test]
fn an_update_that_changes_nothing_is_not() {
    for stored in not_vectors() {
        let start = item(Some(stored));
        let mut with_extra = start.clone();
        with_extra.insert("extra".to_owned(), AttributeValue::S("x".to_owned()));
        let same = update(&with_extra, "SET extra = :o", &[]).expect("the stored value again");
        assert_eq!(same, with_extra);
        update(&start, "REMOVE nope", &[]).expect("an absent attribute removed");
        let kept = update(&start, "SET #e = #e", &[("e", "emb")]).expect("SET emb = emb");
        assert_eq!(kept, start);
    }
}

#[test]
fn an_update_that_removes_or_replaces_the_vector_attribute_is_not() {
    for stored in not_vectors() {
        let start = item(Some(stored));
        let removed = update(&start, "REMOVE emb", &[]).expect("REMOVE emb is accepted");
        assert!(!removed.contains_key("emb"));
        let set = update(&start, "SET emb = :v", &[]).expect("SET emb = :v is accepted");
        assert_eq!(set.get("emb"), Some(&vector()));
        update(&start, "SET extra = :o REMOVE emb", &[]).expect("REMOVE with SET");
    }
}

#[test]
fn a_stored_vector_and_an_absent_attribute_are_not_checked() {
    update(&item(Some(vector())), "SET extra = :o", &[]).expect("a stored vector");
    update(&item(None), "SET extra = :o", &[]).expect("no vector attribute");
}

#[test]
fn a_table_without_vector_indexes_is_not_checked() {
    let start = item(Some(AttributeValue::S("x".to_owned())));
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([("o".to_owned(), AttributeValue::S("x".to_owned()))]),
    );
    let actions = parse_update(&tokenize("SET extra = :o").expect("tokens")).expect("parse");
    let mut out = start.clone();
    apply_update_validated(&actions, &mut out, &maps, &[], &[]).expect("no index");
    assert_eq!(out.get("extra"), Some(&AttributeValue::S("x".to_owned())));
}

#[test]
fn a_change_through_a_path_or_if_not_exists_keeps_the_stored_value() {
    for stored in not_vectors() {
        let start = item(Some(stored));
        schema_violation(update(
            &start,
            "SET emb = if_not_exists(emb, :v), extra = :o",
            &[],
        ));
        schema_violation(update(&start, "SET copied = emb", &[]));
    }
}

#[test]
fn a_change_to_a_search_schema_attribute_keeps_the_stored_value() {
    let mut tenant = index();
    tenant.search_schema = vec![crate::types::SearchSchemaElement {
        attribute_name: "tenant".to_owned(),
        element_type: crate::types::SearchSchemaElementType::Hash,
    }];
    for stored in not_vectors() {
        let start = item(Some(stored));
        let maps = ExpressionMaps::new(
            HashMap::new(),
            HashMap::from([("t".to_owned(), AttributeValue::S("t1".to_owned()))]),
        );
        let actions = parse_update(&tokenize("SET tenant = :t").expect("tokens")).expect("parse");
        let mut out = start.clone();
        let result =
            apply_update_validated(&actions, &mut out, &maps, &[tenant.clone()], &[]).map(|()| out);
        schema_violation(result);
    }
}

#[test]
fn every_vector_index_is_checked() {
    let second = VectorIndexKeyInfo {
        index_name: "vix2".to_owned(),
        dimensions: 2,
        vector_attribute_name: "emb2".to_owned(),
        ..index()
    };
    let indexes = [index(), second];
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([("o".to_owned(), AttributeValue::S("x".to_owned()))]),
    );
    let actions = parse_update(&tokenize("SET extra = :o").expect("tokens")).expect("parse");
    // A two-component list is a vector for the second index.
    let stored_values = not_vectors()
        .into_iter()
        .filter(|v| super::super::vector_item::validate_vector_attribute(v, &indexes[1]).is_err());
    for stored in stored_values {
        // The first index's attribute holds a vector, the second's does not.
        let mut start = item(Some(vector()));
        start.insert("emb2".to_owned(), stored);
        let mut out = start.clone();
        let result = apply_update_validated(&actions, &mut out, &maps, &indexes, &[]).map(|()| out);
        schema_violation(result);
    }
}

#[test]
fn an_evaluation_error_comes_before_the_stored_value() {
    for stored in not_vectors() {
        let mut start = item(Some(stored));
        start.insert("extra".to_owned(), AttributeValue::S("y".to_owned()));
        match update(&start, "SET extra = extra + :o", &[]) {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(
                m,
                "An operand in the update expression has an incorrect data type"
            ),
            other => panic!("expected the operand type error, got {other:?}"),
        }
    }
}

#[test]
fn the_nesting_path_update_leaves_the_stored_value_to_update_item() {
    for stored in not_vectors() {
        let start = item(Some(stored));
        let maps = ExpressionMaps::new(
            HashMap::new(),
            HashMap::from([("o".to_owned(), AttributeValue::S("x".to_owned()))]),
        );
        let actions = parse_update(&tokenize("SET extra = :o").expect("tokens")).expect("parse");
        let mut out = start.clone();
        crate::expression::apply_update_validated_changes(
            &actions,
            &mut out,
            &maps,
            &[index()],
            &[],
        )
        .expect("the stored value is left to apply_update_validated");
        assert_eq!(out.get("extra"), Some(&AttributeValue::S("x".to_owned())));
    }
}

#[test]
fn the_named_snapshot_holds_the_top_level_attributes_the_update_names() {
    let mut start = item(Some(vector()));
    start.insert(
        "m".to_owned(),
        AttributeValue::M(std::collections::BTreeMap::new()),
    );
    let maps = ExpressionMaps::new(
        HashMap::from([("e".to_owned(), "emb".to_owned())]),
        HashMap::from([("o".to_owned(), AttributeValue::S("x".to_owned()))]),
    );
    let actions =
        parse_update(&tokenize("SET m.a = :o, #e = #e, extra = :o REMOVE m.b").expect("tokens"))
            .expect("parse");
    let named = named_snapshot(&actions, &start, &maps);
    let names: Vec<&str> = named.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, vec!["m", "emb", "extra"]);
    assert_eq!(named[2].1, None);
}

#[test]
fn the_snapshot_holds_only_the_index_attributes() {
    let mut start = item(Some(vector()));
    start.insert("extra".to_owned(), AttributeValue::S("x".to_owned()));
    let snapshot = vector_snapshot(&start, &[index()]);
    assert_eq!(snapshot.keys().collect::<Vec<_>>(), vec!["emb"]);
}

#[test]
fn a_transaction_reports_the_fault_with_the_transaction_text() {
    let fault = DynamoDbError::ValidationException(STORED_VECTOR_SCHEMA_VIOLATION.to_owned());
    let reason = CancellationReason::update_validation_error(&fault);
    assert_eq!(reason.code, "ValidationError");
    assert_eq!(
        reason.message.as_deref(),
        Some("One or more parameter values were invalid")
    );
    let other = DynamoDbError::ValidationException("another fault".to_owned());
    let reason = CancellationReason::update_validation_error(&other);
    assert_eq!(reason.message.as_deref(), Some("another fault"));
}

#[test]
fn a_value_placeholder_assigned_to_the_vector_attribute_is_checked_whatever_the_item_holds() {
    for stored in not_vectors() {
        let maps = ExpressionMaps::new(
            HashMap::from([("e".to_owned(), "emb".to_owned())]),
            HashMap::from([
                ("s".to_owned(), stored.clone()),
                ("o".to_owned(), AttributeValue::S("x".to_owned())),
            ]),
        );
        for expression in [
            "SET emb = :s",
            "SET #e = :s, extra = :o",
            "SET extra = :o, emb = :s",
        ] {
            let actions = parse_update(&tokenize(expression).expect("tokens")).expect("parse");
            let err = validate_vector_literal_operands(&actions, &maps, &[index()])
                .expect_err("a value that is not a vector");
            let expected = super::super::vector_item::validate_vector_attribute(&stored, &index())
                .expect_err("not a vector");
            assert_eq!(err.to_string(), expected.to_string(), "{expression}");
        }
    }
}

#[test]
fn only_a_value_placeholder_for_the_vector_attribute_is_checked() {
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([
            ("s".to_owned(), AttributeValue::S("x".to_owned())),
            ("v".to_owned(), vector()),
        ]),
    );
    for expression in [
        "SET emb = :v",
        "SET extra = :s",
        "SET emb[0] = :s",
        "SET emb = if_not_exists(emb, :s)",
        "SET emb = extra",
        "REMOVE emb",
    ] {
        let actions = parse_update(&tokenize(expression).expect("tokens")).expect("parse");
        validate_vector_literal_operands(&actions, &maps, &[index()]).expect(expression);
    }
    let actions = parse_update(&tokenize("SET emb = :s").expect("tokens")).expect("parse");
    validate_vector_literal_operands(&actions, &maps, &[]).expect("no index");
}

#[test]
fn the_first_index_is_reported_whatever_the_order_of_the_actions() {
    let first = VectorIndexKeyInfo {
        index_name: "vaa".to_owned(),
        dimensions: 2,
        vector_attribute_name: "fmb".to_owned(),
        ..index()
    };
    let indexes = [first, index()];
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([
            ("s".to_owned(), AttributeValue::S("x".to_owned())),
            ("short".to_owned(), AttributeValue::L(vec![n("1"), n("2")])),
        ]),
    );
    for expression in ["SET emb = :short, fmb = :s", "SET fmb = :s, emb = :short"] {
        let actions = parse_update(&tokenize(expression).expect("tokens")).expect("parse");
        let err = validate_vector_literal_operands(&actions, &maps, &indexes)
            .expect_err("two values that are not vectors");
        assert_eq!(
            err.message(),
            "One or more parameter values were invalid. Invalid type for parameter fmb, \
             Expected: 32-bit floating point number list IndexName: vaa",
            "{expression}"
        );
    }
}
