// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The search-schema type check of a write against a vector index in its
//! resource-allocation phase.
//!
//! Measured in us-east-1 on 2026-12-18, on two tables each: a vector index
//! that `UpdateTable` added with `SearchSchema` `[yy HASH]` and `yy` S
//! answered 200 to a PutItem giving `yy` an N, NULL or SS value and to an
//! `UpdateItem` `SET yy = :n` while it reported `CREATING` with `Backfilling`
//! false. Once it reported `Backfilling` true, and once it was ACTIVE, the same
//! writes answered "One or more parameter values were invalid. Attribute 'yy'
//! type mismatch. Expected: S, Actual: N. IndexName: vix2".

use std::collections::{BTreeSet, HashMap};

use crate::error::DynamoDbError;
use crate::expression::{ExpressionMaps, apply_update_validated, parse_update, tokenize};
use crate::types::{
    AttributeDefinition, AttributeValue, Item, Projection, ProjectionType, ScalarAttributeType,
    SearchSchemaElement, SearchSchemaElementType, VectorIndexKeyInfo,
};

use super::{validate_vector_write, validate_vector_write_changed, validate_vector_write_strict};

fn index(allocating: bool) -> VectorIndexKeyInfo {
    VectorIndexKeyInfo {
        index_name: "vix2".to_owned(),
        dimensions: 3,
        vector_attribute_name: "emb2".to_owned(),
        search_schema: vec![SearchSchemaElement {
            attribute_name: "yy".to_owned(),
            element_type: SearchSchemaElementType::Hash,
        }],
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        active: false,
        allocating,
    }
}

fn defs() -> Vec<AttributeDefinition> {
    vec![
        AttributeDefinition {
            attribute_name: "pk".to_owned(),
            attribute_type: ScalarAttributeType::S,
        },
        AttributeDefinition {
            attribute_name: "yy".to_owned(),
            attribute_type: ScalarAttributeType::S,
        },
    ]
}

fn item(yy: AttributeValue) -> Item {
    let mut item = Item::new();
    item.insert("pk".to_owned(), AttributeValue::S("a".to_owned()));
    item.insert("yy".to_owned(), yy);
    item
}

fn wrong_types() -> [(AttributeValue, &'static str); 3] {
    [
        (AttributeValue::N("1".to_owned()), "N"),
        (AttributeValue::Null, "NULL"),
        (AttributeValue::SS(BTreeSet::from(["a".to_owned()])), "SS"),
    ]
}

type Check = fn(&Item, &[VectorIndexKeyInfo], &[AttributeDefinition]) -> Result<(), DynamoDbError>;

fn checks() -> [(&'static str, Check); 3] {
    [
        ("put", validate_vector_write),
        ("strict put", validate_vector_write_strict),
        ("changed", |item, indexes, defs| {
            validate_vector_write_changed(item, &Item::new(), indexes, defs)
        }),
    ]
}

fn mismatch(actual: &str) -> String {
    format!(
        "One or more parameter values were invalid. Attribute 'yy' type mismatch. \
         Expected: S, Actual: {actual}. IndexName: vix2"
    )
}

#[test]
fn an_allocating_index_does_not_check_a_search_schema_type() {
    for (name, check) in checks() {
        for (value, actual) in wrong_types() {
            assert!(
                check(&item(value), &[index(true)], &defs()).is_ok(),
                "{name} with yy {actual}"
            );
        }
    }
}

#[test]
fn an_index_past_its_allocation_checks_a_search_schema_type() {
    for (name, check) in checks() {
        for (value, actual) in wrong_types() {
            match check(&item(value), &[index(false)], &defs()) {
                Err(DynamoDbError::ValidationException(m)) => {
                    assert_eq!(m, mismatch(actual), "{name} with yy {actual}");
                }
                other => panic!("{name} with yy {actual}: expected the mismatch, got {other:?}"),
            }
        }
    }
}

/// `UpdateItem` `SET yy = :n`, through the update path every backend runs.
#[test]
fn an_update_follows_the_phase_of_the_index() {
    let tokens = tokenize("SET yy = :n").expect("tokens");
    let actions = parse_update(&tokens).expect("actions");
    let values = HashMap::from([("n".to_owned(), AttributeValue::N("1".to_owned()))]);
    let maps = ExpressionMaps::new(HashMap::new(), values);
    let mut stored = item(AttributeValue::S("t".to_owned()));
    apply_update_validated(&actions, &mut stored, &maps, &[index(true)], &defs())
        .expect("an allocating index takes the update");
    let mut stored = item(AttributeValue::S("t".to_owned()));
    let err = apply_update_validated(&actions, &mut stored, &maps, &[index(false)], &defs())
        .expect_err("an index past its allocation refuses the update");
    assert_eq!(err.to_string(), mismatch("N"));
}
