// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An arithmetic value written to a secondary index key, and which index the
//! service names when several keys are wrong (measured in us-east-1 on
//! 2026-12-18, each request twice).

use std::collections::HashMap;

use super::{
    IndexKeyDialect, IndexKeyRef, validate_index_key_literal_operands,
    validate_index_key_literal_operands_as,
};
use crate::expression::{ArithOp, Expr, ExpressionMaps, PathElement, UpdateAction};
use crate::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
};

fn def(name: &str, t: ScalarAttributeType) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: t,
    }
}

fn hash(name: &str) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type: KeyType::Hash,
    }
}

fn set(attr: &str, value: Expr) -> UpdateAction {
    UpdateAction::Set {
        path: vec![PathElement::Attribute(attr.to_owned())],
        value,
    }
}

fn sum() -> Expr {
    Expr::Arithmetic {
        left: Box::new(Expr::Placeholder(":n".to_owned())),
        op: ArithOp::Add,
        right: Box::new(Expr::Placeholder(":n".to_owned())),
    }
}

fn number() -> Expr {
    Expr::Placeholder(":n".to_owned())
}

fn maps() -> ExpressionMaps {
    let values = HashMap::from([
        (":n".to_owned(), AttributeValue::N("1".to_owned())),
        (":s".to_owned(), AttributeValue::S("x".to_owned())),
    ]);
    ExpressionMaps::new(HashMap::new(), values)
}

fn run(actions: &[UpdateAction], dialect: IndexKeyDialect) -> String {
    // `gsi_b` on the string attribute `sa`, `gsi_c` on the binary attribute
    // `bb`, `gsi_a` on the number attribute `na`, created in that order.
    let schemas = [
        ("gsi_b", [hash("sa")]),
        ("gsi_c", [hash("bb")]),
        ("gsi_a", [hash("na")]),
    ];
    let indexes: Vec<IndexKeyRef<'_>> = schemas
        .iter()
        .map(|(index_name, key_schema)| IndexKeyRef {
            index_name,
            key_schema,
        })
        .collect();
    let defs = [
        def("sa", ScalarAttributeType::S),
        def("bb", ScalarAttributeType::B),
        def("na", ScalarAttributeType::N),
    ];
    validate_index_key_literal_operands_as(actions, &indexes, &defs, &maps(), dialect)
        .unwrap_err()
        .to_string()
}

const HEAD: &str = "One or more parameter values were invalid: Type mismatch for Index Key";

#[test]
fn arithmetic_on_a_string_key_names_the_types_of_each_api() {
    for (dialect, types) in [
        (IndexKeyDialect::UpdateExpression, "{N,HD,DOUBLE,FLOAT}"),
        (
            IndexKeyDialect::ExecuteStatement,
            "{HD, N, FLOAT, DOUBLE, INT}",
        ),
        (
            IndexKeyDialect::PartiqlWrite,
            "{HD, DECIMAL, N, FLOAT, DOUBLE, INT}",
        ),
    ] {
        assert_eq!(
            run(&[set("sa", sum())], dialect),
            format!("{HEAD} sa Expected: S Actual: {types} IndexName: gsi_b")
        );
    }
}

#[test]
fn an_update_expression_reports_the_first_index_in_name_order() {
    for actions in [
        vec![set("sa", sum()), set("bb", number())],
        vec![set("bb", number()), set("sa", sum())],
    ] {
        let message = run(&actions, IndexKeyDialect::UpdateExpression);
        assert!(message.ends_with("IndexName: gsi_b"), "{message}");
    }
    let message = run(
        &[
            set("sa", sum()),
            set("na", Expr::Placeholder(":s".to_owned())),
        ],
        IndexKeyDialect::UpdateExpression,
    );
    assert!(
        message.ends_with("Index Key na Expected: N Actual: S IndexName: gsi_a"),
        "{message}"
    );
}

#[test]
fn a_partiql_statement_keeps_its_actions_in_the_order_written() {
    // The service walks the indexes of a PartiQL statement in an order that
    // is a function of their names (measured 2026-12-18); this is the order
    // the engine had before.
    for dialect in [
        IndexKeyDialect::ExecuteStatement,
        IndexKeyDialect::PartiqlWrite,
    ] {
        let message = run(&[set("bb", number()), set("sa", sum())], dialect);
        assert!(message.contains("Index Key bb "), "{message}");
    }
}

#[test]
fn a_number_key_takes_arithmetic() {
    let defs = [def("na", ScalarAttributeType::N)];
    let key_schema = [hash("na")];
    let indexes = [IndexKeyRef {
        index_name: "gsi_a",
        key_schema: &key_schema,
    }];
    assert!(
        validate_index_key_literal_operands(&[set("na", sum())], &indexes, &defs, &maps()).is_ok()
    );
}

#[test]
fn the_hash_key_of_an_index_is_reported_before_its_range_key() {
    let key_schema = [
        hash("sa"),
        KeySchemaElement {
            attribute_name: "bb".to_owned(),
            key_type: KeyType::Range,
        },
    ];
    let indexes = [IndexKeyRef {
        index_name: "gsi_x",
        key_schema: &key_schema,
    }];
    let defs = [
        def("sa", ScalarAttributeType::S),
        def("bb", ScalarAttributeType::B),
    ];
    let err = validate_index_key_literal_operands(
        &[set("bb", number()), set("sa", sum())],
        &indexes,
        &defs,
        &maps(),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("Index Key sa Expected: S"),
        "{err}"
    );
}
