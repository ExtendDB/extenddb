// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! [`super::key::merge_attribute_definitions`]: the union keeps the stored
//! definitions first and in order, appends each new name once in request
//! order, and costs one set probe per definition.

use std::sync::mpsc;
use std::time::Duration;

use extenddb_core::types::{AttributeDefinition, ScalarAttributeType};

use super::key::merge_attribute_definitions;

fn def(name: &str, attribute_type: ScalarAttributeType) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type,
    }
}

#[test]
fn the_union_keeps_stored_definitions_and_appends_each_new_name_once() {
    use ScalarAttributeType::{N, S};
    let stored = [def("pk", S), def("sk", S)];
    let incoming = [def("g1", S), def("pk", N), def("g1", N), def("g2", N)];
    let merged = merge_attribute_definitions(&stored, &incoming);
    assert_eq!(
        merged,
        vec![def("pk", S), def("sk", S), def("g1", S), def("g2", N)]
    );
}

/// 200,000 stored and 200,000 incoming definitions, half of them new: a scan
/// of the merged list per incoming definition makes about 5 * 10^10 string
/// compares here.
#[test]
fn the_union_is_linear_in_the_definitions() {
    let stored: Vec<_> = (0..200_000)
        .map(|i| def(&format!("a{i:07}"), ScalarAttributeType::S))
        .collect();
    let incoming: Vec<_> = (100_000..300_000)
        .map(|i| def(&format!("a{i:07}"), ScalarAttributeType::S))
        .collect();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(merge_attribute_definitions(&stored, &incoming).len());
    });
    let len = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the union finished within 5 s");
    assert_eq!(len, 300_000);
}
