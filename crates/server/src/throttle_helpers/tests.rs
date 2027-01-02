// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the per partition throttling key.

use super::*;
use extenddb_core::types::{AttributeDefinition, KeySchemaElement, KeyType};
use serde_json::json;

use KeyType::{Hash, Range};
use ScalarAttributeType::{N, S};

fn table(keys: &[(&str, KeyType, ScalarAttributeType)]) -> TableKeyInfo {
    TableKeyInfo {
        key_schema: keys
            .iter()
            .map(|(name, key_type, _)| KeySchemaElement {
                attribute_name: (*name).to_owned(),
                key_type: *key_type,
            })
            .collect(),
        attribute_definitions: keys
            .iter()
            .map(|(name, _, attribute_type)| AttributeDefinition {
                attribute_name: (*name).to_owned(),
                attribute_type: *attribute_type,
            })
            .collect(),
        ..Default::default()
    }
}

#[test]
fn the_throttling_key_is_the_partition_key_named_by_the_key_schema() {
    let pk = table(&[("pk", Hash, S)]);
    let put = json!({"TableName": "t", "Item": {
        "a": {"S": "a0"},
        "data": {"M": {}},
        "pk": {"S": "user-1"},
    }});
    assert_eq!(
        extract_partition_value(&put, "PutItem", Some(&pk)),
        Some("user-1".to_owned())
    );

    let composite = table(&[("zpk", Hash, S), ("ask", Range, S)]);
    let get = json!({"TableName": "t", "Key": {"ask": {"S": "k0"}, "zpk": {"S": "z0"}}});
    for operation in ["GetItem", "DeleteItem", "UpdateItem"] {
        assert_eq!(
            extract_partition_value(&get, operation, Some(&composite)),
            Some("z0".to_owned()),
            "{operation}"
        );
    }
}

#[test]
fn spellings_of_one_number_share_a_partition() {
    let n = table(&[("pk", Hash, N)]);
    for spelling in ["11", "11.0", "011.00", "11E0"] {
        let get = json!({"TableName": "t", "Key": {"pk": {"N": spelling}}});
        assert_eq!(
            extract_partition_value(&get, "GetItem", Some(&n)),
            Some("11".to_owned()),
            "{spelling}"
        );
    }
}

#[test]
fn no_throttling_key_without_the_table_or_the_attribute() {
    let pk = table(&[("pk", Hash, S)]);
    let get = json!({"TableName": "t", "Key": {"pk": {"S": "v"}}});
    assert_eq!(extract_partition_value(&get, "GetItem", None), None);
    let other = json!({"TableName": "t", "Key": {"a": {"S": "v"}}});
    assert_eq!(extract_partition_value(&other, "GetItem", Some(&pk)), None);
    for operation in ["Query", "Scan", "BatchGetItem", "TransactWriteItems"] {
        assert_eq!(
            extract_partition_value(&get, operation, Some(&pk)),
            None,
            "{operation}"
        );
    }
}

#[test]
fn no_throttling_key_when_the_key_does_not_match_the_schema() {
    let composite = table(&[("pk", Hash, S), ("sk", Range, S)]);
    let refused = [
        (
            "PutItem",
            "Item",
            json!({"pk": {"N": "7"}, "sk": {"S": "a"}}),
        ),
        (
            "PutItem",
            "Item",
            json!({"pk": {"S": "7"}, "sk": {"N": "1"}}),
        ),
        ("PutItem", "Item", json!({"pk": {"S": "7"}})),
        (
            "UpdateItem",
            "Key",
            json!({"pk": {"B": "Nw=="}, "sk": {"S": "a"}}),
        ),
        (
            "DeleteItem",
            "Key",
            json!({"pk": {"S": "7"}, "sk": {"S": "a"}, "x": {"S": "1"}}),
        ),
        ("GetItem", "Key", json!({"pk": {"S": "7"}})),
        (
            "GetItem",
            "Key",
            json!({"pk": {"S": "7", "N": "7"}, "sk": {"S": "a"}}),
        ),
    ];
    for (operation, member, value) in refused {
        let input = json!({"TableName": "t", member: value});
        assert_eq!(
            extract_partition_value(&input, operation, Some(&composite)),
            None,
            "{operation} {input}"
        );
    }
}
