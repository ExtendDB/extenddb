// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The nesting and empty name checks of the single item writes. Measured
//! 2026-12-18, us-east-1, each request twice: 31 maps are stored, and 32 or
//! more are refused with the prefix, for a `PutItem` item, a `DeleteItem` or
//! `UpdateItem` key, and an `AttributeUpdates` value. Lists count as maps.

use super::*;

fn prefixed(text: &str) -> String {
    format!("1 validation error detected: {text}")
}

fn lists(levels: usize) -> Value {
    (0..levels).fold(json!({"S": "leaf"}), |v, _| json!({"L": [v]}))
}

fn update(body: Value) -> UpdateItemInput {
    serde_json::from_value(body).unwrap()
}

fn legacy(action: &str, value: Value) -> UpdateItemInput {
    update(json!({
        "TableName": "t",
        "Key": {"pk": {"S": "a"}},
        "AttributeUpdates": {"x": {"Action": action, "Value": value}},
    }))
}

#[test]
fn a_put_item_item_of_32_maps_or_lists_is_refused_with_the_prefix() {
    let item = |value| put(json!({"TableName": "t", "Item": {"pk": {"S": "a"}, "x": value}}));
    for nest in [deep, lists] {
        put_item_item(&item(nest(31))).unwrap();
        assert_eq!(refused(put_item_item(&item(nest(32)))), prefixed(NESTING));
    }
}

#[test]
fn a_delete_item_key_of_32_maps_or_lists_is_refused_with_the_prefix() {
    let key = |value| delete(json!({"TableName": "t", "Key": {"pk": value}}));
    for nest in [deep, lists] {
        delete_item_key(&key(nest(31))).unwrap();
        assert_eq!(refused(delete_item_key(&key(nest(32)))), prefixed(NESTING));
    }
}

#[test]
fn an_update_item_key_of_32_maps_or_lists_is_refused_with_the_prefix() {
    let key = |value| update(json!({"TableName": "t", "Key": {"pk": value}}));
    for nest in [deep, lists] {
        update_item_key(&key(nest(31))).unwrap();
        assert_eq!(refused(update_item_key(&key(nest(32)))), prefixed(NESTING));
    }
}

#[test]
fn an_empty_key_name_comes_before_the_key_nesting() {
    for levels in [1, 31, 33] {
        let body = json!({"TableName": "t", "Key": {"pk": {"S": "a"}, "": deep(levels)}});
        let empty = prefixed("Empty attribute name");
        assert_eq!(refused(delete_item_key(&delete(body.clone()))), empty);
        assert_eq!(refused(update_item_key(&update(body))), empty);
    }
}

#[test]
fn an_attribute_updates_value_of_32_maps_fails_the_item_nesting_check_only() {
    for nest in [deep, lists] {
        attribute_updates_nesting(&legacy("PUT", nest(31))).unwrap();
        assert_eq!(
            refused(attribute_updates_nesting(&legacy("PUT", nest(32)))),
            prefixed(NESTING)
        );
        attribute_updates_wrappers(&legacy("PUT", nest(32))).unwrap();
    }
}

#[test]
fn an_attribute_updates_value_of_33_maps_fails_before_the_action_check() {
    for action in ["PUT", "ADD", "DELETE"] {
        attribute_updates_wrappers(&legacy(action, deep(32))).unwrap();
        assert_eq!(
            refused(attribute_updates_wrappers(&legacy(action, deep(33)))),
            prefixed(NESTING)
        );
    }
}
