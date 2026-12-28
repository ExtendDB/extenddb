// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Rows measured on DynamoDB in us-east-1 on 2026-12-28, each sent twice.

use serde_json::json;

use crate::types::{BatchGetItemInput, GetItemInput, PutItemInput, QueryInput, ScanInput};

const NULL: &str = "The supplied Item contains a null AttributeValue";

fn put(item: serde_json::Value) -> Result<PutItemInput, String> {
    serde_json::from_value(json!({"TableName": "t", "Item": item})).map_err(|e| e.to_string())
}

#[test]
fn a_null_item_member_is_named() {
    let err = put(json!({"pk": {"S": "k"}, "a": null})).unwrap_err();
    assert_eq!(err, format!("{NULL}: a is null"));
}

#[test]
fn the_first_null_in_hash_map_order_is_named() {
    let err = put(json!({"pk": {"S": "k"}, "a": null, "p": null})).unwrap_err();
    assert_eq!(err, format!("{NULL}: p is null"));
}

#[test]
fn a_null_ahead_of_an_empty_set_in_hash_map_order_is_named() {
    let err = put(json!({"pk": {"S": "k"}, "a": null, "b": {"SS": []}})).unwrap_err();
    assert_eq!(err, format!("{NULL}: a is null"));
}

#[test]
fn a_value_of_the_wrong_json_type_comes_ahead_of_a_null() {
    let err = put(json!({"pk": {"S": "k"}, "a": null, "b": {"S": 1}})).unwrap_err();
    assert_eq!(err, "S value must be a string");
}

#[test]
fn an_item_without_a_null_reads_as_before() {
    let input = put(json!({"pk": {"S": "k"}, "a": {"N": "1"}})).unwrap();
    assert_eq!(input.item.len(), 2);
}

#[test]
fn a_null_key_of_each_reader_is_named() {
    let key = json!({"pk": null});
    let get = serde_json::from_value::<GetItemInput>(json!({"TableName": "t", "Key": key}));
    assert_eq!(get.unwrap_err().to_string(), format!("{NULL}: pk is null"));
    let batch = serde_json::from_value::<BatchGetItemInput>(
        json!({"RequestItems": {"t": {"Keys": [{"pk": {"S": "k"}}, {"pk": null}]}}}),
    );
    assert_eq!(
        batch.unwrap_err().to_string(),
        format!("{NULL}: pk is null")
    );
}

#[test]
fn a_null_expression_value_is_refused_with_its_placeholder() {
    let err = serde_json::from_value::<PutItemInput>(json!({
        "TableName": "t", "Item": {"pk": {"S": "k"}},
        "ConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": null}
    }))
    .unwrap_err();
    assert_eq!(
        err.to_string(),
        format!("ExpressionAttributeValues contains invalid value: {NULL} for key :v")
    );
}

#[test]
fn a_null_attributes_to_get_element_reads_as_an_empty_name() {
    let get = serde_json::from_value::<GetItemInput>(
        json!({"TableName": "t", "Key": {"pk": {"S": "k"}}, "AttributesToGet": ["a", null]}),
    )
    .unwrap();
    assert_eq!(
        get.attributes_to_get,
        Some(vec!["a".to_owned(), String::new()])
    );
    let scan =
        serde_json::from_value::<ScanInput>(json!({"TableName": "t", "AttributesToGet": [null]}))
            .unwrap();
    assert_eq!(scan.attributes_to_get, Some(vec![String::new()]));
}

#[test]
fn a_null_scan_index_forward_scans_forward() {
    let query = |value| {
        serde_json::from_value::<QueryInput>(json!({"TableName": "t", "ScanIndexForward": value}))
            .unwrap()
            .scan_index_forward
    };
    assert!(query(json!(null)));
    assert!(!query(json!(false)));
}

#[test]
fn a_null_start_key_member_is_refused_with_the_start_key_sentence() {
    let err = serde_json::from_value::<ScanInput>(
        json!({"TableName": "t", "ExclusiveStartKey": {"zz": null, "pk": {"S": "k"}}}),
    )
    .unwrap_err();
    assert!(super::is_null_member_refusal(&err.to_string()));
    assert!(err.to_string().ends_with(&format!("{NULL}: zz is null")));
}

#[test]
fn a_b_text_that_does_not_decode_comes_ahead_of_a_null() {
    for b in ["!!!", "YQ"] {
        let err = put(json!({"pk": {"S": "k"}, "a": null, "b": {"B": b}})).unwrap_err();
        assert!(crate::types::is_base64_refusal(&err), "{b}: {err}");
    }
}

fn start_key(key: serde_json::Value) -> String {
    serde_json::from_value::<ScanInput>(json!({"TableName": "t", "ExclusiveStartKey": key}))
        .unwrap_err()
        .to_string()
}

#[test]
fn a_start_key_names_the_first_null_in_hash_map_order() {
    assert!(start_key(json!({"a": null, "p": null})).ends_with(&format!("{NULL}: p is null")));
}

#[test]
fn a_start_key_null_comes_ahead_of_other_value_faults() {
    for other in [json!({}), json!({"S": "a", "N": "1"})] {
        let err = start_key(json!({"pk": other, "zz": null}));
        assert!(err.ends_with(&format!("{NULL}: zz is null")), "{err}");
    }
}

#[test]
fn a_start_key_shape_fault_comes_ahead_of_a_null() {
    let err = start_key(json!({"zz": null, "pk": {"S": 1}}));
    assert!(!super::is_null_member_refusal(&err), "{err}");
}
