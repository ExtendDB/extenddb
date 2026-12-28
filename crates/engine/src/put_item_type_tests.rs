// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A PutItem item with a value of the wrong JSON type (issue #1104). The
//! service reads the JSON of the whole item first, so the answer is a
//! SerializationException ahead of an empty value, a null or a set fault in
//! any attribute. Measured in us-east-1 on 2026-12-28, two sends per row.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use crate::partiql::test_context::{block_on, context};

fn put(members: &str) -> Value {
    let item: Value =
        serde_json::from_str(&format!(r#"{{"pk": {{"S": "k1"}}, {members}}}"#)).unwrap();
    json!({ "TableName": "oracle-1104-missing", "Item": item })
}

fn is_serialization(body: Value) -> bool {
    block_on(async {
        let ctx = context(None).await;
        matches!(
            crate::put_item::handle_put_item(body, &ctx).await,
            Err(DynamoDbError::SerializationException(_))
        )
    })
}

#[test]
fn wrong_json_type_is_a_serialization_exception() {
    for members in [
        r#""a": {"NS": [1]}"#,
        r#""a": {"SS": [1]}"#,
        r#""a": {"BS": [1]}"#,
        r#""a": {"L": [{}, {"S": 1}]}"#,
        r#""a": {"NS": [1]}, "b": null"#,
        r#""a": null, "b": {"SS": [1]}"#,
        r#""a": {}, "b": {"NS": [1]}"#,
        r#""a": {"NS": [1]}, "b": {}"#,
    ] {
        assert!(is_serialization(put(members)), "{members}");
    }
}

#[test]
fn batch_write_item_answers_the_same() {
    let body = json!({"RequestItems": {"oracle-1104-missing": [
        {"PutRequest": {"Item": {"pk": {"S": "k1"}, "a": {"NS": [1]}}}}]}});
    let serialization = block_on(async {
        let ctx = context(None).await;
        matches!(
            crate::batch_write_item::handle_batch_write_item(body, &ctx).await,
            Err(DynamoDbError::SerializationException(_))
        )
    });
    assert!(serialization);
}

#[test]
fn other_faults_keep_their_class() {
    for members in [
        r#""a": {"L": [{}, {}]}"#,
        r#""a": {"NS": []}"#,
        r#""a": {"SS": ["x", "x"]}"#,
    ] {
        assert!(!is_serialization(put(members)), "{members}");
    }
}
