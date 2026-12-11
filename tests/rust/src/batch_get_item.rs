// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! BatchGetItem integration tests — expands coverage beyond the basic tests in get_item.rs.

use crate::test_base::*;
use aws_sdk_dynamodb::types::KeysAndAttributes;
use std::collections::HashMap;

#[tokio::test]
async fn batch_get_single_item() {
    let c = client();
    let t = tables().await;
    let table = &t.simple_key_string;
    let item = create_item(table);
    c.put_item()
        .table_name(table)
        .set_item(Some(item.clone()))
        .send()
        .await
        .unwrap();

    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .keys(get_key(table, &item))
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let items = resp.responses().unwrap().get(table).unwrap();
    assert_eq!(items.len(), 1);
}

#[tokio::test]
async fn batch_get_with_projection() {
    let c = client();
    let t = tables().await;
    let table = &t.simple_key_string;
    let mut item = create_item(table);
    item.insert("visible".into(), s("yes"));
    item.insert("hidden".into(), s("no"));
    c.put_item()
        .table_name(table)
        .set_item(Some(item.clone()))
        .send()
        .await
        .unwrap();

    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .keys(get_key(table, &item))
                .projection_expression("visible")
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let items = resp.responses().unwrap().get(table).unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].contains_key("visible"));
    assert!(!items[0].contains_key("hidden"));
}

#[tokio::test]
async fn batch_get_non_existent_keys() {
    let c = client();
    let t = tables().await;
    let table = &t.simple_key_string;
    let keys: Vec<HashMap<String, aws_sdk_dynamodb::types::AttributeValue>> = (0..3)
        .map(|_| {
            let item = create_item(table);
            get_key(table, &item)
        })
        .collect();

    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .set_keys(Some(keys))
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let items = resp.responses().unwrap().get(table).unwrap();
    assert!(items.is_empty());
}

#[tokio::test]
async fn batch_get_mix_existing_and_missing() {
    let c = client();
    let t = tables().await;
    let table = &t.simple_key_string;

    let existing = create_item(table);
    c.put_item()
        .table_name(table)
        .set_item(Some(existing.clone()))
        .send()
        .await
        .unwrap();
    let missing = create_item(table);

    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .keys(get_key(table, &existing))
                .keys(get_key(table, &missing))
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let items = resp.responses().unwrap().get(table).unwrap();
    assert_eq!(items.len(), 1);
}

#[tokio::test]
async fn batch_get_composite_key_table() {
    let c = client();
    let t = tables().await;
    let table = &t.comp_key_string_number;
    let items: Vec<_> = (0..3).map(|_| create_item(table)).collect();
    for item in &items {
        c.put_item()
            .table_name(table)
            .set_item(Some(item.clone()))
            .send()
            .await
            .unwrap();
    }

    let keys: Vec<_> = items.iter().map(|item| get_key(table, item)).collect();
    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .set_keys(Some(keys))
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let result_items = resp.responses().unwrap().get(table).unwrap();
    assert_eq!(result_items.len(), 3);
}

#[tokio::test]
async fn batch_get_consistent_read() {
    let c = client();
    let t = tables().await;
    let table = &t.simple_key_string;
    let item = create_item(table);
    c.put_item()
        .table_name(table)
        .set_item(Some(item.clone()))
        .send()
        .await
        .unwrap();

    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .keys(get_key(table, &item))
                .consistent_read(true)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let items = resp.responses().unwrap().get(table).unwrap();
    assert_eq!(items.len(), 1);
}

#[tokio::test]
async fn batch_get_non_existent_table() {
    let c = client();
    let key: HashMap<String, aws_sdk_dynamodb::types::AttributeValue> =
        [(HASH_KEY_S.into(), s("k"))].into();

    let err = c
        .batch_get_item()
        .request_items(
            "NonExistentTable_bg",
            KeysAndAttributes::builder().keys(key).build().unwrap(),
        )
        .send()
        .await
        .unwrap_err();

    assert_eq!(err_code(&err), Some("ResourceNotFoundException"));
}

#[tokio::test]
async fn batch_get_expression_attribute_names() {
    let c = client();
    let t = tables().await;
    let table = &t.simple_key_string;
    let mut item = create_item(table);
    item.insert("status".into(), s("active"));
    item.insert("count".into(), n(42));
    c.put_item()
        .table_name(table)
        .set_item(Some(item.clone()))
        .send()
        .await
        .unwrap();

    let resp = c
        .batch_get_item()
        .request_items(
            table,
            KeysAndAttributes::builder()
                .keys(get_key(table, &item))
                .projection_expression("#s, #c")
                .expression_attribute_names("#s", "status")
                .expression_attribute_names("#c", "count")
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();

    let items = resp.responses().unwrap().get(table).unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].contains_key("status"));
    assert!(items[0].contains_key("count"));
    assert!(!items[0].contains_key("str"));
}

// ========== ATTRIBUTESTOGET NAMES AN ATTRIBUTE TWICE (issue #1852) ==========

const DUPLICATE_ATTRIBUTE_TEXT: &str =
    "One or more parameter values were invalid: Duplicate value in attribute name: a";

/// `KeysAndAttributes` for one table: its own key and the listed names.
fn keys_with_attributes(table: &str, names: &[&str]) -> KeysAndAttributes {
    let item = create_item(table);
    let mut b = KeysAndAttributes::builder().keys(get_key(table, &item));
    for name in names {
        b = b.attributes_to_get(*name);
    }
    b.build().unwrap()
}

#[tokio::test]
async fn batch_get_attributes_to_get_repeated_name_rejected() {
    let c = client();
    let t = tables().await;
    // Two tables, each repeating a different name. DynamoDB reports either
    // table at random from call to call; ExtendDB reports the table that
    // comes first in name order, which is one of DynamoDB's answers.
    let (first, second) = if t.comp_key_string_number < t.simple_key_string {
        (&t.comp_key_string_number, &t.simple_key_string)
    } else {
        (&t.simple_key_string, &t.comp_key_string_number)
    };
    for _ in 0..10 {
        let err = c
            .batch_get_item()
            .request_items(first, keys_with_attributes(first, &["a", "a"]))
            .request_items(second, keys_with_attributes(second, &["b", "b"]))
            .send()
            .await
            .expect_err("a repeated AttributesToGet name must be refused");
        assert_eq!(
            err_code(&err),
            Some("ValidationException"),
            "{}",
            err_msg(&err)
        );
        assert_eq!(err_msg(&err), DUPLICATE_ATTRIBUTE_TEXT);
    }
}

#[tokio::test]
async fn batch_get_attributes_to_get_distinct_names_accepted() {
    let c = client();
    let t = tables().await;
    let first = &t.simple_key_string;
    let second = &t.comp_key_string_number;
    c.batch_get_item()
        .request_items(first, keys_with_attributes(first, &["a", "b"]))
        .request_items(second, keys_with_attributes(second, &["a", "b"]))
        .send()
        .await
        .expect("distinct AttributesToGet names are served");
}

/// A BatchGetItem of `table` with `items`, and the error message it answers.
async fn batch_get_attributes_to_get_answer(table: &str, items: KeysAndAttributes) -> String {
    let err = client()
        .batch_get_item()
        .request_items(table, items)
        .send()
        .await
        .expect_err("the request must be refused");
    assert_eq!(
        err_code(&err),
        Some("ValidationException"),
        "{}",
        err_msg(&err)
    );
    err_msg(&err)
}

#[tokio::test]
async fn batch_get_attributes_to_get_repeated_name_is_reported_ahead_of_other_table_checks() {
    let t = tables().await;
    let table = &t.simple_key_string;
    // ExpressionAttributeNames with no ProjectionExpression in the same table.
    let item = create_item(table);
    let names = KeysAndAttributes::builder()
        .keys(get_key(table, &item))
        .expression_attribute_names("#x", "x")
        .attributes_to_get("a")
        .attributes_to_get("a")
        .build()
        .unwrap();
    assert_eq!(
        batch_get_attributes_to_get_answer(table, names).await,
        DUPLICATE_ATTRIBUTE_TEXT,
        "ExpressionAttributeNames"
    );
    let item = create_item(table);
    let empty_map = KeysAndAttributes::builder()
        .keys(get_key(table, &item))
        .set_expression_attribute_names(Some(HashMap::new()))
        .attributes_to_get("a")
        .attributes_to_get("a")
        .build()
        .unwrap();
    assert_eq!(
        batch_get_attributes_to_get_answer(table, empty_map).await,
        DUPLICATE_ATTRIBUTE_TEXT,
        "empty ExpressionAttributeNames"
    );
    let item = create_item(table);
    let good_list = KeysAndAttributes::builder()
        .keys(get_key(table, &item))
        .set_expression_attribute_names(Some(HashMap::new()))
        .attributes_to_get("a")
        .attributes_to_get("b")
        .build()
        .unwrap();
    assert_eq!(
        batch_get_attributes_to_get_answer(table, good_list).await,
        "ExpressionAttributeNames must not be empty",
        "empty ExpressionAttributeNames beside a good list"
    );
    let missing = "no_such_table_for_atg_batch";
    let item = create_item(table);
    let missing_items = KeysAndAttributes::builder()
        .keys(get_key(table, &item))
        .attributes_to_get("a")
        .attributes_to_get("a")
        .build()
        .unwrap();
    assert_eq!(
        batch_get_attributes_to_get_answer(missing, missing_items).await,
        DUPLICATE_ATTRIBUTE_TEXT,
        "table that does not exist"
    );
}

#[tokio::test]
async fn batch_get_attributes_to_get_first_bad_name_in_list_order_is_reported() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let large = "m".repeat(65_536);
    let rows: [(&[&str], &str); 3] = [
        (&["a", "", "a"], "Empty attribute name"),
        (
            &[large.as_str(), "a", "a"],
            "Attribute name is too large, must be less than 65536 bytes",
        ),
        (&["a", "a", ""], DUPLICATE_ATTRIBUTE_TEXT),
    ];
    for (names, text) in rows {
        assert_eq!(
            batch_get_attributes_to_get_answer(table, keys_with_attributes(table, names)).await,
            text,
            "{}",
            names.len()
        );
    }
}
