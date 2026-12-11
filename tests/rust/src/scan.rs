// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Scan integration tests.

use crate::test_base::*;

/// Create a dedicated table and seed it with items. Returns (table_name, item_count).
async fn create_and_seed(prefix: &str, count: usize) -> (String, usize) {
    let c = client();
    let table = format!("{prefix}_{}", ts());
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
    };
    c.create_table()
        .table_name(&table)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name(HASH_KEY_S)
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name(HASH_KEY_S)
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    wait_for_active(c, &table).await;

    for i in 0..count {
        let mut item = std::collections::HashMap::new();
        item.insert(HASH_KEY_S.into(), s(&format!("key_{i}")));
        item.insert("idx".into(), n(i as i64));
        item.insert("parity".into(), s(if i % 2 == 0 { "even" } else { "odd" }));
        c.put_item()
            .table_name(&table)
            .set_item(Some(item))
            .send()
            .await
            .unwrap();
    }
    (table, count)
}

#[tokio::test]
async fn scan_all_items() {
    let (table, count) = create_and_seed("ScanAll", 10).await;
    let c = client();

    let resp = c.scan().table_name(&table).send().await.unwrap();
    assert_eq!(resp.count() as usize, count);
}

#[tokio::test]
async fn scan_with_limit() {
    let (table, _) = create_and_seed("ScanLim", 10).await;
    let c = client();

    let resp = c.scan().table_name(&table).limit(3).send().await.unwrap();
    assert_eq!(resp.items().len(), 3);
    assert!(
        resp.last_evaluated_key().is_some(),
        "Should have pagination token"
    );
}

#[tokio::test]
async fn scan_pagination() {
    let (table, count) = create_and_seed("ScanPag", 7).await;
    let c = client();

    let mut total = 0;
    let mut lek = None;
    loop {
        let mut req = c.scan().table_name(&table).limit(3);
        if let Some(k) = lek {
            req = req.set_exclusive_start_key(Some(k));
        }
        let resp = req.send().await.unwrap();
        total += resp.items().len();
        lek = resp.last_evaluated_key().map(|m| m.to_owned());
        if lek.is_none() {
            break;
        }
    }
    assert_eq!(total, count);
}

#[tokio::test]
async fn scan_with_filter_expression() {
    let (table, _) = create_and_seed("ScanFilt", 10).await;
    let c = client();

    let resp = c
        .scan()
        .table_name(&table)
        .filter_expression("parity = :p")
        .expression_attribute_values(":p", s("even"))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.count(), 5);
}

#[tokio::test]
async fn scan_with_projection_expression() {
    let (table, _) = create_and_seed("ScanProj", 5).await;
    let c = client();

    let resp = c
        .scan()
        .table_name(&table)
        .projection_expression("#h, idx")
        .expression_attribute_names("#h", HASH_KEY_S)
        .send()
        .await
        .unwrap();

    for item in resp.items() {
        assert!(item.get(HASH_KEY_S).is_some());
        assert!(item.get("idx").is_some());
        assert!(
            item.get("parity").is_none(),
            "Projection should exclude 'parity'"
        );
    }
}

#[tokio::test]
async fn scan_empty_table() {
    let c = client();
    let table = format!("ScanEmpty_{}", ts());
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
    };
    c.create_table()
        .table_name(&table)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name(HASH_KEY_S)
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name(HASH_KEY_S)
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    wait_for_active(c, &table).await;

    let resp = c.scan().table_name(&table).send().await.unwrap();
    assert_eq!(resp.count(), 0);
    assert!(resp.items().is_empty());
}

#[tokio::test]
async fn scan_non_existent_table() {
    let c = client();
    let err = c
        .scan()
        .table_name("NonExistentTable_scan")
        .send()
        .await
        .unwrap_err();
    assert_eq!(err_code(&err), Some("ResourceNotFoundException"));
}

#[tokio::test]
async fn scan_consistent_read() {
    let (table, count) = create_and_seed("ScanCR", 5).await;
    let c = client();

    let resp = c
        .scan()
        .table_name(&table)
        .consistent_read(true)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.count() as usize, count);
}

#[tokio::test]
async fn scan_with_numeric_filter() {
    let (table, _) = create_and_seed("ScanNum", 20).await;
    let c = client();
    let resp = c
        .scan()
        .table_name(&table)
        .filter_expression("idx >= :min")
        .expression_attribute_values(":min", n(15))
        .send()
        .await
        .unwrap();
    // Items with idx >= 15: items 15-19
    assert_eq!(resp.count(), 5);
}

#[tokio::test]
async fn scan_with_expression_attribute_names() {
    let (table, _) = create_and_seed("ScanEAN", 10).await;
    let c = client();
    let resp = c
        .scan()
        .table_name(&table)
        .filter_expression("#p = :val")
        .expression_attribute_names("#p", "parity")
        .expression_attribute_values(":val", s("even"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.count(), 5);
}

#[tokio::test]
async fn scan_with_multiple_filters() {
    let (table, _) = create_and_seed("ScanMulti", 20).await;
    let c = client();
    let resp = c
        .scan()
        .table_name(&table)
        .filter_expression("parity = :p AND idx > :min")
        .expression_attribute_values(":p", s("even"))
        .expression_attribute_values(":min", n(10))
        .send()
        .await
        .unwrap();
    // Even items with idx > 10: items 12, 14, 16, 18
    assert_eq!(resp.count(), 4);
}

/// Scan filter `contains` over a Binary (B) attribute performs a contiguous
/// byte-substring match, matching DynamoDB. Regression for the previously
/// missing (B, B) arm which returned no matches for any binary operand.
#[tokio::test]
async fn scan_filter_contains_binary() {
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
    };
    let c = client();
    let table = format!("ScanBinContains_{}", ts());
    c.create_table()
        .table_name(&table)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name(HASH_KEY_S)
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name(HASH_KEY_S)
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    wait_for_active(c, &table).await;

    // i1 = b"hello", i2 = b"world"
    for (k, v) in [("i1", "hello"), ("i2", "world")] {
        let mut item = std::collections::HashMap::new();
        item.insert(HASH_KEY_S.into(), s(k));
        item.insert("blob".into(), b(v));
        c.put_item()
            .table_name(&table)
            .set_item(Some(item))
            .send()
            .await
            .unwrap();
    }

    // contains(blob, b"ell") -> only i1 ("hello" contains "ell")
    let resp = c
        .scan()
        .table_name(&table)
        .filter_expression("contains(#b, :sub)")
        .expression_attribute_names("#b", "blob")
        .expression_attribute_values(":sub", b("ell"))
        .send()
        .await
        .unwrap();
    let keys: Vec<&str> = resp
        .items()
        .iter()
        .map(|i| i.get(HASH_KEY_S).unwrap().as_s().unwrap().as_str())
        .collect();
    assert_eq!(keys, vec!["i1"], "CONTAINS b\"ell\" should match only i1");

    // NOT_CONTAINS(blob, b"ell") -> only i2
    let resp = c
        .scan()
        .table_name(&table)
        .filter_expression("NOT contains(#b, :sub)")
        .expression_attribute_names("#b", "blob")
        .expression_attribute_values(":sub", b("ell"))
        .send()
        .await
        .unwrap();
    let keys: Vec<&str> = resp
        .items()
        .iter()
        .map(|i| i.get(HASH_KEY_S).unwrap().as_s().unwrap().as_str())
        .collect();
    assert_eq!(
        keys,
        vec!["i2"],
        "NOT contains b\"ell\" should match only i2"
    );
}

/// Parallel scan validates that an `ExclusiveStartKey` belongs to the segment
/// being scanned: a key is accepted as the start key for its own segment and
/// rejected (ValidationException) for any other segment. Regression for the
/// previously-missing cross-segment check, which silently returned a truncated
/// or empty page instead of erroring.
#[tokio::test]
async fn parallel_scan_rejects_cross_segment_exclusive_start_key() {
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
    };
    let c = client();
    let table = format!("ScanEskSeg_{}", ts());
    c.create_table()
        .table_name(&table)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name(HASH_KEY_S)
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name(HASH_KEY_S)
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    wait_for_active(c, &table).await;

    for i in 0..20 {
        let mut item = std::collections::HashMap::new();
        item.insert(HASH_KEY_S.into(), s(&i.to_string()));
        c.put_item()
            .table_name(&table)
            .set_item(Some(item))
            .send()
            .await
            .unwrap();
    }

    const TOTAL: i32 = 4;
    // Find a segment that owns at least one item, and grab one of its keys.
    let mut owning_seg = None;
    let mut key = None;
    for seg in 0..TOTAL {
        let r = c
            .scan()
            .table_name(&table)
            .total_segments(TOTAL)
            .segment(seg)
            .send()
            .await
            .unwrap();
        if let Some(first) = r.items().first() {
            owning_seg = Some(seg);
            key = Some(first.clone());
            break;
        }
    }
    let owning_seg = owning_seg.expect("some segment must own an item");
    let key = key.unwrap();

    // Same-segment ESK is accepted.
    c.scan()
        .table_name(&table)
        .total_segments(TOTAL)
        .segment(owning_seg)
        .set_exclusive_start_key(Some(key.clone()))
        .send()
        .await
        .expect("ESK for its own segment should be accepted");

    // Cross-segment ESK is rejected with a ValidationException.
    let other_seg = (owning_seg + 1) % TOTAL;
    let err = c
        .scan()
        .table_name(&table)
        .total_segments(TOTAL)
        .segment(other_seg)
        .set_exclusive_start_key(Some(key))
        .send()
        .await
        .expect_err("ESK from a different segment must be rejected");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("Invalid ExclusiveStartKey"),
        "expected cross-segment ExclusiveStartKey rejection, got: {msg}"
    );
}

// ========== ATTRIBUTESTOGET NAMES AN ATTRIBUTE TWICE (issue #1852) ==========

#[tokio::test]
async fn scan_attributes_to_get_repeated_name_rejected() {
    let c = client();
    let t = tables().await;
    let err = c
        .scan()
        .table_name(&t.simple_key_string)
        .attributes_to_get("a")
        .attributes_to_get("a")
        .send()
        .await
        .expect_err("a repeated AttributesToGet name must be refused");
    assert_eq!(
        err_code(&err),
        Some("ValidationException"),
        "{}",
        err_msg(&err)
    );
    assert_eq!(
        err_msg(&err),
        "One or more parameter values were invalid: Duplicate value in attribute name: a"
    );
}

#[tokio::test]
async fn scan_attributes_to_get_distinct_names_accepted() {
    let c = client();
    let t = tables().await;
    c.scan()
        .table_name(&t.simple_key_string)
        .attributes_to_get("a")
        .attributes_to_get("b")
        .limit(1)
        .send()
        .await
        .expect("distinct AttributesToGet names are served");
}

const SCAN_DUPLICATE_TEXT: &str =
    "One or more parameter values were invalid: Duplicate value in attribute name: a";

/// A Scan of `table` with `AttributesToGet` `names`, changed by `shape`, and
/// the error message it answers.
async fn scan_attributes_to_get_answer(
    table: &str,
    names: &[&str],
    shape: impl FnOnce(
        aws_sdk_dynamodb::operation::scan::builders::ScanFluentBuilder,
    ) -> aws_sdk_dynamodb::operation::scan::builders::ScanFluentBuilder,
) -> String {
    let mut req = client().scan().table_name(table);
    for name in names {
        req = req.attributes_to_get(*name);
    }
    let err = shape(req)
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
async fn scan_attributes_to_get_repeated_name_is_reported_ahead_of_other_parameter_checks() {
    use aws_sdk_dynamodb::types::{ComparisonOperator, Condition, ConditionalOperator, Select};
    let t = tables().await;
    let table = &t.simple_key_string;
    let one_condition = Condition::builder()
        .comparison_operator(ComparisonOperator::Eq)
        .attribute_value_list(s("x"))
        .build()
        .unwrap();
    let rows: Vec<(&str, String)> = vec![
        (
            "ProjectionExpression",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| r.projection_expression("b"))
                .await,
        ),
        (
            "ExpressionAttributeNames without an expression",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| {
                r.expression_attribute_names("#x", "x")
            })
            .await,
        ),
        (
            "empty ExpressionAttributeNames",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| {
                r.set_expression_attribute_names(Some(std::collections::HashMap::new()))
            })
            .await,
        ),
        (
            "ExpressionAttributeValues without an expression",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| {
                r.expression_attribute_values(":v", s("x"))
            })
            .await,
        ),
        (
            "ConditionalOperator without ScanFilter",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| {
                r.conditional_operator(ConditionalOperator::And)
            })
            .await,
        ),
        (
            "ConditionalOperator with one ScanFilter condition",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| {
                r.conditional_operator(ConditionalOperator::And)
                    .scan_filter("b", one_condition)
            })
            .await,
        ),
        (
            "invalid Select",
            scan_attributes_to_get_answer(table, &["a", "a"], |r| r.select(Select::from("bad")))
                .await,
        ),
        (
            "table that does not exist",
            scan_attributes_to_get_answer("no_such_table_for_atg_scan", &["a", "a"], |r| r).await,
        ),
    ];
    for (row, msg) in rows {
        assert_eq!(msg, SCAN_DUPLICATE_TEXT, "{row}");
    }
}

#[tokio::test]
async fn scan_attributes_to_get_repeated_name_comes_after_limit_and_segment_ranges() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let limit = scan_attributes_to_get_answer(table, &["a", "a"], |r| r.limit(0)).await;
    assert!(
        limit.contains("at 'Limit' failed to satisfy constraint"),
        "{limit}"
    );
    let segments =
        scan_attributes_to_get_answer(table, &["a", "a"], |r| r.segment(0).total_segments(0)).await;
    assert_eq!(
        segments,
        "The parameter TotalSegments should be greater than or equal to 1"
    );
}

#[tokio::test]
async fn scan_attributes_to_get_good_list_keeps_the_empty_names_map_refusal() {
    let t = tables().await;
    let msg = scan_attributes_to_get_answer(&t.simple_key_string, &["a", "b"], |r| {
        r.set_expression_attribute_names(Some(std::collections::HashMap::new()))
    })
    .await;
    assert_eq!(msg, "ExpressionAttributeNames must not be empty");
}

#[tokio::test]
async fn scan_attributes_to_get_first_bad_name_in_list_order_is_reported() {
    let t = tables().await;
    let table = &t.simple_key_string;
    let large = "m".repeat(65_536);
    let rows: [(&[&str], &str); 3] = [
        (&["a", "", "a"], "Empty attribute name"),
        (
            &[large.as_str(), "a", "a"],
            "Attribute name is too large, must be less than 65536 bytes",
        ),
        (&["a", "a", ""], SCAN_DUPLICATE_TEXT),
    ];
    for (names, text) in rows {
        assert_eq!(
            scan_attributes_to_get_answer(table, names, |r| r).await,
            text,
            "{}",
            names.len()
        );
    }
}
