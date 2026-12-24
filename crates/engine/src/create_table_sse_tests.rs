// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! CreateTable and UpdateTable refuse an `SSESpecification` member whose
//! value is an object or an array, as DynamoDB does: CreateTable creates no
//! table and UpdateTable changes nothing (#2076).

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_storage_sqlite::SqliteEngine;
use serde_json::{Value, json};

use super::handle_create_table;

const RAW: &str = "$serde_json::private::RawValue";
const OBJECT: &str = "Start of structure or map found where not expected";

/// A CreateTable body with `sse` as its `SSESpecification` text.
fn body(name: &str, sse: &str) -> Value {
    let text = format!(
        r#"{{"TableName":"{name}","AttributeDefinitions":[{{"AttributeName":"pk","AttributeType":"S"}}],"KeySchema":[{{"AttributeName":"pk","KeyType":"HASH"}}],"BillingMode":"PAY_PER_REQUEST","SSESpecification":{sse}}}"#
    );
    extenddb_core::plain_json::from_str(&text).unwrap()
}

/// Measured on DynamoDB, us-east-1, 2026-12-13, twice each
/// (live/r2/sse-live.jsonl, N10 and N4, the two shapes the first fix stored,
/// and N1 and N3): `SerializationException`, with the message for an object
/// and no message for an array.
#[tokio::test]
async fn an_object_or_array_member_value_is_refused_and_no_table_is_made() {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    let ctx = crate::test_context::context_on(Arc::new(storage), account);
    let rows = [
        (
            format!(r#"{{"Enabled":true,"KMSMasterKeyId":{{"{RAW}":"x"}}}}"#),
            OBJECT,
        ),
        (format!(r#"{{"Enabled":[{{"{RAW}":"x"}}]}}"#), ""),
        (r#"{"Enabled":{"a":1}}"#.to_owned(), OBJECT),
        (r#"{"Enabled":[1]}"#.to_owned(), ""),
        (r#"{"Enabled":true,"SSEType":["x"]}"#.to_owned(), ""),
    ];
    for (n, (sse, message)) in rows.iter().enumerate() {
        match handle_create_table(body(&format!("refused-{n}"), sse), &ctx).await {
            Err(DynamoDbError::SerializationException(m)) => assert_eq!(&m, message, "{sse}"),
            other => panic!("{sse}: {other:?}"),
        }
    }
    let listed = ctx
        .storage
        .list_tables(account, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(listed.table_names.is_empty(), "{:?}", listed.table_names);
    // A scalar member value is not refused here.
    handle_create_table(body("kept", r#"{"Enabled":true,"SSEType":"KMS"}"#), &ctx)
        .await
        .unwrap();
}

/// UpdateTable refuses the same member values, before it reads the rest of
/// the request, and changes nothing. Measured on DynamoDB, us-east-1,
/// 2026-12-15, twice each (live/r4/live.jsonl, U1 to U7), against a table
/// with deletion protection on: `SerializationException`, with the message
/// for an object and no message for an array, whether
/// `DeletionProtectionEnabled: false` is beside it or not, and the table
/// keeps its deletion protection.
#[tokio::test]
async fn update_table_refuses_an_object_or_array_member_value_and_changes_nothing() {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    let ctx = crate::test_context::context_on(Arc::new(storage), account);
    let mut create = body("protected", "{}");
    create["DeletionProtectionEnabled"] = json!(true);
    handle_create_table(create, &ctx).await.unwrap();
    let rows = [
        (
            format!(r#"{{"Enabled":true,"KMSMasterKeyId":{{"{RAW}":"x"}}}}"#),
            OBJECT,
        ),
        (format!(r#"{{"Enabled":[{{"{RAW}":"x"}}]}}"#), ""),
        (r#"{"Enabled":{"a":1}}"#.to_owned(), OBJECT),
        (r#"{"Enabled":[1]}"#.to_owned(), ""),
    ];
    for (sse, message) in &rows {
        for beside in ["", r#""DeletionProtectionEnabled":false,"#] {
            let text = format!(r#"{{"TableName":"protected",{beside}"SSESpecification":{sse}}}"#);
            let update = extenddb_core::plain_json::from_str(&text).unwrap();
            match crate::handle_update_table(update, &ctx).await {
                Err(DynamoDbError::SerializationException(m)) => assert_eq!(&m, message, "{text}"),
                other => panic!("{text}: {other:?}"),
            }
        }
    }
    let table = crate::handle_describe_table(json!({"TableName": "protected"}), &ctx)
        .await
        .unwrap();
    assert_eq!(table["Table"]["DeletionProtectionEnabled"], json!(true));
}

/// The member values above, in an `SSESpecification` with the message each
/// gets.
fn refused_values() -> [(String, &'static str); 4] {
    [
        (
            format!(r#"{{"Enabled":true,"KMSMasterKeyId":{{"{RAW}":"x"}}}}"#),
            OBJECT,
        ),
        (format!(r#"{{"Enabled":[{{"{RAW}":"x"}}]}}"#), ""),
        (r#"{"Enabled":{"a":1}}"#.to_owned(), OBJECT),
        (r#"{"Enabled":[1]}"#.to_owned(), ""),
    ]
}

/// The faults the service answers after the refused member value: a
/// `BillingMode` outside its set, a `StreamSpecification` without
/// `StreamEnabled` and a `TableThroughputMode` outside its set.
const SECOND_FAULTS: [&str; 3] = [
    r#""BillingMode":"NOPE","#,
    r#""BillingMode":"PAY_PER_REQUEST","StreamSpecification":{"StreamViewType":"NEW_IMAGE"},"#,
    r#""BillingMode":"PAY_PER_REQUEST","TableThroughputMode":"NOPE","#,
];

/// The refusal comes before the other checks of the request. Measured on
/// DynamoDB, us-east-1, 2026-12-15, twice each (live/r5/live.jsonl, C-bm,
/// C-st, C-tm and C-nt rows): `SerializationException` with the message for
/// an object and no message for an array, beside a `BillingMode` or
/// `TableThroughputMode` outside its set, beside a `StreamSpecification`
/// without `StreamEnabled`, and with no `TableName`.
#[tokio::test]
async fn create_table_refuses_the_member_value_before_the_other_checks() {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    let ctx = crate::test_context::context_on(Arc::new(storage), account);
    let definition = r#""AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]"#;
    for (sse, message) in &refused_values() {
        let mut texts: Vec<String> = SECOND_FAULTS
            .iter()
            .map(|fault| {
                format!(r#"{{"TableName":"ordered",{definition},{fault}"SSESpecification":{sse}}}"#)
            })
            .collect();
        texts.push(format!(
            r#"{{{definition},"BillingMode":"PAY_PER_REQUEST","SSESpecification":{sse}}}"#
        ));
        for text in texts {
            let create = extenddb_core::plain_json::from_str(&text).unwrap();
            match handle_create_table(create, &ctx).await {
                Err(DynamoDbError::SerializationException(m)) => assert_eq!(&m, message, "{text}"),
                other => panic!("{text}: {other:?}"),
            }
        }
    }
    let listed = ctx
        .storage
        .list_tables(account, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(listed.table_names.is_empty(), "{:?}", listed.table_names);
}

/// UpdateTable refuses the member value before the other checks too.
/// Measured on DynamoDB, us-east-1, 2026-12-15, twice each
/// (live/r5/live.jsonl, U-bm, U-st, U-tm and U-nt rows): the same answers as
/// CreateTable, and the table keeps its deletion protection.
#[tokio::test]
async fn update_table_refuses_the_member_value_before_the_other_checks() {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    let ctx = crate::test_context::context_on(Arc::new(storage), account);
    let mut create = body("protected", "{}");
    create["DeletionProtectionEnabled"] = json!(true);
    handle_create_table(create, &ctx).await.unwrap();
    for (sse, message) in &refused_values() {
        let mut texts: Vec<String> = [
            r#""BillingMode":"NOPE","#,
            r#""StreamSpecification":{"StreamViewType":"NEW_IMAGE"},"#,
            r#""TableThroughputMode":"NOPE","#,
        ]
        .iter()
        .map(|fault| format!(r#"{{"TableName":"protected",{fault}"SSESpecification":{sse}}}"#))
        .collect();
        texts.push(format!(
            r#"{{"DeletionProtectionEnabled":false,"SSESpecification":{sse}}}"#
        ));
        for text in texts {
            let update = extenddb_core::plain_json::from_str(&text).unwrap();
            match crate::handle_update_table(update, &ctx).await {
                Err(DynamoDbError::SerializationException(m)) => assert_eq!(&m, message, "{text}"),
                other => panic!("{text}: {other:?}"),
            }
        }
    }
    let table = crate::handle_describe_table(json!({"TableName": "protected"}), &ctx)
        .await
        .unwrap();
    assert_eq!(table["Table"]["DeletionProtectionEnabled"], json!(true));
}
