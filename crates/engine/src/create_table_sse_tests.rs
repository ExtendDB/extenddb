// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! CreateTable refuses an `SSESpecification` member whose value is an object
//! or an array, as DynamoDB does, and creates no table (#2076).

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
