// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use serde_json::{Value, json};

use super::{SseSpecification, from_stored_str};
use crate::types::{CreateTableInput, SseDescription};

const RAW: &str = "$serde_json::private::RawValue";

/// The `SSESpecification` CreateTable keeps, read from the request text.
fn kept(spec: &str) -> Option<Value> {
    let body = format!(
        r#"{{"TableName":"t","AttributeDefinitions":[{{"AttributeName":"pk","AttributeType":"S"}}],"KeySchema":[{{"AttributeName":"pk","KeyType":"HASH"}}],"SSESpecification":{spec}}}"#
    );
    let input: CreateTableInput = serde_json::from_str(&body).unwrap();
    input.sse_specification
}

fn reported(spec: Option<&Value>) -> Option<String> {
    SseDescription::from_specification(spec, "us-east-1", "000000000000").map(|d| d.status)
}

#[test]
fn create_table_keeps_only_the_members_dynamodb_reads() {
    // Measured 2026-12-13 (live/r1/sse-live.jsonl, E1 to E5, E8, E9, E13,
    // E14, E18): DynamoDB ignores every other member, and its CreateTable and
    // DescribeTable report the same encryption state.
    let rows: [(String, Value, Option<&str>); 11] = [
        (format!(r#"{{"{RAW}":"x"}}"#), json!({}), None),
        (
            format!(r#"{{"{RAW}":"{{\"Enabled\":true}}"}}"#),
            json!({}),
            None,
        ),
        (
            format!(r#"{{"Enabled":true,"{RAW}":"{{\"Enabled\":false}}"}}"#),
            json!({"Enabled": true}),
            Some("ENABLED"),
        ),
        (
            r#"{"Enabled":true,"Zz":1}"#.to_owned(),
            json!({"Enabled": true}),
            Some("ENABLED"),
        ),
        (
            format!(r#"{{"Enabled":false,"x":{{"{RAW}":"y"}}}}"#),
            json!({"Enabled": false}),
            None,
        ),
        (r#"{"Enabled":null}"#.to_owned(), json!({}), None),
        ("{}".to_owned(), json!({}), None),
        (
            r#"{"Enabled":true,"SSEType":"KMS","KMSMasterKeyId":"alias/aws/dynamodb"}"#.to_owned(),
            json!({"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": "alias/aws/dynamodb"}),
            Some("ENABLED"),
        ),
        (
            r#"{"Enabled":true,"Zz":[1,{"a":null}]}"#.to_owned(),
            json!({"Enabled": true}),
            Some("ENABLED"),
        ),
        (format!(r#"{{"{RAW}":1}}"#), json!({}), None),
        // The reader keeps a member's value as sent. CreateTable refuses an
        // object or array value before it stores one (`refusal`, below).
        (
            format!(r#"{{"Enabled":true,"SSEType":{{"{RAW}":"\"KMS\""}}}}"#),
            json!({"Enabled": true, "SSEType": {RAW: "\"KMS\""}}),
            Some("ENABLED"),
        ),
    ];
    for (text, stored, status) in rows {
        let spec = kept(&text);
        assert_eq!(spec, Some(stored.clone()), "{text}");
        assert_eq!(reported(spec.as_ref()).as_deref(), status, "{text}");
        // What is stored reads back as itself.
        let back = from_stored_str(&stored.to_string()).unwrap();
        assert_eq!(back, stored, "{text}");
    }
}

#[test]
fn a_stored_copy_with_another_member_reads_as_the_request_would() {
    // A catalog row stored with the object as sent, such as one written by a
    // build that kept every member: the key is a member, not the JSON text of
    // its string, and the row reports what DynamoDB reports for the request.
    let rows = [
        (
            format!(r#"{{"{RAW}":"{{\"Enabled\":true}}"}}"#),
            json!({}),
            None,
        ),
        (format!(r#"{{"{RAW}":"x"}}"#), json!({}), None),
        (format!(r#"{{"{RAW}":1}}"#), json!({}), None),
        (
            format!(r#"{{"Enabled":true,"{RAW}":"{{\"Enabled\":false}}"}}"#),
            json!({"Enabled": true}),
            Some("ENABLED"),
        ),
        (
            r#"{"Enabled":true,"Zz":1}"#.to_owned(),
            json!({"Enabled": true}),
            Some("ENABLED"),
        ),
    ];
    for (text, read, status) in rows {
        // `Value`'s own reader takes the first two rows for their text and
        // refuses the third.
        let spec = from_stored_str(&text).unwrap();
        assert_eq!(spec, read, "{text}");
        assert_eq!(reported(Some(&spec)).as_deref(), status, "{text}");
    }
}

#[test]
fn a_value_that_is_not_an_object_is_kept() {
    assert_eq!(SseSpecification::normalize(json!("x")), json!("x"));
    assert_eq!(SseSpecification::normalize(json!(null)), json!(null));
    assert_eq!(kept("null"), None);
}

/// The twelve shapes measured on DynamoDB (live/r2/sse-live.jsonl, N1 to N12
/// and O1 to O12, each twice): each member with an object and an array value,
/// with and without the key, and the message the service answers.
fn object_and_array_members() -> Vec<(String, &'static str)> {
    let object = "Start of structure or map found where not expected";
    let mut shapes = Vec::new();
    for (member, beside) in [
        ("Enabled", ""),
        ("SSEType", r#""Enabled":true,"#),
        ("KMSMasterKeyId", r#""Enabled":true,"#),
    ] {
        let scalar = if member == "Enabled" { "1" } else { r#""x""# };
        for (value, message) in [
            (r#"{"a":1}"#.to_owned(), object),
            (format!(r#"{{"{RAW}":"x"}}"#), object),
            (format!("[{scalar}]"), ""),
            (format!(r#"[{{"{RAW}":"x"}}]"#), ""),
        ] {
            shapes.push((format!(r#"{{{beside}"{member}":{value}}}"#), message));
        }
    }
    shapes
}

#[test]
fn an_object_or_array_member_value_is_refused_as_dynamodb_refuses_it() {
    let shapes = object_and_array_members();
    assert_eq!(shapes.len(), 12);
    for (text, message) in shapes {
        let spec: Value = crate::plain_json::from_str(&text).unwrap();
        match SseSpecification::refusal(&spec) {
            Some(crate::error::DynamoDbError::SerializationException(m)) => {
                assert_eq!(m, message, "{text}");
            }
            other => panic!("{text}: {other:?}"),
        }
    }
    // The two shapes reported against the first fix, stored by it.
    for text in [
        format!(r#"{{"Enabled":true,"KMSMasterKeyId":{{"{RAW}":"x"}}}}"#),
        format!(r#"{{"Enabled":[{{"{RAW}":"x"}}]}}"#),
    ] {
        let spec: Value = crate::plain_json::from_str(&text).unwrap();
        assert!(SseSpecification::refusal(&spec).is_some(), "{text}");
    }
    // Every other value of a member, another member of any kind, and a value
    // that is not an object are left to the other checks.
    for text in [
        r#"{"Enabled":true,"SSEType":"KMS","KMSMasterKeyId":"k"}"#.to_owned(),
        r#"{"Enabled":"true","SSEType":1,"KMSMasterKeyId":null}"#.to_owned(),
        r#"{"Enabled":true,"Zz":{"a":[1]}}"#.to_owned(),
        format!(r#"{{"Enabled":false,"x":{{"{RAW}":"y"}}}}"#),
        format!(r#"{{"{RAW}":"{{\"Enabled\":[1]}}"}}"#),
        r#""x""#.to_owned(),
        "[1]".to_owned(),
    ] {
        let spec: Value = crate::plain_json::from_str(&text).unwrap();
        assert!(SseSpecification::refusal(&spec).is_none(), "{text}");
    }
}
