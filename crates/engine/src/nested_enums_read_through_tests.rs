// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB's answers to a structure written as a JSON array and an enum
//! written as a JSON object in `CreateTable`, `UpdateTable`, `TagResource`
//! and `RestoreTableFromBackup` bodies, which the typed read takes (#1106,
//! measured in us-east-1 on 2026-12-24, each request twice with the same
//! answer). The service refuses them while it reads the body, ahead of the
//! table name, the ARN and the table lookup. It gives no message for an
//! array and `Start of structure or map found where not expected` for an
//! object.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use crate::dispatch;
use crate::partiql::test_context::context;

const OBJECT: &str = "Start of structure or map found where not expected";

/// The `TableName` of the issue's on-demand table keyed on `pk`, with
/// `members` set on top.
fn create(members: Value) -> (&'static str, Value) {
    let mut body = json!({
        "TableName": "new",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
    });
    for (member, value) in members.as_object().expect("members are an object") {
        body[member] = value.clone();
    }
    ("CreateTable", body)
}

fn gsi(projection: Value) -> Value {
    json!({"GlobalSecondaryIndexes": [{
        "IndexName": "gsi",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "Projection": projection,
    }]})
}

/// Each request and the message of its `SerializationException`.
fn rows() -> Vec<((&'static str, Value), &'static str)> {
    let missing = "arn:aws:dynamodb:us-east-1:000000000000:table/missing";
    vec![
        (create(json!({"Tags": [["k", "v"]]})), ""),
        (
            create(json!({"Tags": [{"Key": "a", "Value": "b"}, ["k", "v"]]})),
            "",
        ),
        (create(json!({"Tags": [null, ["k", "v"]]})), ""),
        (
            create(json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": [5, 5]})),
            "",
        ),
        (create(json!({"KeySchema": [["pk", "HASH"]]})), ""),
        (create(json!({"AttributeDefinitions": [["pk", "S"]]})), ""),
        (
            create(json!({"StreamSpecification": [true, "NEW_IMAGE"]})),
            "",
        ),
        (create(json!({"SSESpecification": [true]})), ""),
        (create(json!({"OnDemandThroughput": [5, 5]})), ""),
        (create(json!({"WarmThroughput": [12000, 4000]})), ""),
        (create(gsi(json!(["ALL"]))), ""),
        (
            create(gsi(json!({"ProjectionType": {"ALL": null}}))),
            OBJECT,
        ),
        (
            create(json!({"BillingMode": {"PAY_PER_REQUEST": null}})),
            OBJECT,
        ),
        (create(json!({"TableClass": {"STANDARD": null}})), OBJECT),
        (
            create(json!({"DeletionProtectionEnabled": {"x": null}})),
            OBJECT,
        ),
        (
            create(json!({"KeySchema": [{"AttributeName": "pk", "KeyType": {"HASH": null}}]})),
            OBJECT,
        ),
        (
            create(json!({"StreamSpecification": {
                "StreamEnabled": true,
                "StreamViewType": {"NEW_IMAGE": null},
            }})),
            OBJECT,
        ),
        // Ahead of a TableName of a bad length, which the engine checks.
        (create(json!({"TableName": "ab", "Tags": [["k", "v"]]})), ""),
        // Ahead of a missing KeySchema.
        (create(json!({"KeySchema": null, "Tags": [["k", "v"]]})), ""),
        // Ahead of a TableClass outside its set and a missing table.
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "ProvisionedThroughput": [5, 5]}),
            ),
            "",
        ),
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "BillingMode": {"PROVISIONED": null}}),
            ),
            OBJECT,
        ),
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "GlobalSecondaryIndexUpdates": [{"Delete": ["x"]}]}),
            ),
            "",
        ),
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "StreamSpecification": [true, "NEW_IMAGE"]}),
            ),
            "",
        ),
        (
            (
                "TagResource",
                json!({"ResourceArn": missing, "Tags": [["k", "v"]]}),
            ),
            "",
        ),
    ]
}

/// Every row is refused before the engine reads or writes a table, so the
/// context's empty catalog is not read.
#[tokio::test]
async fn read_through_members_are_refused_while_the_body_is_read() {
    let ctx = context(None).await;
    for ((operation, body), expected) in rows() {
        let shown = body.to_string();
        match dispatch(operation, body, &ctx, "").await {
            Err(DynamoDbError::SerializationException(m)) => {
                assert_eq!(m, expected, "{operation} {shown}");
            }
            Err(other) => panic!("{operation} answered {other:?} to {shown}"),
            Ok(_) => panic!("{operation} accepted {shown}"),
        }
    }
}

/// The first member of the wrong JSON type answers, in body order: an array
/// in place of a list element before a string in place of a list gets no
/// message, and the string first keeps the typed read's answer.
#[tokio::test]
async fn the_first_member_of_the_wrong_type_answers() {
    let ctx = context(None).await;
    let body = |first: (&str, Value), second: (&str, Value)| {
        let mut body = serde_json::Map::new();
        body.insert("TableName".to_owned(), json!("new"));
        body.insert(first.0.to_owned(), first.1);
        body.insert(second.0.to_owned(), second.1);
        body.insert("BillingMode".to_owned(), json!("PAY_PER_REQUEST"));
        Value::Object(body)
    };
    let array = || ("AttributeDefinitions", json!([["pk", "S"]]));
    let text = || ("KeySchema", json!("x"));
    for (body, no_message) in [
        (body(array(), text()), true),
        (body(text(), array()), false),
    ] {
        let shown = body.to_string();
        match dispatch("CreateTable", body, &ctx, "")
            .await
            .map(|r| r.body)
        {
            Err(DynamoDbError::SerializationException(m)) => {
                assert_eq!(m.is_empty(), no_message, "{shown}: {m}");
            }
            other => panic!("CreateTable answered {other:?} to {shown}"),
        }
    }
}

/// A tag written as an array is not stored, by TagResource on a table that
/// exists or by CreateTable, which then creates no table.
#[tokio::test]
async fn a_tag_written_as_an_array_is_not_stored() {
    let dir = tempfile::TempDir::new().unwrap();
    let ctx = crate::test_context::catalog_context(&dir).await;
    let (operation, body) = create(json!({"TableName": "tagged"}));
    let created = dispatch(operation, body, &ctx, "")
        .await
        .expect("CreateTable");
    let arn = created.body["TableDescription"]["TableArn"].clone();
    let tag = json!({"ResourceArn": arn, "Tags": [["k", "v"]]});
    match dispatch("TagResource", tag, &ctx, "").await.map(|r| r.body) {
        Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, ""),
        other => panic!("TagResource answered {other:?}"),
    }
    let listed = dispatch("ListTagsOfResource", json!({"ResourceArn": arn}), &ctx, "")
        .await
        .expect("ListTagsOfResource");
    assert_eq!(listed.body["Tags"], json!([]), "{}", listed.body);

    let (operation, body) = create(json!({"TableName": "array-tags", "Tags": [["k", "v"]]}));
    assert!(dispatch(operation, body, &ctx, "").await.is_err());
    let described = dispatch(
        "DescribeTable",
        json!({"TableName": "array-tags"}),
        &ctx,
        "",
    )
    .await
    .map(|r| r.body);
    assert!(
        matches!(described, Err(DynamoDbError::ResourceNotFoundException(_))),
        "{described:?}"
    );
}

/// The overrides that the restore's parse reads, at any depth, ahead of a
/// `BackupArn` that is not valid and a target name of a bad length.
#[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
#[tokio::test]
async fn restore_overrides_read_through() {
    let ctx = context(None).await;
    let arn = "arn:aws:dynamodb:us-east-1:000000000000:table/t/backup/01766000000000-abcdefab";
    let index = |members: Value| {
        let mut entry = json!({
            "IndexName": "gsi",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        });
        for (member, value) in members.as_object().expect("members are an object") {
            entry[member] = value.clone();
        }
        json!([entry])
    };
    for (member, value, expected) in [
        ("ProvisionedThroughputOverride", json!([1, 1]), ""),
        ("OnDemandThroughputOverride", json!([1, 1]), ""),
        ("SSESpecificationOverride", json!([true]), ""),
        ("GlobalSecondaryIndexOverride", json!([["gsi"]]), ""),
        ("GlobalSecondaryIndexOverride", json!([null, ["gsi"]]), ""),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"Projection": ["ALL"]})),
            "",
        ),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"KeySchema": [["pk", "HASH"]]})),
            "",
        ),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"Projection": {"ProjectionType": {"ALL": null}}})),
            OBJECT,
        ),
        ("BillingModeOverride", json!({"PROVISIONED": null}), OBJECT),
        (
            "BillingModeOverride",
            json!({"PAY_PER_REQUEST": null}),
            OBJECT,
        ),
    ] {
        for (backup, target) in [("not-an-arn", "a*"), (arn, "ab"), (arn, "valid-name")] {
            let body = json!({"BackupArn": backup, "TargetTableName": target, member: value});
            let shown = body.to_string();
            match dispatch("RestoreTableFromBackup", body, &ctx, "")
                .await
                .map(|r| r.body)
            {
                Err(DynamoDbError::SerializationException(m)) => {
                    assert_eq!(m, expected, "{shown}");
                }
                other => panic!("{shown} answered {other:?}"),
            }
        }
    }
    let plain = json!({
        "BackupArn": arn,
        "TargetTableName": "valid-name",
        "BillingModeOverride": "PROVISIONED",
        "ProvisionedThroughputOverride": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
        "GlobalSecondaryIndexOverride": index(json!({})),
    });
    assert!(crate::check_read_through_members("RestoreTableFromBackup", &plain).is_ok());
}
