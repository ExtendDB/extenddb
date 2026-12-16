// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A native build without the `backup` feature: the four store-backed backup
//! operations are not known, and `check_operation`, `parse_request` and
//! `dispatch` answer each with an `UnknownOperationException` whose message
//! names the feature; `ListBackups` and the point-in-time recovery requests,
//! which read no store, are served.
//! Compiled only with the feature off (`cargo test -p extenddb-engine
//! --no-default-features`).

use extenddb_core::error::{DynamoDbError, error_document};
use serde_json::json;

use crate::backup_requests::pitr::pitr_restore_unavailable_error;
use crate::test_context::catalog_context;
use crate::{check_operation, dispatch, is_known_operation, parse_request};

const SERVER: &str = "127.0.0.1:8000";

fn feature_off_message(operation: &str) -> String {
    format!(
        "{operation} is not supported by this ExtendDB build: the code that serves it is \
         compiled only with the `backup` feature of extenddb-engine."
    )
}

fn unknown_with_message(err: &DynamoDbError, expected: &str) -> bool {
    matches!(err, DynamoDbError::UnknownOperationException(m) if m == expected)
}

#[tokio::test]
async fn the_store_backed_backup_operations_are_unknown_with_the_feature_named() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = catalog_context(&dir).await;
    let backup_arn =
        "arn:aws:dynamodb:us-east-1:000000000000:table/tbl/backup/01700000000000-abcdefgh";
    for (operation, body) in [
        (
            "CreateBackup",
            json!({"TableName": "tbl", "BackupName": "bkp"}),
        ),
        ("DescribeBackup", json!({"BackupArn": backup_arn})),
        ("DeleteBackup", json!({"BackupArn": backup_arn})),
        (
            "RestoreTableFromBackup",
            json!({"TargetTableName": "restored", "BackupArn": backup_arn}),
        ),
    ] {
        let expected = feature_off_message(operation);
        assert!(!is_known_operation(operation), "{operation} is known");
        let Err(err) = check_operation(operation) else {
            panic!("{operation} passes check_operation without the backup feature");
        };
        assert!(
            unknown_with_message(&err, &expected),
            "{operation}: {err:?}"
        );
        let Err(err) = parse_request(operation, body.to_string().as_bytes()) else {
            panic!("{operation} passes parse_request without the backup feature");
        };
        assert!(
            unknown_with_message(&err, &expected),
            "{operation}: {err:?}"
        );
        let Err(err) = dispatch(operation, body, &ctx, SERVER).await else {
            panic!("{operation} is served without the backup feature");
        };
        assert!(
            unknown_with_message(&err, &expected),
            "{operation}: {err:?}"
        );
    }
    // The message is written under `Message`, as DynamoDB writes the message
    // of an UnknownOperationException for an operation its endpoint does not
    // serve.
    let Err(err) = check_operation("CreateBackup") else {
        panic!("CreateBackup passes check_operation without the backup feature");
    };
    assert_eq!(
        String::from_utf8(error_document(&err)).unwrap(),
        format!(
            r#"{{"__type":"com.amazon.coral.service#UnknownOperationException","Message":"{}"}}"#,
            feature_off_message("CreateBackup")
        )
    );
    // Any other unknown operation keeps the empty message.
    let Err(err) = check_operation("NoSuchOperation") else {
        panic!("NoSuchOperation passes check_operation");
    };
    assert!(unknown_with_message(&err, ""), "{err:?}");
    let Err(err) = dispatch("NoSuchOperation", json!({}), &ctx, SERVER).await else {
        panic!("NoSuchOperation is served");
    };
    assert!(unknown_with_message(&err, ""), "{err:?}");
}

#[tokio::test]
async fn list_backups_is_served_without_the_feature() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = catalog_context(&dir).await;
    let out = dispatch("ListBackups", json!({}), &ctx, SERVER)
        .await
        .expect("ListBackups reads no store");
    assert_eq!(
        out.body.pointer("/BackupSummaries"),
        Some(&json!([])),
        "{}",
        out.body
    );
}

/// `DescribeContinuousBackups`, `UpdateContinuousBackups` and
/// `RestoreTableToPointInTime` on a table that exists reach their handlers:
/// the first two answer a `ContinuousBackupsDescription`, and the restore
/// answers its handler's refusal, `pitr_restore_unavailable_error()`.
#[tokio::test]
async fn the_point_in_time_requests_are_served_without_the_feature() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = catalog_context(&dir).await;
    let created = dispatch(
        "CreateTable",
        json!({
            "TableName": "tbl",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
        }),
        &ctx,
        SERVER,
    )
    .await
    .expect("CreateTable");
    assert_eq!(
        created.body.pointer("/TableDescription/TableName"),
        Some(&json!("tbl")),
        "{}",
        created.body
    );
    for (operation, body) in [
        ("DescribeContinuousBackups", json!({"TableName": "tbl"})),
        (
            "UpdateContinuousBackups",
            json!({
                "TableName": "tbl",
                "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": false},
            }),
        ),
    ] {
        let out = dispatch(operation, body, &ctx, SERVER)
            .await
            .unwrap_or_else(|err| panic!("{operation}: {err:?}"));
        assert!(
            out.body
                .pointer("/ContinuousBackupsDescription")
                .is_some_and(serde_json::Value::is_object),
            "{operation}: {}",
            out.body
        );
    }
    let Err(err) = dispatch(
        "RestoreTableToPointInTime",
        json!({
            "SourceTableName": "tbl",
            "TargetTableName": "restored",
            "UseLatestRestorableTime": true,
        }),
        &ctx,
        SERVER,
    )
    .await
    else {
        panic!("RestoreTableToPointInTime is answered with a restore");
    };
    let expected = pitr_restore_unavailable_error();
    assert_eq!(
        (err.full_error_type(), err.message()),
        (expected.full_error_type(), expected.message()),
        "{err:?}"
    );
}
