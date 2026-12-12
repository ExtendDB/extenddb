// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `dispatch` in a native build without the `backup` feature: the four
//! store-backed backup operations are refused with a `ValidationException`
//! that names the feature, and `ListBackups` and the point-in-time recovery
//! requests, which read no store, are served.
//! Compiled only with the feature off (`cargo test -p extenddb-engine
//! --no-default-features`).

use extenddb_core::error::DynamoDbError;
use serde_json::json;

use crate::dispatch;
use crate::test_context::catalog_context;

const SERVER: &str = "127.0.0.1:8000";

#[tokio::test]
async fn the_store_backed_backup_operations_are_refused_with_the_feature_named() {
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
        let Err(err) = dispatch(operation, body, &ctx, SERVER).await else {
            panic!("{operation} is served without the backup feature");
        };
        let expected = format!(
            "{operation} is not supported by this ExtendDB build: the code that serves it is \
             compiled only with the `backup` feature of extenddb-engine."
        );
        assert!(
            matches!(&err, DynamoDbError::ValidationException(m) if *m == expected),
            "{operation}: {err:?}"
        );
    }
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
/// each answers what its handler answers (a description, or the
/// point-in-time restore's own refusal), never the feature's refusal and
/// never `UnknownOperationException`.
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
        (
            "RestoreTableToPointInTime",
            json!({
                "SourceTableName": "tbl",
                "TargetTableName": "restored",
                "UseLatestRestorableTime": true,
            }),
        ),
    ] {
        let refusal = format!(
            "{operation} is not supported by this ExtendDB build: the code that serves it is \
             compiled only with the `backup` feature of extenddb-engine."
        );
        match dispatch(operation, body, &ctx, SERVER).await {
            Ok(out) => assert!(out.body.is_object(), "{operation}: {}", out.body),
            Err(err) => assert!(
                !matches!(&err, DynamoDbError::UnknownOperationException(_))
                    && !matches!(&err, DynamoDbError::ValidationException(m) if *m == refusal),
                "{operation}: {err:?}"
            ),
        }
    }
}
