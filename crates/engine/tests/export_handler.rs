// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `ExportTableToPointInTime` through its handler, on a file-backed
//! `SqliteEngine`: an export that fails leaves nothing at its `FilePath`, so
//! the same path can be used again.
//!
//! The handler in `import_export/files.rs` hands its file to
//! `export_file::write_export_file`, which removes the file when the export
//! does not complete. With the handler writing the file itself, as it did
//! before, the failed export's file stays and the second export is refused
//! as an existing file.

#![cfg(unix)]

mod common;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_engine::{
    handle_create_table, handle_delete_item, handle_export_table, handle_put_item,
};
use serde_json::json;

use common::{REGION, block_on, context, scratch};

/// Three items against an item limit of two: the export fails on the limit
/// before it writes a line, and removes the empty file it created. Once one
/// item is deleted, an export to the same path completes with the two items
/// left.
#[test]
fn a_failed_export_leaves_no_file_and_the_path_can_be_used_again() {
    let dir = scratch("export-handler");
    let base = dir.path();
    let root = base.join("exports");
    std::fs::create_dir(&root).unwrap();

    block_on(async {
        let limits = LimitsConfig {
            max_export_item_count: 2,
            ..LimitsConfig::default()
        };
        let ctx = context(base, &root, limits).await;
        let path = root.join(&*ctx.account_id).join("items.json");
        handle_create_table(
            json!({
                "TableName": "items",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST",
            }),
            &ctx,
        )
        .await
        .unwrap();
        for n in 0..3 {
            let _ = handle_put_item(
                json!({"TableName": "items", "Item": {"pk": {"S": format!("item-{n}")}}}),
                &ctx,
            )
            .await
            .unwrap();
        }
        let export = json!({
            "TableArn": format!("arn:aws:dynamodb:{REGION}:{}:table/items", ctx.account_id),
            "FilePath": path.display().to_string(),
        });

        let err = handle_export_table(export.clone(), &ctx).await.unwrap_err();
        match err {
            DynamoDbError::ValidationException(message) => {
                assert_eq!(message, "Export item count exceeds maximum (2)");
            }
            other => panic!("the export over the limit answered {other:?}"),
        }
        let left = std::fs::symlink_metadata(&path);
        assert!(
            left.as_ref()
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound),
            "the failed export left {left:?} at its path"
        );

        let _ = handle_delete_item(
            json!({"TableName": "items", "Key": {"pk": {"S": "item-0"}}}),
            &ctx,
        )
        .await
        .unwrap();
        let output = handle_export_table(export, &ctx).await.unwrap();
        assert_eq!(output["ExportDescription"]["ExportStatus"], "COMPLETED");
        assert_eq!(output["ExportDescription"]["ItemCount"], 2);
        let lines = std::fs::read_to_string(&path).unwrap().lines().count();
        assert_eq!(lines, 2, "the file of the second export");
    });
}
