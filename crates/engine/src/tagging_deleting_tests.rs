// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TagResource` and `UntagResource` on a `DELETING` table that change no tag,
//! against the SQLite backend in process. On Amazon DynamoDB (us-east-1,
//! 2026-11-20 and 2026-12-24, in the first seconds of the window) an
//! `UntagResource` of a key the table does not carry and a `TagResource` of a
//! pair it holds answer 200, and a tag or untag that changes a tag answers
//! `ResourceInUseException`. The mixed rows and the key case rows were measured
//! on 2026-12-24.

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext, dispatch};

const TABLE: &str = "tagged";

async fn context() -> (OperationContext, Arc<dyn extenddb_storage::CatalogStore>) {
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 1,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(
        &config,
        "us-east-1",
        ServerComponentsOptions::default(),
    )
    .await
    .expect("an in-memory catalog opens");
    let settings = components.catalog_store;
    settings
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .expect("the delay is set");
    let account_id = settings
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    let ctx = OperationContext {
        storage: components.engine,
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(account_id),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: AuthorizedKeyInfo::new(),
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    };
    (ctx, settings)
}

async fn call(ctx: &OperationContext, op: &str, body: Value) -> Result<Value, DynamoDbError> {
    dispatch(op, body, ctx, "127.0.0.1:8000")
        .await
        .map(|r| r.body)
}

/// True when the call is served with an empty body, false when it is refused
/// as a table in use with the DELETING sentence.
async fn served(ctx: &OperationContext, op: &str, body: Value) -> bool {
    match call(ctx, op, body).await {
        Ok(v) => {
            assert_eq!(v, json!({}));
            true
        }
        Err(DynamoDbError::ResourceInUseException(m)) => {
            assert_eq!(
                m,
                format!(
                    "Attempt to change a resource which is still in use: Table is being deleted: {TABLE}"
                )
            );
            false
        }
        Err(e) => panic!("{op}: {e:?}"),
    }
}

/// The tag calls in the window, one row each: served, or refused as in use.
#[tokio::test]
async fn a_write_that_changes_no_tag_is_served_on_a_deleting_table() {
    let (ctx, settings) = context().await;
    call(
        &ctx,
        "CreateTable",
        json!({
            "TableName": TABLE,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
        }),
    )
    .await
    .expect("CreateTable");
    let arn = call(&ctx, "DescribeTable", json!({"TableName": TABLE}))
        .await
        .expect("DescribeTable")["Table"]["TableArn"]
        .as_str()
        .expect("TableArn")
        .to_owned();
    call(
        &ctx,
        "TagResource",
        json!({"ResourceArn": arn, "Tags": [{"Key": "k1", "Value": "v1"}]}),
    )
    .await
    .expect("TagResource");
    settings
        .set_setting("control_plane_delay_seconds", "3600")
        .await
        .expect("the delay is set");
    let deleted = call(&ctx, "DeleteTable", json!({"TableName": TABLE}))
        .await
        .expect("DeleteTable");
    assert_eq!(deleted["TableDescription"]["TableStatus"], "DELETING");

    let tag = |k: &str, v: &str| json!({"Key": k, "Value": v});
    let tags = |t: Vec<Value>| json!({"ResourceArn": arn, "Tags": t});
    let untag = |k: Vec<&str>| json!({"ResourceArn": arn, "TagKeys": k});
    let rows = [
        ("UntagResource", untag(vec!["absent"]), true),
        ("UntagResource", untag(vec!["a", "b"]), true),
        ("UntagResource", untag(vec!["K1"]), true),
        ("TagResource", tags(vec![tag("K1", "v1")]), false),
        ("TagResource", tags(vec![tag("k1", "V1")]), false),
        ("TagResource", tags(vec![tag("k1", "v1")]), true),
        ("TagResource", tags(vec![tag("k1", "other")]), false),
        ("TagResource", tags(vec![tag("k2", "v2")]), false),
        (
            "TagResource",
            tags(vec![tag("k1", "v1"), tag("k2", "v2")]),
            false,
        ),
        ("UntagResource", untag(vec!["k1"]), false),
        ("UntagResource", untag(vec!["absent", "k1"]), false),
    ];
    for (op, body, expected) in rows {
        assert_eq!(
            served(&ctx, op, body.clone()).await,
            expected,
            "{op} {body}"
        );
    }
    // An empty list is refused ahead of the DELETING refusal (#1237).
    for (op, body) in [
        ("TagResource", tags(vec![])),
        ("UntagResource", untag(vec![])),
    ] {
        match call(&ctx, op, body).await {
            Err(DynamoDbError::ValidationException(m)) => {
                assert!(m.starts_with("Atleast one Tag"), "{op}: {m}");
            }
            other => panic!("{op}: {other:?}"),
        }
    }
    let listed = call(&ctx, "ListTagsOfResource", json!({"ResourceArn": arn}))
        .await
        .expect("ListTagsOfResource");
    assert_eq!(listed["Tags"], json!([tag("k1", "v1")]));
}
