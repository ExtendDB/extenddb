// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The 50 tag limit of TagResource against the SQLite backend in process:
//! concurrent calls on one table, and a table in its DELETING window.
//! Amazon DynamoDB answers a new key on a DELETING table that holds 50 tags
//! with the count text and a held key with `Table is being deleted` (measured
//! 2026-12-24, two tables), and refuses all but one of 20 concurrent calls of
//! 50 new keys each with `LimitExceededException` (measured 2026-12-27, three
//! runs, 50 tags stored each time).

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext, dispatch};

const TABLE: &str = "tagged";
const LIMIT: &str = "Number of Tags exceed the current limit for the provided ResourceArn";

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
    let catalog = components.catalog_store;
    catalog
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .expect("the delay is set");
    let account = catalog
        .default_account_id()
        .await
        .expect("the account is read")
        .expect("a default account");
    let ctx = OperationContext {
        storage: components.engine,
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(account),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: AuthorizedKeyInfo::new(),
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    };
    (ctx, catalog)
}

async fn call(
    ctx: &OperationContext,
    operation: &str,
    body: Value,
) -> Result<Value, DynamoDbError> {
    dispatch(operation, body, ctx, "127.0.0.1:8000")
        .await
        .map(|result| result.body)
}

fn tags(prefix: &str, count: usize) -> Value {
    Value::Array(
        (0..count)
            .map(|i| json!({"Key": format!("{prefix}{i:02}"), "Value": "v"}))
            .collect(),
    )
}

async fn create(ctx: &OperationContext, held: usize) -> String {
    let mut body = json!({
        "TableName": TABLE,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST",
    });
    if held > 0 {
        body["Tags"] = tags("held", held);
    }
    let made = call(ctx, "CreateTable", body).await.expect("CreateTable");
    made["TableDescription"]["TableArn"]
        .as_str()
        .expect("an ARN")
        .to_owned()
}

async fn stored(ctx: &OperationContext, arn: &str) -> usize {
    call(ctx, "ListTagsOfResource", json!({"ResourceArn": arn}))
        .await
        .expect("ListTagsOfResource")["Tags"]
        .as_array()
        .expect("tags")
        .len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_tag_calls_never_pass_50() {
    let (ctx, _catalog) = context().await;
    let arn = create(&ctx, 0).await;
    let calls = (0..20).map(|n| {
        let ctx = &ctx;
        let arn = &arn;
        async move {
            call(
                ctx,
                "TagResource",
                json!({"ResourceArn": arn, "Tags": tags(&format!("c{n:02}x"), 50)}),
            )
            .await
        }
    });
    let answers = futures::future::join_all(calls).await;
    let accepted = answers.iter().filter(|a| a.is_ok()).count();
    assert_eq!(accepted, 1, "{answers:?}");
    for refused in answers.iter().filter_map(|a| a.as_ref().err()) {
        assert!(refused.to_string().contains(LIMIT), "{refused}");
    }
    assert_eq!(stored(&ctx, &arn).await, 50);
    // A stored key still takes a new value: the table is not locked out.
    let listed = call(&ctx, "ListTagsOfResource", json!({"ResourceArn": arn}))
        .await
        .expect("ListTagsOfResource");
    let key = listed["Tags"][0]["Key"].clone();
    call(
        &ctx,
        "TagResource",
        json!({"ResourceArn": arn, "Tags": [{"Key": key, "Value": "moved"}]}),
    )
    .await
    .expect("a stored key is retagged");
}

#[tokio::test]
async fn a_deleting_table_counts_new_keys_and_refuses_held_ones() {
    let (ctx, catalog) = context().await;
    let arn = create(&ctx, 50).await;
    // No worker runs here, so the table stays DELETING.
    catalog
        .set_setting("control_plane_delay_seconds", "600")
        .await
        .expect("the delay is set");
    call(&ctx, "DeleteTable", json!({"TableName": TABLE}))
        .await
        .expect("DeleteTable");
    let status = call(&ctx, "DescribeTable", json!({"TableName": TABLE})).await;
    assert_eq!(
        status.expect("DescribeTable")["Table"]["TableStatus"],
        "DELETING"
    );

    let new_key = call(
        &ctx,
        "TagResource",
        json!({"ResourceArn": arn, "Tags": [{"Key": "new", "Value": "x"}]}),
    )
    .await
    .expect_err("a new key on 50");
    assert!(new_key.to_string().contains(LIMIT), "{new_key}");

    let held_key = call(
        &ctx,
        "TagResource",
        json!({"ResourceArn": arn, "Tags": [{"Key": "held00", "Value": "z"}]}),
    )
    .await
    .expect_err("a held key");
    assert!(
        matches!(held_key, DynamoDbError::ResourceInUseException(_)),
        "{held_key}"
    );
    assert!(
        held_key.to_string().contains("Table is being deleted"),
        "{held_key}"
    );
}
