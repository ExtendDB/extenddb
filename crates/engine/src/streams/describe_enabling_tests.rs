// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeStream` on the stream of a table that is still `CREATING`.
//!
//! Measured in us-east-1 on 2026-12-28, each request on two tables while
//! DescribeTable read them `CREATING`: `Limit` 101 and 1000 answer 200 with
//! `StreamStatus` `ENABLING` and `Shards` [], where an `ENABLED` stream
//! refuses them. A `ShardFilter` `CHILD_SHARDS` naming a shard id the stream
//! does not have answers the same 200, also with `Limit` 101, where an
//! `ENABLED` stream answers "Requested resource not found: Shard does not
//! exist". The `ENABLED` answers are pinned in `describe_limit_tests.rs` and
//! `describe_filter_tests.rs`.

use serde_json::{Value, json};

use super::handle_describe_stream;
use crate::OperationContext;

const UNKNOWN_SHARD: &str = "shardId-00000001700000000000-00000000";

/// A context over an in-memory catalog with no worker and a long
/// `control_plane_delay_seconds`, so the table `Orders` stays `CREATING`.
/// Returns the context and the table's stream ARN.
async fn context_with_creating_stream() -> (OperationContext, String) {
    let (ctx, arn, status) = context_with_stream("600").await;
    assert_eq!(status, "CREATING");
    (ctx, arn)
}

/// [`context_with_creating_stream`] with `delay` as
/// `control_plane_delay_seconds`; also returns the created table's status.
async fn context_with_stream(delay: &str) -> (OperationContext, String, Value) {
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 1,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(
        &config,
        "us-east-1",
        extenddb_storage::server_components::ServerComponentsOptions::default(),
    )
    .await
    .expect("an in-memory catalog opens");
    let catalog = components.catalog_store;
    catalog
        .set_setting("control_plane_delay_seconds", delay)
        .await
        .expect("the delay is set");
    let account = catalog
        .default_account_id()
        .await
        .expect("the account is read")
        .expect("a default account");
    let ctx = crate::test_context::context_on(components.engine, &account);
    let created = crate::handle_create_table(
        json!({
            "TableName": "Orders",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
        }),
        &ctx,
    )
    .await
    .expect("the table is created");
    let arn = created["TableDescription"]["LatestStreamArn"]
        .as_str()
        .expect("the table has a stream")
        .to_owned();
    (ctx, arn, created["TableDescription"]["TableStatus"].clone())
}

fn assert_enabling(answer: &Value, row: &str) {
    let desc = &answer["StreamDescription"];
    assert_eq!(desc["StreamStatus"], "ENABLING", "{row}");
    assert_eq!(desc["Shards"], json!([]), "{row}");
    assert!(desc.get("LastEvaluatedShardId").is_none(), "{row}");
}

#[tokio::test]
async fn an_enabling_stream_is_served_at_a_limit_above_100() {
    let (ctx, arn) = context_with_creating_stream().await;
    for limit in [101, 1000] {
        let row = format!("Limit {limit}");
        let answer = handle_describe_stream(json!({"StreamArn": arn, "Limit": limit}), &ctx)
            .await
            .expect(&row);
        assert_enabling(&answer, &row);
    }
}

#[tokio::test]
async fn an_enabling_stream_serves_a_shard_filter_on_any_shard_id() {
    let (ctx, arn) = context_with_creating_stream().await;
    let filter = json!({"Type": "CHILD_SHARDS", "ShardId": UNKNOWN_SHARD});
    for body in [
        json!({"StreamArn": arn, "ShardFilter": filter}),
        json!({"StreamArn": arn, "ShardFilter": filter, "Limit": 101}),
    ] {
        let row = body.to_string();
        let answer = handle_describe_stream(body, &ctx).await.expect(&row);
        assert_enabling(&answer, &row);
    }
}

/// A `DISABLED` stream refuses both, as an `ENABLED` one does (measured in
/// us-east-1 on 2026-12-31, two tables, two sends each, also on `DISABLING`).
#[tokio::test]
async fn a_disabled_stream_refuses_a_limit_above_100_and_an_unknown_parent() {
    let (ctx, arn, status) = context_with_stream("0").await;
    assert_eq!(status, "ACTIVE");
    crate::handle_update_table(
        json!({"TableName": "Orders", "StreamSpecification": {"StreamEnabled": false}}),
        &ctx,
    )
    .await
    .expect("the stream is disabled");
    let status = handle_describe_stream(json!({"StreamArn": arn}), &ctx)
        .await
        .expect("plain");
    assert_eq!(status["StreamDescription"]["StreamStatus"], "DISABLED");
    let limit = handle_describe_stream(json!({"StreamArn": arn, "Limit": 101}), &ctx)
        .await
        .expect_err("Limit 101");
    assert!(
        limit
            .to_string()
            .contains("Limit cannot be greater than the maximum: 100"),
        "{limit}"
    );
    let filter = json!({"Type": "CHILD_SHARDS", "ShardId": UNKNOWN_SHARD});
    let unknown = handle_describe_stream(json!({"StreamArn": arn, "ShardFilter": filter}), &ctx)
        .await
        .expect_err("unknown parent");
    assert!(
        unknown.to_string().contains("Shard does not exist"),
        "{unknown}"
    );
}
