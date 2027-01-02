// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `GetRecords` on a closed SQLite shard, through the handler, so the
//! request's `Limit` is the one the end check sees.

use serde_json::{Value, json};

use crate::OperationContext;
use crate::test_context::catalog_context;

async fn call(ctx: &OperationContext, operation: &str, body: Value) -> Value {
    crate::dispatch(operation, body, ctx, "127.0.0.1:8000")
        .await
        .unwrap_or_else(|e| panic!("{operation}: {e:?}"))
        .body
}

#[tokio::test]
async fn a_read_past_the_end_keeps_the_iterator_below_limit_100_only() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let ctx = catalog_context(&dir).await;
    call(
        &ctx,
        "CreateTable",
        json!({
            "TableName": "closed",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"},
        }),
    )
    .await;
    call(
        &ctx,
        "PutItem",
        json!({"TableName": "closed", "Item": {"pk": {"S": "a"}}}),
    )
    .await;
    let table = call(&ctx, "DescribeTable", json!({"TableName": "closed"})).await;
    let arn = table["Table"]["LatestStreamArn"].clone();
    call(
        &ctx,
        "UpdateTable",
        json!({"TableName": "closed", "StreamSpecification": {"StreamEnabled": false}}),
    )
    .await;
    let stream = call(&ctx, "DescribeStream", json!({"StreamArn": arn})).await;
    let shards = stream["StreamDescription"]["Shards"]
        .as_array()
        .expect("the stream lists its shards");
    assert!(!shards.is_empty());
    for shard in shards {
        for (limit, kept) in [(99, true), (100, false)] {
            let it = call(
                &ctx,
                "GetShardIterator",
                json!({
                    "StreamArn": arn,
                    "ShardId": shard["ShardId"],
                    "ShardIteratorType": "TRIM_HORIZON",
                }),
            )
            .await;
            let page = call(
                &ctx,
                "GetRecords",
                json!({"ShardIterator": it["ShardIterator"], "Limit": limit}),
            )
            .await;
            assert_eq!(
                page.get("NextShardIterator").is_some(),
                kept,
                "Limit {limit}: {page}"
            );
        }
    }
}
