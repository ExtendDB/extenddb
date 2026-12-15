// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The place of the vector check of a value placeholder among the other
//! refusals of an `UpdateItem`.
//!
//! Measured on DynamoDB in us-east-1 on 2026-12-14, each request twice, on
//! an item that stores a string under the vector attribute, on one that
//! stores a vector and on a missing item: `SET emb = :s, pk = :p` with a
//! string `:s` answers the key-attribute refusal, and so does
//! `SET pk = :p, emb = :s`; a 33-level value beside it answers the nesting
//! refusal; a string for the number key of a secondary index beside it, in
//! either order, and a failing condition answer the vector error. A 32-level
//! value beside the string answers the vector error, beside a string for the
//! index key the index key error, and beside a key attribute update the key
//! attribute refusal, in either order.

use serde_json::{Value, json};
use tempfile::TempDir;

use extenddb_core::error::DynamoDbError;

use crate::OperationContext;
use crate::test_context::catalog_context;

const TYPE_ERROR: &str = "One or more parameter values were invalid. Invalid type for parameter \
                          emb, Expected: 32-bit floating point number list IndexName: vix";
const INDEX_KEY_ERROR: &str = "One or more parameter values were invalid: Type mismatch for Index \
                               Key g Expected: N Actual: S IndexName: gix";
const KEY_ERROR: &str = "One or more parameter values were invalid: Cannot update attribute pk. \
                         This attribute is part of the key";

/// A table "tbl" with a number key `g` on the secondary index "gix" and a
/// three-dimension vector index "vix" on `emb`, and an item "v" that stores
/// a vector.
async fn table(ctx: &OperationContext) {
    crate::handle_create_table(
        json!({
            "TableName": "tbl",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "N"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gix",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "VectorIndexes": [{
                "IndexName": "vix",
                "Dimensions": 3,
                "DistanceFunction": "COSINE",
                "VectorAttribute": {"AttributeName": "emb"},
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
        ctx,
    )
    .await
    .expect("CreateTable");
    let item = json!({
        "TableName": "tbl",
        "Item": {
            "pk": {"S": "v"},
            "emb": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]},
            "extra": {"S": "x"}
        }
    });
    let _ = crate::handle_put_item(item, ctx).await.expect("PutItem");
}

fn deep(levels: usize) -> Value {
    let mut value = json!({"S": "leaf"});
    for _ in 0..levels {
        value = json!({"M": {"a": value}});
    }
    value
}

async fn refusal(ctx: &OperationContext, pk: &str, expression: &str, values: Value) -> String {
    let mut body = json!({
        "TableName": "tbl",
        "Key": {"pk": {"S": pk}},
        "UpdateExpression": expression,
        "ExpressionAttributeValues": values,
    });
    // A `:nope` value is there for a condition the item fails.
    if body["ExpressionAttributeValues"].get(":nope").is_some() {
        body["ConditionExpression"] = json!("extra = :nope");
    }
    match crate::handle_update_item(body, ctx).await {
        Ok(_) => panic!("{expression} on {pk} was served"),
        Err(DynamoDbError::ValidationException(m)) => m,
        Err(other) => panic!("{expression} on {pk}: {other:?}"),
    }
}

fn not_a_vector() -> Value {
    json!({"S": "not a vector"})
}

#[tokio::test]
async fn a_key_attribute_update_is_refused_before_the_vector_check() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    table(&ctx).await;
    for pk in ["v", "missing"] {
        for expression in ["SET emb = :s, pk = :p", "SET pk = :p, emb = :s"] {
            let values = json!({":s": not_a_vector(), ":p": {"S": "q"}});
            assert_eq!(refusal(&ctx, pk, expression, values).await, KEY_ERROR);
        }
    }
}

#[tokio::test]
async fn the_nesting_limit_is_refused_before_the_vector_check() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    table(&ctx).await;
    for pk in ["v", "missing"] {
        let values = json!({":s": not_a_vector(), ":d": deep(33)});
        assert_eq!(
            refusal(&ctx, pk, "SET emb = :s, d = :d", values).await,
            "1 validation error detected: Nesting Levels have exceeded supported limits: \
             Attributes in the item have nested levels beyond supported limit"
        );
    }
}

#[tokio::test]
async fn the_vector_check_comes_before_an_index_key_and_the_condition() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    table(&ctx).await;
    for pk in ["v", "missing"] {
        for expression in ["SET emb = :s, g = :n", "SET g = :n, emb = :s"] {
            let values = json!({":s": not_a_vector(), ":n": {"S": "str"}});
            assert_eq!(refusal(&ctx, pk, expression, values).await, TYPE_ERROR);
        }
        let values = json!({":s": not_a_vector(), ":nope": {"S": "nope"}});
        assert_eq!(refusal(&ctx, pk, "SET emb = :s", values).await, TYPE_ERROR);
    }
}

#[tokio::test]
async fn a_32_level_value_is_refused_after_the_vector_and_an_index_key() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    table(&ctx).await;
    for pk in ["v", "missing"] {
        let values = json!({":s": not_a_vector(), ":d": deep(32)});
        assert_eq!(
            refusal(&ctx, pk, "SET emb = :s, d = :d", values).await,
            TYPE_ERROR
        );
        for expression in ["SET g = :n, d = :d", "SET d = :d, g = :n"] {
            let values = json!({":n": {"S": "str"}, ":d": deep(32)});
            assert_eq!(refusal(&ctx, pk, expression, values).await, INDEX_KEY_ERROR);
        }
        for expression in ["SET pk = :p, d = :d", "SET d = :d, pk = :p"] {
            let values = json!({":p": {"S": "q"}, ":d": deep(32)});
            assert_eq!(refusal(&ctx, pk, expression, values).await, KEY_ERROR);
        }
    }
}
