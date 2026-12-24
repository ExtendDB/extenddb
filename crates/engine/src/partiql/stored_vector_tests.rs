// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A PartiQL `UPDATE` on a table with a vector index, run in process on
//! SQLite: an item that stores a value that is not a vector under the vector
//! attribute, and a value of the statement that is not a vector.
//!
//! The expectations are the answers DynamoDB gave in us-east-1, each request
//! twice, on a table whose items were written before UpdateTable added a
//! three-dimension COSINE index `vix` on `emb`, beside a global secondary
//! index `gix` on the number attribute `g` (measured 2026-12-13, 2026-12-14
//! and 2026-12-15).

use serde_json::{Value, json};
use tempfile::TempDir;

use extenddb_core::error::DynamoDbError;

use crate::OperationContext;
use crate::test_context::catalog_context;

const STORED: &str =
    "One or more parameter values were invalid: Schema violation against backfilling index";
const TYPE_TEXT: &str = "One or more parameter values are not valid. One or more parameter \
                         values were invalid . Invalid type for parameter emb, Expected: L, \
                         Actual: S. IndexName: vix";
const COMPUTED_KEY: &str =
    "The update expression attempted to update the secondary index key to unsupported type";
const NESTING: &str = "Nesting Levels have exceeded supported limits";
const ITEM_SIZE: &str = "Item size to update has exceeded the maximum allowed size";

async fn call(
    ctx: &OperationContext,
    operation: &str,
    body: Value,
) -> Result<Value, DynamoDbError> {
    crate::dispatch(operation, body, ctx, "127.0.0.1:8000")
        .await
        .map(|result| result.body)
}

/// The table "tbl", with the items "bad" (a string under `emb`), "big" (the
/// same with a 300000-byte `pad`) and "ok" (a vector), each with the string
/// `s`, written before the vector index exists.
async fn table(ctx: &OperationContext) {
    call(
        ctx,
        "CreateTable",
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
            }]
        }),
    )
    .await
    .expect("CreateTable");
    let vector = json!({"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]});
    for (pk, emb) in [
        ("bad", json!({"S": "x"})),
        ("big", json!({"S": "x"})),
        ("ok", vector),
    ] {
        let mut item = json!({"pk": {"S": pk}, "emb": emb, "s": {"S": "str"}, "extra": {"S": "x"}});
        if pk == "big" {
            item["pad"] = json!({"S": "p".repeat(300_000)});
        }
        call(ctx, "PutItem", json!({"TableName": "tbl", "Item": item}))
            .await
            .expect("PutItem");
    }
    let index = json!({
        "IndexName": "vix",
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "VectorAttribute": {"AttributeName": "emb"},
        "Projection": {"ProjectionType": "ALL"}
    });
    call(
        ctx,
        "UpdateTable",
        json!({"TableName": "tbl", "VectorIndexUpdates": [{"Create": index}]}),
    )
    .await
    .expect("UpdateTable");
    for _ in 0..500 {
        let table = call(ctx, "DescribeTable", json!({"TableName": "tbl"}))
            .await
            .expect("DescribeTable");
        if table["Table"]["VectorIndexes"][0]["IndexStatus"] == "ACTIVE" {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the vector index did not become ACTIVE");
}

async fn context() -> (TempDir, OperationContext) {
    let dir = TempDir::new().unwrap();
    let mut ctx = catalog_context(&dir).await;
    ctx.item_authorizer = Some(super::test_context::Fixed::allowing());
    table(&ctx).await;
    (dir, ctx)
}

fn refused(result: Result<Value, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

fn reasons(result: Result<Value, DynamoDbError>) -> Vec<(String, Option<String>)> {
    let err = result.expect_err("the transaction was served");
    err.cancellation_reasons()
        .unwrap_or_else(|| panic!("expected a cancellation, got {err:?}"))
        .iter()
        .map(|r| (r.code.clone(), r.message.clone()))
        .collect()
}

fn statement(sql: &str, parameters: &[Value]) -> Value {
    if parameters.is_empty() {
        json!({"Statement": sql})
    } else {
        json!({"Statement": sql, "Parameters": parameters})
    }
}

#[tokio::test]
async fn an_update_of_an_item_that_stores_a_non_vector_gets_the_statement_text() {
    let (_dir, ctx) = context().await;
    let sql = "UPDATE \"tbl\" SET extra = 'z' WHERE pk = 'bad'";
    let result = call(&ctx, "ExecuteStatement", statement(sql, &[])).await;
    assert_eq!(refused(result), STORED);
}

#[tokio::test]
async fn a_value_that_is_not_a_vector_gets_the_statement_text() {
    let (_dir, ctx) = context().await;
    let sql = "UPDATE \"tbl\" SET emb = ? WHERE pk = 'ok'";
    let result = call(
        &ctx,
        "ExecuteStatement",
        statement(sql, &[json!({"S": "x"})]),
    )
    .await;
    assert_eq!(refused(result), TYPE_TEXT);
    let body = json!({"TransactStatements": [statement(sql, &[json!({"S": "x"})])]});
    let result = call(&ctx, "ExecuteTransaction", body).await;
    assert_eq!(
        reasons(result),
        [("ValidationError".to_owned(), Some(TYPE_TEXT.to_owned()))]
    );
}

#[tokio::test]
async fn a_32_level_value_on_an_item_that_stores_a_non_vector_gets_the_nesting_refusal() {
    let (_dir, ctx) = context().await;
    let mut deep = json!({"S": "leaf"});
    for _ in 0..32 {
        deep = json!({"M": {"a": deep}});
    }
    let sql = "UPDATE \"tbl\" SET d = ? WHERE pk = 'bad'";
    let result = call(&ctx, "ExecuteStatement", statement(sql, &[deep])).await;
    assert_eq!(refused(result), NESTING);
}

#[tokio::test]
async fn a_batch_charges_a_refused_update_twice_the_units_it_would_use() {
    let (_dir, ctx) = context().await;
    let st = |pk: &str| {
        statement(
            &format!("UPDATE \"tbl\" SET extra = 'q' WHERE pk = '{pk}'"),
            &[],
        )
    };
    let body = json!({"Statements": [st("bad"), st("ok")], "ReturnConsumedCapacity": "TOTAL"});
    let body = call(&ctx, "BatchExecuteStatement", body)
        .await
        .expect("BatchExecuteStatement");
    assert_eq!(
        body["ConsumedCapacity"],
        json!([{"TableName": "tbl", "CapacityUnits": 3.0}])
    );
    assert_eq!(body["Responses"][0]["Error"]["Message"], STORED);
}

/// A secondary index key of the wrong type computed by the update is refused
/// ahead of the stored value that is not a vector, on every surface.
#[tokio::test]
async fn a_computed_index_key_is_refused_before_the_stored_non_vector() {
    let (_dir, ctx) = context().await;
    let key = json!({"pk": {"S": "bad"}});
    for expression in ["SET g = s", "SET extra = :z, g = s"] {
        let mut update = json!({"TableName": "tbl", "Key": key, "UpdateExpression": expression});
        if expression.contains(":z") {
            update["ExpressionAttributeValues"] = json!({":z": {"S": "z"}});
        }
        let result = call(&ctx, "UpdateItem", update.clone()).await;
        assert_eq!(refused(result), COMPUTED_KEY, "{expression}");
        let body = json!({"TransactItems": [{"Update": update}]});
        let result = call(&ctx, "TransactWriteItems", body).await;
        assert_eq!(
            reasons(result),
            [("ValidationError".to_owned(), Some(COMPUTED_KEY.to_owned()))],
            "{expression}"
        );
    }
    let sql = "UPDATE \"tbl\" SET g = s WHERE pk = 'bad'";
    let result = call(&ctx, "ExecuteStatement", statement(sql, &[])).await;
    assert_eq!(refused(result), COMPUTED_KEY);
    let body = json!({"Statements": [statement(sql, &[])]});
    let body = call(&ctx, "BatchExecuteStatement", body)
        .await
        .expect("BatchExecuteStatement");
    assert_eq!(body["Responses"][0]["Error"]["Message"], COMPUTED_KEY);
    let body = json!({"TransactStatements": [statement(sql, &[])]});
    let result = call(&ctx, "ExecuteTransaction", body).await;
    assert_eq!(
        reasons(result),
        [("ValidationError".to_owned(), Some(COMPUTED_KEY.to_owned()))]
    );
}

/// An updated item past the size limit is refused ahead of the stored value
/// that is not a vector.
#[tokio::test]
async fn the_item_size_is_refused_before_the_stored_non_vector() {
    let (_dir, ctx) = context().await;
    let update = json!({
        "TableName": "tbl",
        "Key": {"pk": {"S": "big"}},
        "UpdateExpression": "SET extra2 = :big",
        "ExpressionAttributeValues": {":big": {"S": "b".repeat(150_000)}}
    });
    let result = call(&ctx, "UpdateItem", update.clone()).await;
    assert_eq!(refused(result), ITEM_SIZE);
    let body = json!({"TransactItems": [{"Update": update}]});
    let result = call(&ctx, "TransactWriteItems", body).await;
    assert_eq!(
        reasons(result),
        [("ValidationError".to_owned(), Some(ITEM_SIZE.to_owned()))]
    );
}
