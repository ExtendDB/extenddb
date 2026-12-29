// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `SearchVectors` body that is an array of nine values goes through the
//! name checks and the authorization as the object of its members, in the
//! service's order.
//!
//! Measured on DynamoDB in us-east-1 on 2026-12-25, each body twice with the
//! same answer: an array body with a table name outside its pattern, an index
//! name outside its pattern, a table ARN of another account, an index ARN or
//! an ARN with too few parts gets the answer of its object body. A Deny on a
//! table was not sent to the service (no IAM write there); the service names
//! the same table for both forms, so the same policy applies.

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use serde_json::{Value, json};

use crate::AppState;
use crate::index_read_rerun::tests::{call, error_type, servers};

/// The members of a `SearchVectors` body in the service's order.
const ORDER: [&str; 9] = [
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "IndexName",
    "ProjectionExpression",
    "ReturnConsumedCapacity",
    "SearchConditionExpression",
    "SearchVector",
    "TableName",
    "TopK",
];

fn object(table: &str, extra: &Value) -> Value {
    let mut body = json!({
        "TableName": table,
        "IndexName": "vix",
        "SearchVector": [{"N": "1"}, {"N": "2"}, {"N": "3"}, {"N": "4"}],
        "TopK": 5,
        "SearchConditionExpression": "Country = :us",
        "ExpressionAttributeValues": {":us": {"S": "US"}},
    });
    for (member, value) in extra.as_object().unwrap() {
        body[member.as_str()] = value.clone();
    }
    body
}

fn array(body: &Value) -> Value {
    ORDER
        .iter()
        .map(|member| body.get(*member).cloned().unwrap_or(Value::Null))
        .collect()
}

/// A table `name` with a four-dimension vector index `vix` whose HASH
/// element is `Country`, once `state` serves searches of it.
async fn table(state: &Arc<AppState>, name: &str) {
    let (status, answer) = call(
        state,
        "CreateTable",
        &json!({
            "TableName": name,
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "id", "AttributeType": "S"},
                {"AttributeName": "Country", "AttributeType": "S"}
            ],
            "VectorIndexes": [{
                "IndexName": "vix",
                "Dimensions": 4,
                "DistanceFunction": "COSINE",
                "VectorAttribute": {"AttributeName": "emb"},
                "SearchSchema": [
                    {"AttributeName": "Country", "SearchSchemaElementType": "HASH"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "CreateTable: {answer}");
    for _ in 0..200 {
        if call(state, "SearchVectors", &object(name, &json!({})))
            .await
            .0
            == StatusCode::OK
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the vector index of {name} did not become ACTIVE");
}

/// Server `a` whose caller `dev` has `policy`, with the tables `open` and
/// `secret` made through the developer-mode server on the same catalog, and
/// the account.
async fn caller_with(policy: &Value) -> (Arc<AppState>, String) {
    let (a, b, catalog, account_id) = servers(false).await;
    catalog
        .create_user(&account_id, "dev", None)
        .await
        .expect("the user is created");
    catalog
        .put_policy(&account_id, "user", "dev", "search", policy)
        .await
        .expect("the policy is put");
    table(&b, "open").await;
    table(&b, "secret").await;
    (a, account_id)
}

fn allow_all_and(deny: &Value) -> Value {
    let mut deny = deny.clone();
    deny["Effect"] = json!("Deny");
    deny["Action"] = json!("dynamodb:SearchVectors");
    json!({
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
            deny
        ]
    })
}

async fn answer_type(state: &Arc<AppState>, body: &Value) -> (StatusCode, String) {
    let (status, answer) = call(state, "SearchVectors", body).await;
    (status, error_type(&answer).to_owned())
}

#[tokio::test]
async fn a_deny_on_the_table_refuses_its_array_body() {
    let (a, _) = caller_with(&allow_all_and(&json!({
        "Resource": ["arn:aws:dynamodb:*:*:table/secret", "arn:aws:dynamodb:*:*:table/secret/*"]
    })))
    .await;
    let denied = (StatusCode::BAD_REQUEST, "AccessDeniedException".to_owned());
    let secret = object("secret", &json!({}));
    assert_eq!(answer_type(&a, &secret).await, denied);
    assert_eq!(answer_type(&a, &array(&secret)).await, denied);
    let open = array(&object("open", &json!({})));
    assert_eq!(answer_type(&a, &open).await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_condition_on_return_consumed_capacity_refuses_its_array_body() {
    let (a, _) = caller_with(&allow_all_and(&json!({
        "Resource": "*",
        "Condition": {"StringEquals": {"dynamodb:ReturnConsumedCapacity": "TOTAL"}}
    })))
    .await;
    let total = object("open", &json!({"ReturnConsumedCapacity": "TOTAL"}));
    let denied = (StatusCode::BAD_REQUEST, "AccessDeniedException".to_owned());
    assert_eq!(answer_type(&a, &total).await, denied);
    assert_eq!(answer_type(&a, &array(&total)).await, denied);
    let none = array(&object("open", &json!({"ReturnConsumedCapacity": "NONE"})));
    assert_eq!(answer_type(&a, &none).await.0, StatusCode::OK);
}

/// The name and ARN checks answer an array body as its object body. None of
/// these rows reaches the table lookup.
#[tokio::test]
async fn the_name_checks_answer_an_array_body_as_its_object_body() {
    let (a, account_id) = caller_with(&json!({
        "Version": "2012-10-17",
        "Statement": [{"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}]
    }))
    .await;
    for extra in [
        json!({"TableName": "bad name!"}),
        json!({"IndexName": "bad!idx"}),
        json!({"TableName": "arn:aws:dynamodb:us-east-1:111122223333:table/open"}),
        json!({"TableName": format!("arn:aws:dynamodb:us-east-1:{account_id}:table/open/index/vix")}),
        json!({"TableName": "arn:aws:dynamodb:us-east-1"}),
        json!({"TableName": "bad name!", "ReturnConsumedCapacity": "BOGUS"}),
    ] {
        let body = object("open", &extra);
        let (status, by_name) = call(&a, "SearchVectors", &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{extra}: {by_name}");
        assert_ne!(error_type(&by_name), "ResourceNotFoundException", "{extra}");
        let (status, by_position) = call(&a, "SearchVectors", &array(&body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{extra}: {by_position}");
        assert_eq!(by_position, by_name, "{extra}");
    }
}
