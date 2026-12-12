// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Where the handler refuses a request signed in the `Authorization` header
//! whose query string carries `X-Amz-Algorithm`. Each expectation is an
//! answer of DynamoDB in us-east-1 on 2026-12-12, each request sent twice.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};

use crate::AppState;
use crate::request_parse_equivalence_tests::AnyCaller;
use crate::request_parse_memory_tests::{NoCaller, server_with};

const AUTHORIZATION: &str = "AWS4-HMAC-SHA256 \
    Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request, \
    SignedHeaders=content-type;host;x-amz-date;x-amz-target, \
    Signature=0000000000000000000000000000000000000000000000000000000000000000";

/// The status and the body of `target` with `body` at `uri`.
async fn answer(
    state: &Arc<AppState>,
    uri: &'static str,
    target: &'static str,
    body: &[u8],
) -> (StatusCode, serde_json::Value) {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-target", HeaderValue::from_static(target));
    headers.insert("authorization", HeaderValue::from_static(AUTHORIZATION));
    let response = crate::handler::handle_request(
        State(state.clone()),
        Uri::from_static(uri),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        headers,
        Ok(Bytes::copy_from_slice(body)),
    )
    .await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn the_algorithm_parameter_is_refused_before_authentication() {
    let state = server_with(Arc::new(AnyCaller)).await;
    let refused = serde_json::json!({
        "__type": "com.amazon.coral.service#InvalidSignatureException"
    });
    for (uri, target) in [
        (
            "/?X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "DynamoDB_20120810.ListTables",
        ),
        ("/?foo=bar&X-Amz-Algorithm", "DynamoDB_20120810.ListTables"),
        (
            "/?X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "DynamoDBStreams_20120810.ListStreams",
        ),
    ] {
        let (status, body) = answer(&state, uri, target, br#"{"Limit":1}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {target}");
        assert_eq!(body, refused, "{uri} {target}");
    }
    // An empty body is refused after authentication, so the query answers.
    let (status, body) = answer(
        &state,
        "/?X-Amz-Algorithm=AWS4-HMAC-SHA256",
        "DynamoDB_20120810.ListTables",
        b"",
    )
    .await;
    assert_eq!((status, body), (StatusCode::BAD_REQUEST, refused));
}

#[tokio::test]
async fn the_refusal_wins_over_a_provider_that_refuses() {
    // `NoCaller` refuses every caller with MissingAuthenticationTokenException,
    // so a refusal made after `authenticate` would answer that instead.
    let state = server_with(Arc::new(NoCaller)).await;
    for (uri, target, body, message) in [
        (
            "/?X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "DynamoDB_20120810.ListTables",
            &br#"{"Limit":1}"#[..],
            None,
        ),
        (
            "/?X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "DynamoDB_20120810.GetItem",
            &br#"{"TableName":"t","Key":{"pk":{"S":"a"}}}"#[..],
            Some(
                "Found both 'X-Amz-Algorithm' as a query-string param and 'Authorization' as HTTP header.",
            ),
        ),
    ] {
        let (status, body) = answer(&state, uri, target, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{target}");
        assert_eq!(
            body["__type"], "com.amazon.coral.service#InvalidSignatureException",
            "{target} {body}"
        );
        assert_eq!(body["message"].as_str(), message, "{target} {body}");
    }
    // Without the parameter the provider answers.
    let (_, body) = answer(
        &state,
        "/",
        "DynamoDB_20120810.ListTables",
        br#"{"Limit":1}"#,
    )
    .await;
    assert_eq!(
        body["__type"],
        "com.amazon.coral.service#MissingAuthenticationTokenException"
    );
}

#[tokio::test]
async fn an_item_operation_names_both_signatures() {
    let state = server_with(Arc::new(AnyCaller)).await;
    let (status, body) = answer(
        &state,
        "/?X-Amz-Algorithm=AWS4-HMAC-SHA256",
        "DynamoDB_20120810.GetItem",
        br#"{"TableName":"t","Key":{"pk":{"S":"a"}}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        serde_json::json!({
            "__type": "com.amazon.coral.service#InvalidSignatureException",
            "message": "Found both 'X-Amz-Algorithm' as a query-string param and 'Authorization' as HTTP header."
        })
    );
}

#[tokio::test]
async fn the_operation_and_the_json_syntax_answer_first() {
    let state = server_with(Arc::new(AnyCaller)).await;
    let uri = "/?X-Amz-Algorithm=AWS4-HMAC-SHA256";
    let (status, body) = answer(&state, uri, "DynamoDB_20120810.NoSuchOp", b"{}").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["__type"],
        "com.amazon.coral.service#UnknownOperationException"
    );
    let (status, body) = answer(
        &state,
        uri,
        "DynamoDB_20120810.ListTables",
        br#"{"Limit":1"#,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["__type"],
        "com.amazon.coral.service#SerializationException"
    );
}

#[tokio::test]
async fn other_query_strings_reach_authentication() {
    // The caller is authenticated and has no policy, so a request that gets
    // past authentication is refused by authorization.
    let state = server_with(Arc::new(AnyCaller)).await;
    let list = &br#"{"Limit":1}"#[..];
    let get = &br#"{"TableName":"t","Key":{"pk":{"S":"a"}}}"#[..];
    for (uri, target, body) in [
        ("/", "DynamoDB_20120810.ListTables", list),
        ("/?", "DynamoDB_20120810.ListTables", list),
        (
            "/?X-Amz-Signature=abc",
            "DynamoDB_20120810.ListTables",
            list,
        ),
        (
            "/?x-amz-algorithm=AWS4-HMAC-SHA256",
            "DynamoDB_20120810.ListTables",
            list,
        ),
        ("/?foo=bar", "DynamoDB_20120810.ListTables", list),
        // An item operation with a recognised key reads the name as sent.
        (
            "/?X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256",
            "DynamoDB_20120810.GetItem",
            get,
        ),
    ] {
        let (status, body) = answer(&state, uri, target, body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}");
        assert_eq!(
            body["__type"], "com.amazonaws.dynamodb.v20120810#AccessDeniedException",
            "{uri} {body}"
        );
    }
}
