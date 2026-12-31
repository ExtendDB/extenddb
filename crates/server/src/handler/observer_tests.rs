// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The request observer, driven through `handle_request` against an in-memory
//! engine: one record per request that reached authentication, with the
//! status and error type the client received, the request id the response
//! carried, the table and account, the body hash and the SDK headers; a
//! refusal before dispatch (authentication, the throttle) is recorded with its
//! error type; a request whose handler future is dropped mid-flight is
//! recorded with status 0; a request refused before authentication, or whose
//! handler panics, is not recorded; the table is named only when it passes
//! the table name rules; without an observer the handler builds no record.

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderMap;
use extenddb_auth::{AuthIdentity, AuthProvider};
use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::throttle_wire_tests::{build_state_with, create_table};
use crate::AppState;
use crate::extensions::{RequestObserver, RequestRecord, body_hash};

#[derive(Default)]
struct Recording(Mutex<Vec<RequestRecord>>);

impl RequestObserver for Recording {
    fn on_response(&self, record: RequestRecord) {
        self.0.lock().unwrap().push(record);
    }
}

impl Recording {
    fn records(&self) -> Vec<RequestRecord> {
        self.0.lock().unwrap().clone()
    }
}

/// The fixture's stub, with a switch to refuse.
struct SwitchAuth {
    account_id: String,
    refuse: bool,
}

#[async_trait::async_trait]
impl AuthProvider for SwitchAuth {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<AuthIdentity, DynamoDbError> {
        if self.refuse {
            return Err(DynamoDbError::UnrecognizedClientException(
                "The security token included in the request is invalid.".to_owned(),
            ));
        }
        Ok(AuthIdentity::User {
            account_id: self.account_id.clone(),
            user_name: "dev".to_owned(),
        })
    }
}

/// Authentication that panics, standing in for a panic anywhere in the
/// handler while the guard holds the record.
struct PanickingAuth;

#[async_trait::async_trait]
impl AuthProvider for PanickingAuth {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<AuthIdentity, DynamoDbError> {
        panic!("authentication panic");
    }
}

/// A state with the recording observer installed.
async fn observed_state(refuse_auth: bool) -> (Arc<AppState>, String, Arc<Recording>) {
    let observer = Arc::new(Recording::default());
    let installed: Arc<dyn RequestObserver> = Arc::clone(&observer) as Arc<dyn RequestObserver>;
    let (state, account_id) = build_state_with(
        None,
        move |account_id| {
            Arc::new(SwitchAuth {
                account_id,
                refuse: refuse_auth,
            })
        },
        Some(installed),
    )
    .await;
    (state, account_id, observer)
}

const INVOCATION_ID: &str = "11111111-2222-3333-4444-555555555555";

async fn fire(state: &Arc<AppState>, operation: &str, body: &Value) -> (u16, String) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        format!("DynamoDB_20120810.{operation}")
            .parse()
            .expect("target header"),
    );
    headers.insert(
        "amz-sdk-invocation-id",
        INVOCATION_ID.parse().expect("header value"),
    );
    headers.insert(
        "amz-sdk-request",
        "attempt=1; max=3".parse().expect("header value"),
    );
    let response = super::handle_request(
        State(state.clone()),
        "/".parse().expect("uri"),
        axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 40002))),
        headers,
        Ok(Bytes::from(body.to_string())),
    )
    .await;
    let status = response.status().as_u16();
    let request_id = response
        .headers()
        .get("x-amzn-requestid")
        .and_then(|v| v.to_str().ok())
        .expect("response carries x-amzn-RequestId")
        .to_owned();
    (status, request_id)
}

#[tokio::test]
async fn a_served_request_is_recorded_once_with_the_response_it_got() {
    let (state, account_id, observer) = observed_state(false).await;
    let body = json!({});
    let (status, request_id) = fire(&state, "ListTables", &body).await;
    assert_eq!(status, 200);

    let records = observer.records();
    assert_eq!(records.len(), 1);
    let r = &records[0];
    assert_eq!(r.request_id, request_id);
    assert_eq!(r.operation, "ListTables");
    assert_eq!(r.table_name, None);
    assert_eq!(r.account_id.as_deref(), Some(account_id.as_str()));
    assert_eq!(r.status, 200);
    assert_eq!(r.error_type, None);
    assert_eq!(r.body_hash, body_hash(body.to_string().as_bytes()));
    assert_eq!(r.sdk_invocation_id.as_deref(), Some(INVOCATION_ID));
    assert_eq!(r.sdk_request.as_deref(), Some("attempt=1; max=3"));
    assert!(r.latency_us > 0);
}

#[tokio::test]
async fn a_dispatch_error_is_recorded_with_its_error_type_and_table() {
    let (state, _, observer) = observed_state(false).await;
    let (status, request_id) = fire(&state, "DescribeTable", &json!({"TableName": "absent"})).await;
    assert_eq!(status, 400);

    let records = observer.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].request_id, request_id);
    assert_eq!(records[0].table_name.as_deref(), Some("absent"));
    assert_eq!(records[0].status, 400);
    assert_eq!(
        records[0].error_type.as_deref(),
        Some("ResourceNotFoundException")
    );
}

#[tokio::test]
async fn a_throttle_refusal_is_recorded_with_its_error_type() {
    let (state, account_id, observer) = observed_state(false).await;
    let table = "observed-throttle";
    create_table(
        &state,
        table,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    let before = observer.records().len();
    state.throttle.consume(&account_id, table, 0.0, 2.0);

    let (status, request_id) = fire(
        &state,
        "PutItem",
        &json!({"TableName": table, "Item": {"pk": {"S": "1"}}}),
    )
    .await;
    assert_eq!(status, 400);

    let records = observer.records();
    assert_eq!(
        records.len(),
        before + 1,
        "one record for the refused request"
    );
    let r = records.last().expect("record");
    assert_eq!(r.request_id, request_id);
    assert_eq!(r.operation, "PutItem");
    assert_eq!(r.table_name.as_deref(), Some(table));
    assert_eq!(r.account_id.as_deref(), Some(account_id.as_str()));
    assert_eq!(r.status, 400);
    assert_eq!(
        r.error_type.as_deref(),
        Some("ProvisionedThroughputExceededException")
    );
}

/// The body is parsed only after authentication, so the record of a request
/// that authentication refuses names no table.
#[tokio::test]
async fn an_authentication_refusal_is_recorded_with_no_table_and_no_account() {
    let (state, _, observer) = observed_state(true).await;
    let (status, request_id) = fire(
        &state,
        "PutItem",
        &json!({"TableName": "t01", "Item": {"pk": {"S": "1"}}}),
    )
    .await;
    assert_eq!(status, 400);

    let records = observer.records();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].request_id, request_id);
    assert_eq!(records[0].operation, "PutItem");
    assert_eq!(records[0].table_name, None);
    assert_eq!(records[0].account_id, None);
    assert_eq!(
        records[0].error_type.as_deref(),
        Some("UnrecognizedClientException")
    );
}

/// The record names a table only when the request's `TableName` passes the
/// table name rules: a name of 255 characters (the default limit) is kept,
/// longer names and a name outside the pattern give `None`, a table ARN gives
/// its table name, and the `TableName` filter of `ListBackups` gives `None`.
#[tokio::test]
async fn the_record_names_the_table_only_when_the_name_passes_the_rules() {
    let (state, account_id, observer) = observed_state(false).await;
    let at_limit = "a".repeat(255);
    let arn = format!("arn:aws:dynamodb:us-east-1:{account_id}:table/observed");
    let key = json!({"pk": {"S": "1"}});
    let rows = [
        (
            "GetItem",
            json!({"TableName": at_limit, "Key": key}),
            Some(at_limit.as_str()),
        ),
        (
            "GetItem",
            json!({"TableName": "a".repeat(256), "Key": key}),
            None,
        ),
        (
            "GetItem",
            json!({"TableName": "a".repeat(1_000_000), "Key": key}),
            None,
        ),
        (
            "GetItem",
            json!({"TableName": "bad\u{1}name", "Key": key}),
            None,
        ),
        (
            "GetItem",
            json!({"TableName": arn, "Key": key}),
            Some("observed"),
        ),
        ("ListBackups", json!({"TableName": "observed"}), None),
    ];
    for (i, (operation, body, expected)) in rows.iter().enumerate() {
        fire(&state, operation, body).await;
        let records = observer.records();
        assert_eq!(records.len(), i + 1, "row {i}: one record per request");
        assert_eq!(
            records[i].table_name.as_deref(),
            *expected,
            "row {i}: {operation} with a TableName of {} characters",
            body["TableName"].as_str().map_or(0, str::len)
        );
    }
}

/// The refusals after authentication record the account it produced: an
/// authorization refusal (a table ARN of another account), the
/// point-in-time recovery refusal and the member checks of a `PutItem` read
/// in its older form.
#[tokio::test]
async fn refusals_after_authentication_are_recorded_with_the_account() {
    let (state, account_id, observer) = observed_state(false).await;
    let deep = (0..62).fold(json!({"S": "leaf"}), |v, _| json!({"M": {"a": v}}));
    let rows = [
        (
            "GetItem",
            json!({"TableName": "arn:aws:dynamodb:us-east-1:111122223333:table/t01", "Key": {"pk": {"S": "1"}}}),
            "AccessDeniedException",
            Some("t01"),
            None,
        ),
        (
            "RestoreTableToPointInTime",
            json!({"SourceTableName": "t01", "TargetTableName": "t02", "UseLatestRestorableTime": true}),
            "PointInTimeRecoveryUnavailableException",
            None,
            None,
        ),
        (
            "PutItem",
            json!({
                "TableName": "observed-older",
                "Item": {"pk": {"S": "1"}},
                "Expected": {"a": {"Value": deep}},
                "ReturnValues": "BOGUS",
                "ConditionalOperator": "XOR",
            }),
            "ValidationException",
            Some("observed-older"),
            // Only the older form lists the operators in this order.
            Some("[OR, AND]"),
        ),
    ];
    for (i, (operation, body, error_type, table, text)) in rows.iter().enumerate() {
        let (status, answer) =
            super::throttle_wire_tests::call(&state, operation, body.clone()).await;
        assert_eq!(status, 400, "{operation}");
        if let Some(text) = text {
            let answer = answer.to_string();
            assert!(answer.contains(text), "{operation}: {answer}");
        }
        let records = observer.records();
        assert_eq!(records.len(), i + 1, "{operation}");
        let r = &records[i];
        assert_eq!(r.error_type.as_deref(), Some(*error_type), "{operation}");
        assert_eq!(
            r.account_id.as_deref(),
            Some(account_id.as_str()),
            "{operation}"
        );
        assert_eq!(r.table_name.as_deref(), *table, "{operation}");
    }
}

/// An `UpdateContinuousBackups` member of another JSON type is refused
/// before authorization with the table the body names and the account, and
/// the refusal counts as a user error.
#[tokio::test]
async fn a_continuous_backups_member_type_refusal_names_the_table() {
    let (state, account_id, observer) = observed_state(false).await;
    let body = json!({
        "TableName": "t01",
        "PointInTimeRecoverySpecification": {"PointInTimeRecoveryEnabled": 1},
    });
    let (status, answer) =
        super::throttle_wire_tests::call(&state, "UpdateContinuousBackups", body).await;
    assert_eq!(status, 400, "{answer}");
    assert!(
        answer
            .to_string()
            .contains("NUMBER_VALUE cannot be converted to Boolean"),
        "{answer}"
    );
    let records = observer.records();
    assert_eq!(records.len(), 1, "{records:?}");
    let r = &records[0];
    assert_eq!(r.error_type.as_deref(), Some("SerializationException"));
    assert_eq!(r.account_id.as_deref(), Some(account_id.as_str()));
    assert_eq!(r.table_name.as_deref(), Some("t01"));
    let errors = crate::throttle_helpers::points(
        &state.metrics,
        &account_id,
        extenddb_core::metrics::MetricName::UserErrors,
        None,
    );
    assert_eq!(errors, (1.0, 1));
}

#[tokio::test]
async fn a_request_refused_before_authentication_is_not_recorded() {
    let (state, _, observer) = observed_state(false).await;
    let (status, _) = fire(&state, "NoSuchOperation", &json!({})).await;
    assert_eq!(status, 400);
    assert!(
        observer.records().is_empty(),
        "unknown operation left no record"
    );

    assert_eq!(fire_bytes(&state, Bytes::from("{not json")).await, 400);
    assert!(
        observer.records().is_empty(),
        "a body that is not JSON left no record"
    );
}

/// A `ListTables` request with `body` as its raw bytes; the status.
async fn fire_bytes(state: &Arc<AppState>, body: Bytes) -> u16 {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        "DynamoDB_20120810.ListTables"
            .parse()
            .expect("target header"),
    );
    super::handle_request(
        State(state.clone()),
        "/".parse().expect("uri"),
        axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 40002))),
        headers,
        Ok(body),
    )
    .await
    .status()
    .as_u16()
}

/// An empty body passes the checks before authentication and is refused at
/// the parse after it, so its record has the account and no table.
#[tokio::test]
async fn a_body_refused_at_the_parse_after_authentication_is_recorded_with_the_account() {
    let (state, account_id, observer) = observed_state(false).await;
    assert_eq!(fire_bytes(&state, Bytes::new()).await, 400);
    let records = observer.records();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(
        records[0].error_type.as_deref(),
        Some("SerializationException")
    );
    assert_eq!(records[0].account_id.as_deref(), Some(account_id.as_str()));
    assert_eq!(records[0].table_name, None);
}

#[tokio::test]
async fn an_abandoned_request_is_recorded_with_status_zero() {
    let (state, _, observer) = observed_state(false).await;
    abandon(&state);

    let records = observer.records();
    assert_eq!(records.len(), 1, "the abandoned request was recorded once");
    assert_eq!(records[0].status, 0);
    assert_eq!(records[0].operation, "ListTables");
    assert_eq!(records[0].error_type, None);
}

/// A panic in the observer on the abandon path is caught in the guard's
/// `Drop` and logged with the request id. No response exists on that path,
/// and the log line names none.
#[tokio::test]
async fn an_observer_panic_on_the_abandon_path_is_caught_and_logged() {
    struct Panicking;
    impl RequestObserver for Panicking {
        fn on_response(&self, _: RequestRecord) {
            panic!("observer panic");
        }
    }
    let (state, _) = build_state_with(
        None,
        |account_id| {
            Arc::new(SwitchAuth {
                account_id,
                refuse: false,
            })
        },
        Some(Arc::new(Panicking)),
    )
    .await;
    let (logs, _guard) = crate::rate_limit::tests::capture_logs();
    abandon(&state);
    let text = logs.text();
    assert!(text.contains("request observer panicked"), "{text}");
    assert!(text.contains("request_id="), "{text}");
    assert!(!text.contains("response"), "{text}");
}

/// Poll one ListTables once, so the handler passes the pre-auth checks and
/// arms the guard, then drop it, as the runtime drops a request that is still
/// running when the runtime ends at a server stop.
fn abandon(state: &Arc<AppState>) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        "DynamoDB_20120810.ListTables"
            .parse()
            .expect("target header"),
    );
    let fut = super::handle_request(
        State(state.clone()),
        "/".parse().expect("uri"),
        axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 40002))),
        headers,
        Ok(Bytes::from("{}")),
    );
    // Poll once so the handler passes the pre-auth checks and arms the guard,
    // then drop the future before it ends.
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    let polled = fut.as_mut().poll(&mut cx);
    assert!(
        polled.is_pending(),
        "the in-memory engine yields at least once before answering, so the request is in flight after one poll"
    );
    drop(fut);
}

/// A request whose handler panics gets no record: the guard does not call the
/// observer while the thread unwinds.
#[tokio::test]
async fn a_request_whose_handler_panics_is_not_recorded() {
    let observer = Arc::new(Recording::default());
    let installed: Arc<dyn RequestObserver> = Arc::clone(&observer) as Arc<dyn RequestObserver>;
    let (state, _) = build_state_with(None, |_| Arc::new(PanickingAuth), Some(installed)).await;
    let served = tokio::spawn(async move { fire(&state, "ListTables", &json!({})).await }).await;
    assert!(served.expect_err("the handler panicked").is_panic());
    assert!(observer.records().is_empty(), "{:?}", observer.records());
}

#[tokio::test]
async fn without_an_observer_the_request_is_served_as_before() {
    let (state, _) = build_state_with(
        None,
        |account_id| {
            Arc::new(SwitchAuth {
                account_id,
                refuse: false,
            })
        },
        None,
    )
    .await;
    let (status, _) = fire(&state, "ListTables", &json!({})).await;
    assert_eq!(status, 200);
}
