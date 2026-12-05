// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! `start_server` driven over a loopback socket: an extension router is
//! mounted behind the security layer by the server's own wiring, the built-in
//! routes answer the same with an extension mounted, the extension body limit
//! is axum's default, and a request the client abandons mid-flight reaches the
//! observer once with status 0, with the server still serving when the
//! observer panics in that call.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::routing::{get, post};
use extenddb_auth::{AuthIdentity, AuthProvider};
use extenddb_core::error::DynamoDbError;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use serde_json::{Value, json};

use super::throttle_wire_tests::{build_state_with, create_table};
use crate::AppState;
use crate::extensions::{RequestObserver, RequestRecord};

/// Records every call. With `panic_on_abandon` it then panics on the record
/// of an abandoned request (status 0), which the server reports from a drop,
/// and with `panic_on_operation` on every record of that operation.
#[derive(Default)]
struct Recording {
    records: Mutex<Vec<RequestRecord>>,
    panic_on_abandon: bool,
    panic_on_operation: Option<&'static str>,
}

impl RequestObserver for Recording {
    fn on_response(&self, record: RequestRecord) {
        let abandoned = record.status == 0;
        let named = self.panic_on_operation == Some(record.operation.as_str());
        self.records.lock().unwrap().push(record);
        if (abandoned && self.panic_on_abandon) || named {
            panic!("observer panic");
        }
    }
}

/// The fixture's stub with an optional delay, so a client can go away while
/// the request is inside authentication.
struct SlowAuth {
    account_id: String,
    delay_ms: u64,
}

#[async_trait::async_trait]
impl AuthProvider for SlowAuth {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<AuthIdentity, DynamoDbError> {
        if self.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
        }
        Ok(AuthIdentity::User {
            account_id: self.account_id.clone(),
            user_name: "dev".to_owned(),
        })
    }
}

struct Reply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Reply {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// One HTTP/1.1 exchange over a fresh connection with `Connection: close`.
async fn raw(addr: SocketAddr, request: &[u8]) -> Reply {
    try_raw(addr, request).await.expect("a response")
}

/// As [`raw`], or `None` when the server closes the connection without a
/// response.
async fn try_raw(addr: SocketAddr, request: &[u8]) -> Option<Reply> {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(request).await.expect("write");
    let mut buf = Vec::new();
    if s.read_to_end(&mut buf).await.is_err() || buf.is_empty() {
        return None;
    }
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").expect("head and body");
    let mut lines = head.lines();
    let status: u16 = lines
        .next()
        .expect("status line")
        .split_whitespace()
        .nth(1)
        .expect("status")
        .parse()
        .expect("status number");
    let mut headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    headers.sort();
    let chunked = headers
        .iter()
        .any(|(k, v)| k == "transfer-encoding" && v == "chunked");
    let body = if chunked {
        let mut out = String::new();
        let mut rest = body;
        loop {
            let (size, after) = rest.split_once("\r\n").expect("chunk size");
            let n = usize::from_str_radix(size.trim(), 16).expect("hex");
            if n == 0 {
                break;
            }
            out.push_str(&after[..n]);
            rest = &after[n + 2..];
        }
        out
    } else {
        body.to_owned()
    };
    Some(Reply {
        status,
        headers,
        body,
    })
}

fn get_req(path: &str) -> Vec<u8> {
    format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").into_bytes()
}

fn post_req(path: &str, extra: &str, body: &[u8]) -> Vec<u8> {
    let mut v = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n{extra}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    v.extend_from_slice(body);
    v
}

/// Build the fixture state and spawn `start_server` with the given extension
/// routers, as [`start`] does.
async fn serve(
    extensions: Vec<(String, Router)>,
    observer: Option<Arc<Recording>>,
    auth_delay_ms: u64,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    start(fixture(observer, auth_delay_ms).await, extensions, |_| {}).await
}

/// The fixture state with the stub authentication and `observer`.
async fn fixture(observer: Option<Arc<Recording>>, auth_delay_ms: u64) -> Arc<AppState> {
    let installed = observer.map(|o| o as Arc<dyn RequestObserver>);
    let (state, _) = build_state_with(
        None,
        move |account_id| {
            Arc::new(SlowAuth {
                account_id,
                delay_ms: auth_delay_ms,
            })
        },
        installed,
    )
    .await;
    state
}

/// Bind `127.0.0.1:0` and spawn `start_server` with `state`, changed by
/// `tune`, and the given extension routers. `start_server` runs until a
/// signal, so the caller aborts the returned task.
async fn start(
    state: Arc<AppState>,
    extensions: Vec<(String, Router)>,
    tune: impl FnOnce(&mut AppState),
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let mut state = Arc::try_unwrap(state)
        .ok()
        .expect("the fixture holds the only reference");
    tune(&mut state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        crate::start_server(listener, state, None, None, extensions)
            .await
            .expect("start_server");
    });
    for _ in 0..50 {
        if TcpStream::connect(addr).await.is_ok() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    (addr, task)
}

fn probe_router() -> Router {
    Router::new().route("/", get(|| async { "probe" })).route(
        "/echo",
        post(|body: Bytes| async move { body.len().to_string() }),
    )
}

const SECURITY: [(&str, &str); 3] = [
    ("x-content-type-options", "nosniff"),
    ("x-frame-options", "DENY"),
    ("referrer-policy", "strict-origin-when-cross-origin"),
];

#[tokio::test]
async fn start_server_mounts_extensions_behind_the_security_layer() {
    let (addr, task) = serve(vec![("/_probe".to_owned(), probe_router())], None, 0).await;

    let probe = raw(addr, &get_req("/_probe")).await;
    assert_eq!(probe.status, 200, "{}", probe.body);
    assert_eq!(probe.body, "probe");
    for (name, value) in SECURITY {
        assert_eq!(
            probe.header(name),
            Some(value),
            "extension response carries {name}"
        );
    }

    let health = raw(addr, &get_req("/health")).await;
    assert_eq!(health.status, 200);
    assert!(health.body.contains("healthy"), "{}", health.body);
    for (name, value) in SECURITY {
        assert_eq!(health.header(name), Some(value));
    }

    // Body limits: an extension route is bounded by axum's default (2 MB);
    // the request handler at `/` by the 16 MB DynamoDB limit.
    let three_mb = vec![b'a'; 3 * 1024 * 1024];
    let echo = raw(addr, &post_req("/_probe/echo", "", &three_mb)).await;
    assert_eq!(echo.status, 413, "{}", echo.body);
    let root = raw(addr, &post_req("/", "", &three_mb)).await;
    assert_eq!(root.status, 400, "{}", root.body);
    assert!(
        root.body.contains("MissingAuthenticationToken"),
        "{}",
        root.body
    );
    let small = raw(addr, &post_req("/_probe/echo", "", b"hello")).await;
    assert_eq!(small.status, 200);
    assert_eq!(small.body, "5");
    // The layers in front of every route cover an extension route too:
    // `post_req` sends one `Host` header, so this request carries two.
    let dup = raw(addr, &post_req("/_probe/echo", "Host: other\r\n", b"x")).await;
    assert_eq!(dup.status, 400, "{}", dup.body);

    task.abort();
}

/// Status, headers and body with the volatile parts normalised: request id,
/// crc32, `date`, cookie values and the listen address in the console footer.
fn normalised(reply: &Reply, addr: SocketAddr) -> String {
    let mut h: Vec<String> = reply
        .headers
        .iter()
        .map(|(k, v)| match k.as_str() {
            "x-amzn-requestid" => format!("{k}: RID"),
            "x-amz-crc32" => format!("{k}: CRC"),
            "date" => format!("{k}: DATE"),
            "set-cookie" => format!("{k}: {}", v.split('=').next().unwrap_or("")),
            _ => format!("{k}: {v}"),
        })
        .collect();
    h.sort();
    let mut body = reply.body.replace(&addr.to_string(), "ADDR");
    if let Some(rid) = reply.header("x-amzn-requestid") {
        body = body.replace(rid, "RID");
    }
    format!("status={}\n{}\nbody={body}\n", reply.status, h.join("\n"))
}

#[tokio::test]
async fn built_in_routes_answer_the_same_with_an_extension_mounted() {
    let (plain_addr, plain) = serve(Vec::new(), None, 0).await;
    let (ext_addr, ext) = serve(vec![("/_x".to_owned(), probe_router())], None, 0).await;

    let list = post_req("/", "X-Amz-Target: DynamoDB_20120810.ListTables\r\n", b"{}");
    let requests: Vec<(&str, Vec<u8>)> = vec![
        ("GET /console/", get_req("/console/")),
        ("GET /console", get_req("/console")),
        ("GET /console/login", get_req("/console/login")),
        ("GET /console/nope", get_req("/console/nope")),
        ("GET /management/accounts", get_req("/management/accounts")),
        ("GET /management", get_req("/management")),
        ("GET /health", get_req("/health")),
        ("GET /metrics", get_req("/metrics")),
        ("GET /nope", get_req("/nope")),
        ("GET /", get_req("/")),
        ("POST / ListTables", list),
    ];
    for (name, req) in &requests {
        let a = normalised(&raw(plain_addr, req).await, plain_addr);
        let b = normalised(&raw(ext_addr, req).await, ext_addr);
        assert_eq!(a, b, "{name} differs with an extension mounted");
    }
    assert_eq!(raw(plain_addr, &get_req("/_x")).await.status, 404);
    assert_eq!(raw(ext_addr, &get_req("/_x")).await.status, 200);

    plain.abort();
    ext.abort();
}

/// A client that goes away mid-request is recorded once with status 0, and
/// the server answers the next request. In the second row the observer
/// panics on that record, inside the guard's `Drop`: the panic ends only the
/// abandoned connection's task.
#[tokio::test]
async fn a_client_that_goes_away_mid_request_is_recorded_once_with_status_zero() {
    for panic_on_abandon in [false, true] {
        let observer = Arc::new(Recording {
            panic_on_abandon,
            ..Recording::default()
        });
        let (addr, task) = serve(Vec::new(), Some(observer.clone()), 400).await;

        let list = post_req("/", "X-Amz-Target: DynamoDB_20120810.ListTables\r\n", b"{}");
        let mut s = TcpStream::connect(addr).await.expect("connect");
        s.write_all(&list).await.expect("write");
        // hyper has read the request and the handler is inside authentication.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(s);
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;

        let records = observer.records.lock().unwrap().clone();
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].status, 0);
        assert_eq!(records[0].operation, "ListTables");
        assert_eq!(records[0].account_id, None);

        let next = raw(addr, &list).await;
        assert_eq!(next.status, 200, "panic_on_abandon {panic_on_abandon}");
        assert_eq!(observer.records.lock().unwrap().len(), 2);

        task.abort();
    }
}

/// A panicking observer does not close the connection of a request that
/// applied a write. The client gets 200, so it does not send the write again.
/// The client here retries on a connection closed without a response, as an
/// SDK does: boto3 with `max_attempts=3` sends up to four attempts.
#[tokio::test]
async fn a_panicking_observer_does_not_make_the_client_repeat_an_applied_write() {
    let observer = Arc::new(Recording {
        panic_on_operation: Some("UpdateItem"),
        ..Recording::default()
    });
    let state = fixture(Some(observer.clone()), 0).await;
    create_table(&state, "counter", json!({"BillingMode": "PAY_PER_REQUEST"})).await;
    let (addr, task) = start(state, Vec::new(), |_| {}).await;

    let add = post_req(
        "/",
        "X-Amz-Target: DynamoDB_20120810.UpdateItem\r\n",
        br#"{"TableName":"counter","Key":{"pk":{"S":"c"}},"UpdateExpression":"ADD c :one","ExpressionAttributeValues":{":one":{"N":"1"}}}"#,
    );
    let mut attempts = 0;
    let mut reply = None;
    while reply.is_none() && attempts < 4 {
        attempts += 1;
        reply = try_raw(addr, &add).await;
    }
    let get = post_req(
        "/",
        "X-Amz-Target: DynamoDB_20120810.GetItem\r\n",
        br#"{"TableName":"counter","Key":{"pk":{"S":"c"}}}"#,
    );
    let item: Value = serde_json::from_str(&raw(addr, &get).await.body).expect("json body");
    assert_eq!(item["Item"]["c"]["N"], "1", "after {attempts} attempts");
    let reply = reply.expect("the UpdateItem got a response");
    assert_eq!(reply.status, 200, "{}", reply.body);
    let updates = observer
        .records
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.operation == "UpdateItem")
        .count();
    assert_eq!((attempts, updates), (1, 1));

    task.abort();
}

/// The layer that answers `ServiceUnavailable` while the serving registration
/// is lost covers an extension route, as it covers the built-in routes.
#[tokio::test]
async fn an_extension_route_answers_service_unavailable_while_the_registration_is_lost() {
    let state = fixture(None, 0).await;
    let admission = state.admission.clone();
    let (addr, task) = start(state, vec![("/_probe".to_owned(), probe_router())], |_| {}).await;
    assert_eq!(raw(addr, &get_req("/_probe")).await.status, 200);

    admission.refuse();
    let refused = raw(addr, &get_req("/_probe")).await;
    assert_eq!(refused.status, 503, "{}", refused.body);
    assert_eq!(raw(addr, &get_req("/health")).await.status, 503);

    task.abort();
}

/// A request body that stops arriving on an extension route is answered when
/// the request body timeout passes, as on the built-in routes.
#[tokio::test]
async fn a_stalled_body_on_an_extension_route_ends_at_the_body_timeout() {
    let state = fixture(None, 0).await;
    let (addr, task) = start(state, vec![("/_probe".to_owned(), probe_router())], |s| {
        s.request_timeout = std::time::Duration::from_millis(300);
    })
    .await;
    let mut s = TcpStream::connect(addr).await.expect("connect");
    s.write_all(
        b"POST /_probe/echo HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Length: 10\r\n\r\nabc",
    )
    .await
    .expect("write");
    let mut buf = Vec::new();
    let read =
        tokio::time::timeout(std::time::Duration::from_secs(5), s.read_to_end(&mut buf)).await;
    assert!(
        read.is_ok(),
        "no answer 5 s into a stalled body, with a 300 ms timeout"
    );
    let text = String::from_utf8_lossy(&buf);
    assert!(text.starts_with("HTTP/1.1 400"), "{text}");
    assert!(text.contains("Failed to buffer the request body"), "{text}");

    task.abort();
}
