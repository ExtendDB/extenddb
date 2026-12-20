// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! `start_server` driven over a loopback socket: an extension router is
//! mounted behind the security layer by the server's own wiring, the built-in
//! routes answer the same with an extension mounted, the extension body limit
//! is axum's default, and a request whose client goes away mid-flight runs to
//! its end and reaches the observer once, with the server still serving when
//! the observer panics in that call.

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

/// Records every call, then panics when `panic_if` holds for the record.
#[derive(Default)]
struct Recording {
    records: Mutex<Vec<RequestRecord>>,
    panic_if: Option<PanicIf>,
}

/// The records a [`Recording`] panics on.
type PanicIf = fn(&RequestRecord) -> bool;

impl RequestObserver for Recording {
    fn on_response(&self, record: RequestRecord) {
        let panics = self.panic_if.is_some_and(|test| test(&record));
        self.records.lock().unwrap().push(record);
        if panics {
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
    serve_with_tabs(extensions, Vec::new(), observer, auth_delay_ms).await
}

/// Credentials of the admin seeded on the fixture's catalog for the console
/// tab tests.
const ADMIN_NAME: &str = "tab-admin";
const ADMIN_PASSWORD: &str = "tab-admin-password-1";

/// `serve` with console tabs; the fixture's catalog gets one admin so a test
/// can log in to the console.
async fn serve_with_tabs(
    extensions: Vec<(String, Router)>,
    tabs: Vec<crate::extensions::ConsoleTab>,
    observer: Option<Arc<Recording>>,
    auth_delay_ms: u64,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let state = fixture(observer, auth_delay_ms).await;
    if !tabs.is_empty() {
        let hash = crate::management::password::hash_password(ADMIN_PASSWORD.to_owned())
            .await
            .expect("bcrypt");
        state
            .catalog_store
            .as_ref()
            .expect("fixture has a catalog store")
            .create_admin(ADMIN_NAME, &hash)
            .await
            .expect("seed admin");
    }
    start(state, extensions, tabs).await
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

/// Bind `127.0.0.1:0` and spawn `start_server` with `state`, the given
/// extension routers and the given console tabs. `start_server` runs until a
/// signal, so the caller aborts the returned task.
async fn start(
    state: Arc<AppState>,
    extensions: Vec<(String, Router)>,
    tabs: Vec<crate::extensions::ConsoleTab>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let state = Arc::try_unwrap(state)
        .ok()
        .expect("the fixture holds the only reference");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let task = tokio::spawn(async move {
        crate::start_server(listener, state, None, None, extensions, tabs)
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

    // Body limits: an extension route is bounded by axum's default (2 MiB);
    // the request handler at `/` by the 16 MiB DynamoDB limit. The body is one
    // byte past the default, so the extension route refuses it only after it
    // has read the last byte: the client has no write left to fail, and the
    // server closes with no unread bytes, so the close sends no reset.
    let past_default = vec![b'a'; 2 * 1024 * 1024 + 1];
    let echo = raw(addr, &post_req("/_probe/echo", "", &past_default)).await;
    assert_eq!(echo.status, 413, "{}", echo.body);
    // A body of exactly the default is accepted. With a lower limit, the
    // route would refuse the body above before it reads the last byte.
    let at_default = vec![b'a'; 2 * 1024 * 1024];
    let echo = raw(addr, &post_req("/_probe/echo", "", &at_default)).await;
    assert_eq!(echo.status, 200, "{}", echo.body);
    let root = raw(addr, &post_req("/", "", &past_default)).await;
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

/// A request whose client goes away before the response runs to its end on a
/// task of its own and is recorded once, with the status of the response the
/// client did not read, and the server answers the next request. In the
/// second row the observer panics on every record, and the server goes on
/// serving.
#[tokio::test]
async fn a_client_that_goes_away_mid_request_is_recorded_once_with_the_status_built() {
    let rows: [Option<PanicIf>; 2] = [None, Some(|r| r.operation == "ListTables")];
    for panic_if in rows {
        let observer = Arc::new(Recording {
            panic_if,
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
        assert_eq!(records[0].status, 200);
        assert_eq!(records[0].operation, "ListTables");
        assert!(records[0].account_id.is_some(), "{records:?}");

        let next = raw(addr, &list).await;
        assert_eq!(next.status, 200, "observer panics: {}", panic_if.is_some());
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
        panic_if: Some(|r| r.operation == "UpdateItem"),
        ..Recording::default()
    });
    let state = fixture(Some(observer.clone()), 0).await;
    create_table(&state, "counter", json!({"BillingMode": "PAY_PER_REQUEST"})).await;
    let (addr, task) = start(state, Vec::new(), Vec::new()).await;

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
    let (addr, task) = start(
        state,
        vec![("/_probe".to_owned(), probe_router())],
        Vec::new(),
    )
    .await;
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
    let mut state = fixture(None, 0).await;
    Arc::get_mut(&mut state)
        .expect("the fixture holds the only reference")
        .request_timeout = std::time::Duration::from_millis(300);
    let (addr, task) = start(
        state,
        vec![("/_probe".to_owned(), probe_router())],
        Vec::new(),
    )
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

/// A tab page that renders the console layout from the identity the session
/// check inserted, so the test can read the navigation bar, plus a POST route
/// that answers with a field of its form. The session check refuses a POST
/// without the session's CSRF token before the route runs.
fn tab_router() -> Router {
    #[derive(serde::Deserialize)]
    struct Act {
        x: String,
    }
    Router::new()
        .route(
            "/",
            get(
                |identity: axum::Extension<crate::console::ConsoleIdentity>| async move {
                    let nav = crate::console::html::nav_bar(
                        &crate::console::html::NavIdentity {
                            label: identity.label.clone(),
                            is_admin: identity.is_admin,
                        },
                        &identity.tabs,
                    );
                    axum::response::Html(crate::console::html::layout_with_version_csrf(
                        "Chaos",
                        &nav,
                        &format!(
                            "<p id=\"who\">{}</p><p id=\"admin\">{}</p>",
                            crate::console::html::escape(&identity.label),
                            identity.is_admin
                        ),
                        Some(&identity.version_info),
                        &identity.csrf_token,
                    ))
                },
            ),
        )
        .route(
            "/act",
            post(|axum::Form(form): axum::Form<Act>| async move { format!("acted x={}", form.x) }),
        )
}

/// Log in to the console as the seeded admin and return the session cookie.
async fn login(addr: SocketAddr) -> String {
    let body = format!("username={ADMIN_NAME}&password={ADMIN_PASSWORD}");
    let reply = raw(
        addr,
        &post_req(
            "/console/login",
            "Content-Type: application/x-www-form-urlencoded\r\n",
            body.as_bytes(),
        ),
    )
    .await;
    assert_eq!(reply.status, 303, "{}", reply.body);
    let cookie = reply.header("set-cookie").expect("session cookie set");
    cookie.split(';').next().expect("cookie pair").to_owned()
}

fn post_req_with_cookie(path: &str, cookie: &str, body: &[u8]) -> Vec<u8> {
    let mut v = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nCookie: {cookie}\r\n\
         Content-Type: application/x-www-form-urlencoded\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    v.extend_from_slice(body);
    v
}

fn get_req_with_cookie(path: &str, cookie: &str) -> Vec<u8> {
    format!(
        "GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nCookie: {cookie}\r\n\r\n"
    )
    .into_bytes()
}

#[tokio::test]
async fn a_console_tab_is_behind_the_session_check_and_listed_in_the_nav_bar() {
    // The label carries the characters the bar must escape.
    let tabs = vec![crate::extensions::ConsoleTab {
        label: r#"Chaos <b>&"x"</b>"#.to_owned(),
        slug: "chaos".to_owned(),
        router: tab_router(),
    }];
    const ESCAPED_LINK: &str =
        r#"<a href="/console/chaos">Chaos &lt;b&gt;&amp;&quot;x&quot;&lt;/b&gt;</a>"#;
    let (addr, task) = serve_with_tabs(Vec::new(), tabs, None, 0).await;

    // Without a session: the page, a non-route under it and the slash form
    // all redirect to the login page, as a built-in page does; an unmounted
    // slug is 404, as an unknown console path is.
    for (path, status) in [
        ("/console/chaos", 303),
        ("/console/chaos/other", 303),
        ("/console/chaos/", 303),
        ("/console/accounts", 303),
        ("/console/nothere", 404),
    ] {
        let r = raw(addr, &get_req(path)).await;
        assert_eq!(r.status, status, "{path}: {}", r.body);
        let location = (status == 303).then_some("/console/login");
        assert_eq!(r.header("location"), location, "{path}");
    }

    let cookie = login(addr).await;

    // With a session: the page renders inside the console layout with the
    // admin's label and the tab in the navigation bar; the slash form
    // redirects to the page; a non-route under the tab is 404.
    let page = raw(addr, &get_req_with_cookie("/console/chaos", &cookie)).await;
    assert_eq!(page.status, 200, "{}", page.body);
    assert!(page.body.contains("<nav>"), "{}", page.body);
    assert!(page.body.contains(ESCAPED_LINK), "{}", page.body);
    assert!(!page.body.contains("<b>&\"x\"</b>"), "{}", page.body);
    assert!(
        page.body.contains(r#"<p id="who">Admin: tab-admin</p>"#),
        "{}",
        page.body
    );
    for (name, value) in SECURITY {
        assert_eq!(page.header(name), Some(value), "tab page carries {name}");
    }
    assert!(
        !page.body.contains("Self-signed TLS certificate"),
        "the tab footer is the logged-in pages' footer: {}",
        page.body
    );
    assert!(
        page.body.contains(r#"<p id="admin">true</p>"#),
        "{}",
        page.body
    );

    // The page's meta tag carries the session's CSRF token; a POST with it
    // reaches the route with its form, a POST without it is refused before
    // the route as the built-in pages refuse it.
    let token = page
        .body
        .split(r#"name="csrf-token" content=""#)
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("csrf meta tag")
        .to_owned();
    let act = raw(
        addr,
        &post_req_with_cookie(
            "/console/chaos/act",
            &cookie,
            format!("_csrf={token}&x=1").as_bytes(),
        ),
    )
    .await;
    assert_eq!(act.status, 200, "{}", act.body);
    assert_eq!(act.body, "acted x=1");
    let refused = raw(
        addr,
        &post_req_with_cookie("/console/chaos/act", &cookie, b"x=1"),
    )
    .await;
    assert_eq!(refused.status, 403, "{}", refused.body);
    assert_eq!(refused.body, "CSRF token mismatch");
    let no_session = raw(addr, &post_req("/console/chaos/act", "", b"x=1")).await;
    assert_eq!(no_session.status, 303, "{}", no_session.body);
    assert_eq!(no_session.header("location"), Some("/console/login"));

    let slash = raw(addr, &get_req_with_cookie("/console/chaos/", &cookie)).await;
    assert_eq!(slash.status, 308, "{}", slash.body);
    assert_eq!(slash.header("location"), Some("/console/chaos"));

    let missing = raw(addr, &get_req_with_cookie("/console/chaos/other", &cookie)).await;
    assert_eq!(missing.status, 404, "{}", missing.body);

    // A built-in console page lists the tab too.
    let home = raw(addr, &get_req_with_cookie("/console", &cookie)).await;
    assert_eq!(home.status, 200, "{}", home.body);
    assert!(home.body.contains(ESCAPED_LINK), "{}", home.body);

    // The tab page gets the console's Content-Security-Policy, as the
    // built-in page does.
    let policy = home.header("content-security-policy");
    assert!(
        policy.is_some_and(|p| p.contains("script-src 'self'")),
        "{policy:?}"
    );
    assert_eq!(page.header("content-security-policy"), policy);

    // The fixture runs in developer mode, where the host guard answers a
    // browser request for a foreign host before the session check. A tab
    // path gets the answer a built-in console page gets.
    let foreign = |path: &str| {
        format!(
            "GET {path} HTTP/1.1\r\nHost: rebind.example\r\nOrigin: http://rebind.example\r\n\
             Cookie: {cookie}\r\nConnection: close\r\n\r\n"
        )
        .into_bytes()
    };
    let tab_refused = raw(addr, &foreign("/console/chaos")).await;
    assert_eq!(tab_refused.status, 403, "{}", tab_refused.body);
    assert!(
        tab_refused.body.contains("Request refused"),
        "{}",
        tab_refused.body
    );
    let built_in_refused = raw(addr, &foreign("/console/accounts")).await;
    assert_eq!(
        normalised(&tab_refused, addr),
        normalised(&built_in_refused, addr)
    );

    task.abort();
}

#[tokio::test]
async fn without_tabs_the_console_nav_bar_and_routes_are_unchanged() {
    let (addr, task) = serve_with_tabs(Vec::new(), Vec::new(), None, 0).await;
    // No tab mounted: an unmatched console path gets the server's own 404,
    // the answer an unmatched path outside the console gets, headers
    // included (HEAD carries no content-length).
    for method in ["GET", "HEAD"] {
        let request = |path: &str| {
            format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")
                .into_bytes()
        };
        let console = raw(addr, &request("/console/chaos")).await;
        assert_eq!(console.status, 404, "{method}: {}", console.body);
        let outside = raw(addr, &request("/nope")).await;
        assert_eq!(
            normalised(&console, addr),
            normalised(&outside, addr),
            "{method}"
        );
    }
    let login_page = raw(addr, &get_req("/console/login")).await;
    assert_eq!(login_page.status, 200);
    assert!(!login_page.body.contains("/console/chaos"));
    task.abort();
}

/// `start_server` refuses a bad console tab slug and a bad extension prefix
/// with the error naming the cause, before it serves a request; the checks
/// run in `start_server` itself, not only in `cmd_serve`, so a caller that
/// embeds the server gets them too.
#[tokio::test]
async fn start_server_refuses_a_reserved_slug_and_a_reserved_prefix_before_serving() {
    for (extensions, tabs, expected) in [
        (
            Vec::new(),
            vec![crate::extensions::ConsoleTab {
                label: "Login".to_owned(),
                slug: "login".to_owned(),
                router: tab_router(),
            }],
            "console tab slug 'login' is a built-in console route",
        ),
        (
            vec![("/health/live".to_owned(), probe_router())],
            Vec::new(),
            "extension router prefix '/health/live' collides with '/health'",
        ),
    ] {
        let state = fixture(None, 0).await;
        let state = Arc::try_unwrap(state)
            .ok()
            .expect("the fixture holds the only reference");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let err = crate::start_server(listener, state, None, None, extensions, tabs)
            .await
            .expect_err("start_server refuses");
        assert_eq!(err.to_string(), expected);
    }
}
