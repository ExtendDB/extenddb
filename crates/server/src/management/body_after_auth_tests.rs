// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Every management route that takes a body checks the caller before it reads
//! the body.
//!
//! A request without credentials gets the 401 of the routes without a body,
//! whatever its body, and the handler does not read that body. A caller that
//! is authenticated but not allowed gets its 403, also for a body that does
//! not parse. An admin still gets the answer of the body's parse error.
//!
//! These tests call the routes without the layer that reads and drops the
//! body of a refused request; `body_revocation_tests` covers that layer.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use extenddb_storage::management_store::ManagementStore;
use tower::ServiceExt;

use super::create_cached_created_at_tests::{ACCOUNT, ADMIN, Fixture, PASSWORD};
use crate::rate_limit::tests::peer;

const MISSING_FIELD: &str =
    "Failed to deserialize the JSON body into the target type: missing field";
const RAW_VALUE: &str = r#"{"$serde_json::private::RawValue": "{"}"#;
const NO_JSON_TYPE: &str = "Expected request with `Content-Type: application/json`";
const OVER_THE_LIMIT: &str = "Failed to buffer the request body: length limit exceeded";

/// How a route reads its body, which decides the admin's answer to a body
/// that does not parse.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Reads {
    /// A struct through `axum::Json`: 422 for a body of the wrong shape.
    Struct,
    /// A `serde_json::Value` through `axum::Json`: 422 for the body that
    /// `serde_json` refuses as a `Value`.
    Value,
    /// The raw bytes, parsed in the handler: 400 `Invalid request body`.
    Bytes,
    /// `axum::Json`, with every refusal answered 400.
    Json400,
}

/// Who may call a route: an admin only, or also the IAM user it names.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Callers {
    Admin,
    SelfService,
}

/// Every route of the management API that takes a body.
pub(super) const ROUTES: &[(&str, &str, Reads, Callers)] = &[
    ("POST", "/admins", Reads::Struct, Callers::Admin),
    (
        "PUT",
        "/admins/root/password",
        Reads::Struct,
        Callers::Admin,
    ),
    ("POST", "/accounts", Reads::Struct, Callers::Admin),
    (
        "POST",
        "/accounts/123456789012/users",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/users/alice/tags",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "DELETE",
        "/accounts/123456789012/users/alice/tags",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "POST",
        "/accounts/123456789012/users/alice/access-keys/import",
        Reads::Struct,
        Callers::SelfService,
    ),
    (
        "PUT",
        "/accounts/123456789012/users/alice/password",
        Reads::Struct,
        Callers::SelfService,
    ),
    (
        "POST",
        "/accounts/123456789012/groups",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "POST",
        "/accounts/123456789012/groups/g/members",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "POST",
        "/accounts/123456789012/roles",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/roles/r/tags",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "DELETE",
        "/accounts/123456789012/roles/r/tags",
        Reads::Struct,
        Callers::Admin,
    ),
    (
        "POST",
        "/accounts/123456789012/roles/r/assume",
        Reads::Bytes,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/users/alice/policy/p",
        Reads::Value,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/groups/g/policy/p",
        Reads::Value,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/roles/r/policy/p",
        Reads::Value,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/users/alice/permissions-boundary",
        Reads::Value,
        Callers::Admin,
    ),
    (
        "PUT",
        "/accounts/123456789012/roles/r/permissions-boundary",
        Reads::Value,
        Callers::Admin,
    ),
    (
        "PUT",
        "/settings/control_plane_delay_seconds",
        Reads::Struct,
        Callers::Admin,
    ),
    ("POST", "/cache/invalidate", Reads::Json400, Callers::Admin),
];

/// A body that sets `read` when the server polls it for data.
fn watched(text: String, read: Arc<AtomicBool>) -> Body {
    let mut chunk = Some(Bytes::from(text));
    Body::from_stream(futures::stream::poll_fn(move |_| {
        read.store(true, Ordering::SeqCst);
        std::task::Poll::Ready(chunk.take().map(Ok::<_, std::io::Error>))
    }))
}

/// A JSON body 8 bytes over the 2 MiB body limit.
fn over_the_limit() -> String {
    format!("{{\"x\":\"{}\"}}", "a".repeat(2 * 1024 * 1024))
}

/// A JSON array nested `depth` levels deep inside the member `x`.
fn deep(depth: usize) -> String {
    format!("{{\"x\":{}{}}}", "[".repeat(depth), "]".repeat(depth))
}

fn basic(user: &str) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{PASSWORD}"));
    format!("Basic {encoded}")
}

struct Answer {
    status: StatusCode,
    www_authenticate: Option<String>,
    text: String,
    body_read: bool,
    /// The answer carries the mark of a route that takes a body.
    takes_body: bool,
}

/// Send `body` to `method path` through the management routes, from `ip`,
/// with `authorization` when it is given.
async fn send(
    f: &Fixture,
    ip: &str,
    (method, path): (&str, &str),
    authorization: Option<&str>,
    content_type: Option<&str>,
    body: String,
) -> Answer {
    let read = Arc::new(AtomicBool::new(false));
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(value) = authorization {
        builder = builder.header(header::AUTHORIZATION, value);
    }
    if let Some(value) = content_type {
        builder = builder.header(header::CONTENT_TYPE, value);
    }
    let mut request = builder.body(watched(body, read.clone())).expect("request");
    let addr: SocketAddr = peer(ip);
    request.extensions_mut().insert(ConnectInfo(addr));
    let state = f.management_state_over(f.catalog.clone()).await;
    let response = super::routes()
        .with_state(state)
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let takes_body = super::body::marked_takes_body(&response);
    let www_authenticate = response
        .headers()
        .get(header::WWW_AUTHENTICATE)
        .map(|v| v.to_str().expect("ascii").to_owned());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    Answer {
        status,
        www_authenticate,
        text: String::from_utf8(bytes.to_vec()).expect("utf8"),
        body_read: read.load(Ordering::SeqCst),
        takes_body,
    }
}

/// The bodies an unchecked caller sends: the wrong shape, a body nested
/// deeper than any route accepts, text that is not JSON, and a body over the
/// 2 MiB body limit.
fn refused_bodies() -> Vec<(&'static str, String)> {
    vec![
        ("empty object", "{}".to_owned()),
        ("raw value", RAW_VALUE.to_owned()),
        ("deep", deep(2286)),
        ("not json", "{".to_owned()),
        ("over the limit", over_the_limit()),
    ]
}

#[tokio::test]
async fn a_request_without_credentials_gets_401_and_its_body_is_not_read() {
    let f = Fixture::new().await;
    for &(method, path, _, _) in ROUTES {
        for authorization in [None, Some("Bearer x")] {
            for content_type in [Some("application/json"), None] {
                for (shape, body) in refused_bodies() {
                    let case =
                        format!("{method} {path} {authorization:?} {content_type:?} {shape}");
                    let answer = send(
                        &f,
                        "198.51.100.40",
                        (method, path),
                        authorization,
                        content_type,
                        body,
                    )
                    .await;
                    assert_eq!(
                        answer.status,
                        StatusCode::UNAUTHORIZED,
                        "{case}: {}",
                        answer.text
                    );
                    let expected = if authorization.is_some() {
                        "Invalid Authorization scheme"
                    } else {
                        "Missing Authorization header"
                    };
                    assert_eq!(answer.text, expected, "{case}");
                    assert_eq!(
                        answer.www_authenticate.as_deref(),
                        Some("Basic realm=\"extenddb\""),
                        "{case}"
                    );
                    assert!(!answer.body_read, "{case}: the body was read");
                }
            }
        }
    }
}

/// An IAM user is refused an admin route, and another user's self-service
/// route, with 403 before the body is read.
#[tokio::test]
async fn an_iam_user_without_permission_gets_403_and_its_body_is_not_read() {
    let f = Fixture::new().await;
    f.catalog
        .create_user(ACCOUNT, "bob", Some(&f.admin_hash))
        .await
        .expect("create bob");
    let bob = basic(&format!("{ACCOUNT}/bob"));
    for &(method, path, _, callers) in ROUTES {
        let expected = match callers {
            Callers::Admin => "Admin access required",
            Callers::SelfService => "Access denied",
        };
        for (shape, body) in refused_bodies() {
            let case = format!("{method} {path} {shape}");
            let answer = send(
                &f,
                "198.51.100.41",
                (method, path),
                Some(&bob),
                Some("application/json"),
                body,
            )
            .await;
            assert_eq!(
                answer.status,
                StatusCode::FORBIDDEN,
                "{case}: {}",
                answer.text
            );
            assert_eq!(answer.text, expected, "{case}");
            assert!(!answer.body_read, "{case}: the body was read");
        }
    }
}

/// An admin still gets the answer of a body that does not parse, of a body
/// over the body limit, and of a body sent without a JSON `Content-Type`.
#[tokio::test]
async fn an_admin_still_gets_the_parse_error_of_the_body() {
    let f = Fixture::new().await;
    let admin = basic(ADMIN);
    for &(method, path, reads, _) in ROUTES {
        let body = match reads {
            Reads::Value => RAW_VALUE.to_owned(),
            _ => "{}".to_owned(),
        };
        let answer = send(
            &f,
            "198.51.100.42",
            (method, path),
            Some(&admin),
            Some("application/json"),
            body,
        )
        .await;
        let case = format!("{method} {path}");
        assert!(answer.body_read, "{case}: the body was not read");
        let (status, prefix) = match reads {
            Reads::Struct => (StatusCode::UNPROCESSABLE_ENTITY, MISSING_FIELD),
            Reads::Value => (
                StatusCode::UNPROCESSABLE_ENTITY,
                "Failed to deserialize the JSON body into the target type: \
                 EOF while parsing an object at line 1 column 1",
            ),
            Reads::Bytes => (
                StatusCode::BAD_REQUEST,
                "Invalid request body: missing field `caller_arn`",
            ),
            Reads::Json400 => (
                StatusCode::BAD_REQUEST,
                "Failed to deserialize the JSON body into the target type: \
                 missing field `scope`",
            ),
        };
        assert_eq!(answer.status, status, "{case}: {}", answer.text);
        assert!(answer.text.starts_with(prefix), "{case}: {}", answer.text);

        // A body over the 2 MiB limit is refused, by `json` and by `bytes`.
        let answer = send(
            &f,
            "198.51.100.42",
            (method, path),
            Some(&admin),
            Some("application/json"),
            over_the_limit(),
        )
        .await;
        let status = match reads {
            Reads::Json400 => StatusCode::BAD_REQUEST,
            _ => StatusCode::PAYLOAD_TOO_LARGE,
        };
        assert_eq!(
            answer.status, status,
            "{case} over the limit: {}",
            answer.text
        );
        assert_eq!(answer.text, OVER_THE_LIMIT, "{case} over the limit");

        if reads == Reads::Bytes {
            continue; // reads any Content-Type
        }
        let answer = send(
            &f,
            "198.51.100.42",
            (method, path),
            Some(&admin),
            None,
            "{}".to_owned(),
        )
        .await;
        let status = match reads {
            Reads::Json400 => StatusCode::BAD_REQUEST,
            _ => StatusCode::UNSUPPORTED_MEDIA_TYPE,
        };
        assert_eq!(answer.status, status, "{case} without a Content-Type");
        assert_eq!(answer.text, NO_JSON_TYPE, "{case} without a Content-Type");
    }
}

/// The IAM user a self-service route names still gets the parse error of
/// its body.
#[tokio::test]
async fn the_named_iam_user_still_gets_the_parse_error_of_the_body() {
    let f = Fixture::new().await;
    f.catalog
        .create_user(ACCOUNT, "alice", Some(&f.admin_hash))
        .await
        .expect("create alice");
    let alice = basic(&format!("{ACCOUNT}/alice"));
    for &(method, path, _, callers) in ROUTES {
        if callers != Callers::SelfService {
            continue;
        }
        let answer = send(
            &f,
            "198.51.100.43",
            (method, path),
            Some(&alice),
            Some("application/json"),
            "{}".to_owned(),
        )
        .await;
        assert_eq!(
            answer.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{method} {path}: {}",
            answer.text
        );
        assert!(
            answer.text.starts_with(MISSING_FIELD),
            "{method} {path}: {}",
            answer.text
        );
    }
}

/// The routes of [`super::routes`], as `(method, path)`, read from its
/// source: each `.route("path", method(handler))`, the method router
/// optionally wrapped in `with_body(...)`.
fn router_routes() -> Vec<(String, String)> {
    let source = include_str!("mod.rs");
    let start = source
        .find("fn routes() -> Router")
        .expect("fn routes in mod.rs");
    let end = start + source[start..].find("\n}\n").expect("end of fn routes");
    let body = &source[start..end];
    let mut routes = Vec::new();
    for call in body.split(".route(").skip(1) {
        let mut quoted = call.splitn(3, '"');
        let _ = quoted.next();
        let path = quoted.next().expect("a quoted path").to_owned();
        let rest = quoted.next().expect("a method router");
        let rest = rest.trim_start_matches([',', ' ', '\n']);
        let rest = rest.strip_prefix("with_body(").unwrap_or(rest);
        let method = rest
            .split('(')
            .next()
            .expect("a method")
            .to_ascii_uppercase();
        assert!(
            ["GET", "POST", "PUT", "DELETE"].contains(&method.as_str()),
            "{path}: {method}"
        );
        routes.push((method, path));
    }
    assert_eq!(
        routes.len(),
        body.matches(".route(").count(),
        "every route was read"
    );
    routes
}

/// Whether the concrete `path` is an instance of the route `pattern`.
fn matches_route(pattern: &str, path: &str) -> bool {
    let (pattern, path): (Vec<_>, Vec<_>) =
        (pattern.split('/').collect(), path.split('/').collect());
    pattern.len() == path.len()
        && pattern
            .iter()
            .zip(&path)
            .all(|(p, s)| p == s || (p.starts_with('{') && p.ends_with('}')))
}

/// A concrete path for the route `pattern`: the one in [`ROUTES`] when it
/// lists the route, else each parameter replaced by a name.
fn concrete(method: &str, pattern: &str) -> String {
    if let Some(&(_, path, _, _)) = ROUTES
        .iter()
        .find(|(m, path, _, _)| *m == method && matches_route(pattern, path))
    {
        return path.to_owned();
    }
    pattern
        .split('/')
        .map(|segment| match segment {
            "{id}" => "999999999999",
            s if s.starts_with('{') => "alice",
            s => s,
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// [`ROUTES`] is every route of the router that reads its body, and each of
/// them carries the mark that has its refused body read: an admin's request
/// to each route of the router reads the body exactly when the route is in
/// the list, and the answer carries the mark exactly then.
#[tokio::test]
async fn the_list_is_every_route_of_the_router_that_reads_its_body() {
    let f = Fixture::new().await;
    let admin = basic(ADMIN);
    let routes = router_routes();
    assert!(routes.len() > ROUTES.len(), "{} routes", routes.len());
    let mut listed = 0;
    for (method, pattern) in &routes {
        let path = concrete(method, pattern);
        let answer = send(
            &f,
            "198.51.100.44",
            (method, &path),
            Some(&admin),
            Some("application/json"),
            "{}".to_owned(),
        )
        .await;
        let in_list = ROUTES
            .iter()
            .any(|(m, p, _, _)| m == method && matches_route(pattern, p));
        listed += usize::from(in_list);
        let case = format!("{method} {pattern}");
        assert_eq!(
            answer.body_read, in_list,
            "{case}: reads its body {}, in ROUTES {in_list}",
            answer.body_read
        );
        assert_eq!(
            answer.takes_body, in_list,
            "{case}: marked {}, in ROUTES {in_list}",
            answer.takes_body
        );
    }
    assert_eq!(listed, ROUTES.len(), "every listed route is in the router");
}
