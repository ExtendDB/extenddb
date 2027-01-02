// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Every console route that needs a session and takes a form checks the
//! session before it reads the form.
//!
//! A request without a session, with a session the store does not hold, or
//! with a session that ended at a password change gets the redirect to the
//! login page, whatever its body. The server does not parse that body: it
//! reads it up to the 2 MiB body limit and drops it, so a client that sends
//! the whole body before it reads gets the answer. A
//! request with a session gets the answers it got when the form was read
//! first: the form's error for a body that is not the route's form, then the
//! account and admin checks, then the CSRF check.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::header::{CONTENT_TYPE, COOKIE, LOCATION};
use axum::http::{Request, StatusCode};
use extenddb_core::metrics::MetricsCollector;
use extenddb_storage::management_store::ManagementStore;
use tower::ServiceExt;

use crate::console::ConsoleState;
use crate::console::form::DISCARD_LIMIT;
use crate::console::session::{CredentialStamp, SessionStore};
use crate::management::CallerIdentity;
use crate::management::create_cached_created_at_tests::{ACCOUNT, ADMIN, Fixture};

pub(super) const FORM: &str = "application/x-www-form-urlencoded";
const OTHER_ACCOUNT: &str = "999988887777";
const NO_FORM_TYPE: &str =
    "Form requests must have `Content-Type: application/x-www-form-urlencoded`";
const TOO_LARGE: &str = "Failed to buffer the request body: length limit exceeded";
const CSRF_MISMATCH: &str = "CSRF token mismatch";
const DUPLICATE_CSRF: &str = "_csrf=a&_csrf=b";

/// Who may use a route with a session.
#[derive(Clone, Copy, PartialEq)]
enum Callers {
    /// An admin session only; an IAM-user session is sent to `/console`.
    Admin,
    /// Also the IAM-user session of the user the path names.
    SelfService,
}

/// A route: its path under `/console` with `{a}` for the account ID, a form
/// of the route's own shape without a CSRF value, a body that is not the
/// route's form, the error that body gets, and who may use the route.
pub(super) struct Route {
    pub(super) path: &'static str,
    pub(super) valid: &'static str,
    wrong: &'static str,
    error: &'static str,
    callers: Callers,
}

const fn admin(path: &'static str, valid: &'static str, field: &'static str) -> Route {
    Route {
        path,
        valid,
        wrong: "x=1",
        error: field,
        callers: Callers::Admin,
    }
}

/// A route whose form holds only the CSRF value: a repeated `_csrf` is the
/// body it refuses.
const fn csrf_only(path: &'static str, callers: Callers) -> Route {
    Route {
        path,
        valid: "",
        wrong: DUPLICATE_CSRF,
        error: "duplicate field `_csrf`",
        callers,
    }
}

pub(super) const ACCOUNTS: &[Route] = &[
    admin(
        "/accounts/new",
        "account_name=a",
        "missing field `account_name`",
    ),
    csrf_only("/accounts/{a}/delete", Callers::Admin),
];
pub(super) const USERS: &[Route] = &[
    admin(
        "/accounts/{a}/new-user",
        "user_name=nobody",
        "missing field `user_name`",
    ),
    csrf_only("/accounts/{a}/users/bob/delete", Callers::Admin),
];
pub(super) const ACCESS_KEYS: &[Route] = &[
    csrf_only(
        "/accounts/{a}/users/bob/access-keys/new",
        Callers::SelfService,
    ),
    csrf_only(
        "/accounts/{a}/users/bob/access-keys/AKIANOBODY/delete",
        Callers::SelfService,
    ),
];
pub(super) const GROUPS: &[Route] = &[
    admin(
        "/accounts/{a}/new-group",
        "group_name=nobody",
        "missing field `group_name`",
    ),
    csrf_only("/accounts/{a}/groups/nobody/delete", Callers::Admin),
    admin(
        "/accounts/{a}/groups/nobody/members/add",
        "user_name=nobody",
        "missing field `user_name`",
    ),
    csrf_only(
        "/accounts/{a}/groups/nobody/members/nobody/remove",
        Callers::Admin,
    ),
];
pub(super) const ROLES: &[Route] = &[
    admin(
        "/accounts/{a}/new-role",
        "role_name=nobody&trust_policy=%7B%7D",
        "missing field `role_name`",
    ),
    csrf_only("/accounts/{a}/roles/nobody/delete", Callers::Admin),
];
const POLICY: &str = "policy_name=p&policy_document=%7B%7D";
pub(super) const POLICIES: &[Route] = &[
    admin(
        "/accounts/{a}/users/bob/policies/new",
        POLICY,
        "missing field `policy_name`",
    ),
    csrf_only("/accounts/{a}/users/bob/policies/p/delete", Callers::Admin),
    admin(
        "/accounts/{a}/groups/nobody/policies/new",
        POLICY,
        "missing field `policy_name`",
    ),
    csrf_only(
        "/accounts/{a}/groups/nobody/policies/p/delete",
        Callers::Admin,
    ),
    admin(
        "/accounts/{a}/roles/nobody/policies/new",
        POLICY,
        "missing field `policy_name`",
    ),
    csrf_only(
        "/accounts/{a}/roles/nobody/policies/p/delete",
        Callers::Admin,
    ),
];
pub(super) const CACHE: &[Route] = &[admin(
    "/cache/invalidate",
    "scope=credential",
    "missing field `scope`",
)];

/// The size of the frames of a test body.
const FRAME: usize = 64 * 1024;

/// `text` as a body sent in frames of [`FRAME`] bytes, adding the size of
/// each frame to `read` when the server takes it.
fn watched(text: String, read: Arc<AtomicUsize>) -> Body {
    let mut rest = Bytes::from(text);
    Body::from_stream(futures::stream::poll_fn(move |_| {
        if rest.is_empty() {
            return std::task::Poll::Ready(None);
        }
        let frame = rest.split_to(rest.len().min(FRAME));
        read.fetch_add(frame.len(), Ordering::SeqCst);
        std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(frame)))
    }))
}

/// How much of a body of `len` bytes the server takes when it reads up to
/// the 2 MiB limit: all of it, or the frames up to the first one over the
/// limit.
fn up_to_limit(len: usize) -> usize {
    if len <= DISCARD_LIMIT {
        len
    } else {
        len.min((DISCARD_LIMIT / FRAME + 1) * FRAME)
    }
}

/// The bodies of each shape a caller can send a route, as
/// `(name, Content-Type, body)`.
fn bodies(route: &Route) -> Vec<(&'static str, Option<&'static str>, String)> {
    let with_csrf = |csrf: &str| {
        if route.valid.is_empty() {
            format!("_csrf={csrf}")
        } else {
            format!("{}&_csrf={csrf}", route.valid)
        }
    };
    vec![
        ("wrong shape", Some(FORM), route.wrong.to_owned()),
        ("text/plain", Some("text/plain"), route.valid.to_owned()),
        ("no Content-Type", None, route.valid.to_owned()),
        ("3 MiB", Some(FORM), format!("a={}", "b".repeat(3 << 20))),
        ("no CSRF value", Some(FORM), route.valid.to_owned()),
        ("wrong CSRF value", Some(FORM), with_csrf("wrong")),
    ]
}

pub(super) struct Console {
    pub(super) state: Arc<ConsoleState>,
    pub(super) admin: String,
    /// The CSRF value of the admin session.
    pub(super) admin_csrf: String,
    iam_user: String,
    pub(super) ended: String,
}

/// A console over the fixture's catalog, which holds the IAM user `bob` in
/// `ACCOUNT`, and the cookies of an admin session, a session of `bob`, and
/// an admin session whose password hash is not the admin's.
pub(super) async fn console(f: &Fixture) -> Console {
    f.catalog
        .create_user(ACCOUNT, "bob", Some(&f.admin_hash))
        .await
        .expect("create bob");
    let state = Arc::new(ConsoleState {
        sessions: SessionStore::new(),
        tabs: Arc::from(Vec::new()),
        version_info: Arc::from("test-version"),
        listen_url: "https://127.0.0.1:8000".to_owned(),
        config_entries: Vec::new(),
        catalog_store: f.catalog.clone(),
        docs_store: None,
        auth_cache: f.auth_cache.clone(),
        metrics: Arc::new(MetricsCollector::new()),
        max_policy_document_bytes: extenddb_core::limits::DEFAULT_MAX_POLICY_DOCUMENT_BYTES,
        secure_cookies: false,
    });
    let stamp = CredentialStamp::of(&f.admin_hash);
    let cookie = |token: String| format!("extenddb_session={token}");
    let (admin, admin_csrf) = state
        .sessions
        .create(CallerIdentity::Admin(ADMIN.to_owned()), stamp.clone())
        .await;
    let bob = CallerIdentity::IamUser {
        account_id: ACCOUNT.to_owned(),
        user_name: "bob".to_owned(),
    };
    let (iam_user, _) = state.sessions.create(bob, stamp).await;
    let (ended, _) = state
        .sessions
        .create(
            CallerIdentity::Admin(ADMIN.to_owned()),
            CredentialStamp::of("a hash the admin does not have"),
        )
        .await;
    Console {
        state,
        admin: cookie(admin),
        admin_csrf,
        iam_user: cookie(iam_user),
        ended: cookie(ended),
    }
}

struct Answer {
    status: StatusCode,
    location: Option<String>,
    text: String,
    /// The bytes of the request body the server took.
    bytes_read: usize,
}

/// POST `body` to `/console{path}` through the console router.
async fn post(
    console: &Console,
    path: &str,
    cookie: Option<&str>,
    content_type: Option<&str>,
    body: String,
) -> Answer {
    let read = Arc::new(AtomicUsize::new(0));
    let mut builder = Request::builder().method("POST").uri(path);
    if let Some(value) = cookie {
        builder = builder.header(COOKIE, value);
    }
    if let Some(value) = content_type {
        builder = builder.header(CONTENT_TYPE, value);
    }
    let mut request = builder.body(watched(body, read.clone())).expect("request");
    let addr: SocketAddr = "198.51.100.50:40000".parse().expect("address");
    request.extensions_mut().insert(ConnectInfo(addr));
    let response = crate::console::router()
        .with_state(console.state.clone())
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let location = response
        .headers()
        .get(LOCATION)
        .map(|v| v.to_str().expect("ascii").to_owned());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    Answer {
        status,
        location,
        text: String::from_utf8(bytes.to_vec()).expect("utf8"),
        bytes_read: read.load(Ordering::SeqCst),
    }
}

/// The answer a request with a session gets for a body of `shape`, with
/// `refused` the answer of the account, admin or CSRF check for a body that
/// is the route's form.
fn after_session(
    route: &Route,
    shape: &str,
    len: usize,
    refused: (StatusCode, Option<&str>, &str),
) -> Answer {
    // `axum::Form` refuses a request without the form type before it reads
    // the body.
    let (status, text, bytes_read) = match shape {
        "wrong shape" => (
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("Failed to deserialize form body: {}", route.error),
            len,
        ),
        "text/plain" | "no Content-Type" => (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            NO_FORM_TYPE.to_owned(),
            0,
        ),
        "3 MiB" => (
            StatusCode::PAYLOAD_TOO_LARGE,
            TOO_LARGE.to_owned(),
            up_to_limit(len),
        ),
        _ => {
            return Answer {
                status: refused.0,
                location: refused.1.map(str::to_owned),
                text: refused.2.to_owned(),
                bytes_read: len,
            };
        }
    };
    Answer {
        status,
        location: None,
        text,
        bytes_read,
    }
}

fn assert_answer(case: &str, got: &Answer, expected: &Answer) {
    assert_eq!(got.status, expected.status, "{case}: {}", got.text);
    assert_eq!(got.location, expected.location, "{case}");
    assert_eq!(got.text, expected.text, "{case}");
    assert_eq!(
        got.bytes_read, expected.bytes_read,
        "{case}: the bytes of the body read"
    );
}

/// Every caller of every route of `family`, with each body.
async fn check(family: &[Route]) {
    let f = Fixture::new().await;
    let console = console(&f).await;
    let home = (StatusCode::SEE_OTHER, Some("/console"), "");
    let csrf = (StatusCode::FORBIDDEN, None, CSRF_MISMATCH);
    for route in family {
        let accounts: &[&str] = if route.path.contains("{a}") {
            &[ACCOUNT, OTHER_ACCOUNT]
        } else {
            &[ACCOUNT]
        };
        for &account in accounts {
            let path = route.path.replace("{a}", account);
            let unknown = format!("extenddb_session={}", "0".repeat(64));
            let callers: [(&str, Option<&str>); 5] = [
                ("no cookie", None),
                ("an unknown session", Some(&unknown)),
                ("an ended session", Some(&console.ended)),
                ("an admin session", Some(&console.admin)),
                ("an IAM-user session", Some(&console.iam_user)),
            ];
            for (caller, cookie) in callers {
                for (shape, content_type, body) in bodies(route) {
                    let case = format!("POST {path} with {caller}, {shape}");
                    let len = body.len();
                    let got = post(&console, &path, cookie, content_type, body).await;
                    let own_user = account == ACCOUNT && route.callers == Callers::SelfService;
                    let expected = match caller {
                        "an admin session" => after_session(route, shape, len, csrf),
                        "an IAM-user session" if own_user => after_session(route, shape, len, csrf),
                        "an IAM-user session" => after_session(route, shape, len, home),
                        // The body of a refused request is read up to the
                        // limit and dropped, whatever its type.
                        _ => Answer {
                            status: StatusCode::SEE_OTHER,
                            location: Some("/console/login".to_owned()),
                            text: String::new(),
                            bytes_read: up_to_limit(len),
                        },
                    };
                    assert_answer(&case, &got, &expected);
                }
            }
        }
    }
}

#[tokio::test]
async fn account_forms_check_the_session_before_the_body() {
    check(ACCOUNTS).await;
}

#[tokio::test]
async fn user_forms_check_the_session_before_the_body() {
    check(USERS).await;
}

#[tokio::test]
async fn access_key_forms_check_the_session_before_the_body() {
    check(ACCESS_KEYS).await;
}

#[tokio::test]
async fn group_forms_check_the_session_before_the_body() {
    check(GROUPS).await;
}

#[tokio::test]
async fn role_forms_check_the_session_before_the_body() {
    check(ROLES).await;
}

#[tokio::test]
async fn policy_forms_check_the_session_before_the_body() {
    check(POLICIES).await;
}

#[tokio::test]
async fn the_cache_form_checks_the_session_before_the_body() {
    check(CACHE).await;
}

/// The login form needs no session: it still reads its body first, and a
/// body that is not its form gets the form's error.
#[tokio::test]
async fn the_login_form_still_reads_its_body() {
    let f = Fixture::new().await;
    let console = console(&f).await;
    let got = post(&console, "/login", None, Some(FORM), "x=1".to_owned()).await;
    assert_eq!(got.status, StatusCode::UNPROCESSABLE_ENTITY, "{}", got.text);
    assert_eq!(
        got.text,
        "Failed to deserialize form body: missing field `username`"
    );
    assert_eq!(got.bytes_read, 3);
    let got = post(
        &console,
        "/login",
        None,
        Some("text/plain"),
        "x=1".to_owned(),
    )
    .await;
    assert_eq!(got.status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(got.text, NO_FORM_TYPE);
}

/// A second IAM user of the same account, with its own session and CSRF
/// value, is sent to the console home page from the access key forms of
/// `bob`.
#[tokio::test]
async fn another_user_of_the_account_is_refused_the_access_key_forms() {
    let f = Fixture::new().await;
    let console = console(&f).await;
    f.catalog
        .create_user(ACCOUNT, "carol", Some(&f.admin_hash))
        .await
        .expect("create carol");
    let carol = CallerIdentity::IamUser {
        account_id: ACCOUNT.to_owned(),
        user_name: "carol".to_owned(),
    };
    let (token, csrf) = console
        .state
        .sessions
        .create(carol, CredentialStamp::of(&f.admin_hash))
        .await;
    let cookie = format!("extenddb_session={token}");
    for route in ACCESS_KEYS {
        let path = route.path.replace("{a}", ACCOUNT);
        let body = format!("_csrf={csrf}");
        let got = post(&console, &path, Some(&cookie), Some(FORM), body).await;
        assert_eq!(got.status, StatusCode::SEE_OTHER, "{path}: {}", got.text);
        assert_eq!(got.location.as_deref(), Some("/console"), "{path}");
    }
}

/// The account check of a form refuses an IAM-user session the forms of
/// another account, before any check of the handler.
#[tokio::test]
async fn the_account_form_check_refuses_another_account() {
    let f = Fixture::new().await;
    let console = console(&f).await;
    let request = crate::console::form::request(&[("_csrf", "x")]);
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(COOKIE, console.iam_user.parse().expect("cookie"));
    let answer = super::account_scope::require_account_form::<super::CsrfOnly>(
        &headers,
        &console.state,
        OTHER_ACCOUNT,
        request,
    )
    .await;
    let response = answer.err().expect("another account was let in");
    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        response.headers().get(LOCATION).map(|v| v.as_bytes()),
        Some(&b"/console"[..])
    );
}
