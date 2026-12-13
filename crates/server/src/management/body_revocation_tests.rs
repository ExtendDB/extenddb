// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The credentials of a management request are checked when its headers
//! arrive, and its body can arrive long after. A password changed to another
//! value, or a principal deleted, while the body arrives refuses the request
//! with 401 and counts as a failed login, as it did when the check ran after
//! the body; a password set to the same value does not. The body of a
//! refused request is read and dropped before the answer, up to the body
//! limit and a time cap, a frame at a time.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use extenddb_storage::management_store::{AdminStore, ManagementStore, RateLimitStore};
use futures::StreamExt as _;
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

use super::body_after_auth_tests::{Callers, ROUTES};
use super::create_cached_created_at_tests::{ACCOUNT, Fixture, PASSWORD};
use crate::rate_limit::tests::peer;
use crate::rate_limit::{MAX_FAILURES_PER_PRINCIPAL, WINDOW_SECONDS};

fn basic(user: &str) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{PASSWORD}"));
    format!("Basic {encoded}")
}

/// What the test does to the caller once the handler first polls the body.
#[derive(Clone, Copy, Debug)]
enum Revoke {
    Nothing,
    AdminPassword,
    /// The admin's password changed, and the admin over the failed-login
    /// limit from the request's address.
    AdminPasswordOverLimit,
    AdminSamePassword,
    AdminDeleted,
    UserPassword,
    UserSamePassword,
    UserDeleted,
}

/// Send `body` as `user` to `method path` through the management router. The
/// body is held back until the handler first polls it; then `revoke` runs on
/// the catalog and the body is sent.
async fn send_revoking(
    f: &Fixture,
    ip: &str,
    (method, path): (&str, &str),
    user: &str,
    body: &serde_json::Value,
    revoke: Revoke,
) -> (StatusCode, String) {
    let (tx, mut rx) = mpsc::channel::<Bytes>(1);
    let (polled_tx, polled_rx) = oneshot::channel::<()>();
    let mut polled_tx = Some(polled_tx);
    let stream = futures::stream::poll_fn(move |cx| {
        if let Some(polled) = polled_tx.take() {
            let _ = polled.send(());
        }
        rx.poll_recv(cx)
            .map(|chunk| chunk.map(Ok::<_, std::io::Error>))
    });
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, basic(user))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from_stream(stream))
        .expect("request");
    let addr: SocketAddr = peer(ip);
    request.extensions_mut().insert(ConnectInfo(addr));
    let state = f.management_state_over(f.catalog.clone()).await;
    let call = tokio::spawn(super::router().with_state(state).oneshot(request));

    polled_rx.await.expect("the handler polls the body");
    let other = bcrypt::hash("another password", 4).expect("hash");
    // The same password, hashed again: a new salt, so a new hash.
    let same = bcrypt::hash(PASSWORD, 4).expect("hash");
    match revoke {
        Revoke::Nothing => {}
        Revoke::AdminPassword => f
            .catalog
            .change_admin_password("ops", &other)
            .await
            .expect("change the admin's password"),
        Revoke::AdminPasswordOverLimit => {
            f.catalog
                .change_admin_password("ops", &other)
                .await
                .expect("change the admin's password");
            for _ in 0..MAX_FAILURES_PER_PRINCIPAL {
                f.catalog.record_failed_login("ops", Some(ip)).await;
            }
        }
        Revoke::AdminSamePassword => f
            .catalog
            .change_admin_password("ops", &same)
            .await
            .expect("set the admin's password again"),
        Revoke::AdminDeleted => f.catalog.delete_admin("ops").await.expect("delete"),
        Revoke::UserPassword => f
            .catalog
            .change_user_password(ACCOUNT, "alice", &other)
            .await
            .expect("change the user's password"),
        Revoke::UserSamePassword => f
            .catalog
            .change_user_password(ACCOUNT, "alice", &same)
            .await
            .expect("set the user's password again"),
        Revoke::UserDeleted => f
            .catalog
            .delete_user(ACCOUNT, "alice")
            .await
            .expect("delete the user"),
    }
    tx.send(Bytes::from(body.to_string())).await.expect("send");
    drop(tx);

    let response = call.await.expect("task").expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"))
}

/// A fixture with the admin `ops` and the IAM user `alice`, both with the
/// test password.
async fn fixture() -> Fixture {
    let f = Fixture::new().await;
    f.catalog
        .create_admin("ops", &f.admin_hash)
        .await
        .expect("create ops");
    f.catalog
        .create_user(ACCOUNT, "alice", Some(&f.admin_hash))
        .await
        .expect("create alice");
    f
}

/// An admin's write through `body::json`, revoked while its body arrives.
#[tokio::test]
async fn an_admin_revoked_during_the_body_is_refused() {
    for (n, (revoke, expected)) in [
        (Revoke::Nothing, StatusCode::CREATED),
        (Revoke::AdminSamePassword, StatusCode::CREATED),
        (Revoke::AdminPassword, StatusCode::UNAUTHORIZED),
        (Revoke::AdminDeleted, StatusCode::UNAUTHORIZED),
    ]
    .into_iter()
    .enumerate()
    {
        let f = fixture().await;
        let (status, text) = send_revoking(
            &f,
            &format!("198.51.100.{}", 60 + n),
            ("POST", "/accounts"),
            "ops",
            &json!({"account_id": "210987654321", "account_name": "revoked"}),
            revoke,
        )
        .await;
        assert_eq!(status, expected, "{revoke:?}: {text}");
        let created = f
            .catalog
            .get_account_detail("210987654321")
            .await
            .expect("read")
            .is_some();
        assert_eq!(created, expected == StatusCode::CREATED, "{revoke:?}");
        if expected == StatusCode::UNAUTHORIZED {
            assert_eq!(text, "Invalid credentials", "{revoke:?}");
        }
    }
}

/// An IAM user's self-service write, revoked while its body arrives.
#[tokio::test]
async fn an_iam_user_revoked_during_the_body_is_refused() {
    let path = format!("/accounts/{ACCOUNT}/users/alice/password");
    for (n, (revoke, expected)) in [
        (Revoke::Nothing, StatusCode::NO_CONTENT),
        (Revoke::UserSamePassword, StatusCode::NO_CONTENT),
        (Revoke::UserPassword, StatusCode::UNAUTHORIZED),
        (Revoke::UserDeleted, StatusCode::UNAUTHORIZED),
    ]
    .into_iter()
    .enumerate()
    {
        let f = fixture().await;
        let (status, text) = send_revoking(
            &f,
            &format!("198.51.100.{}", 70 + n),
            ("PUT", &path),
            &format!("{ACCOUNT}/alice"),
            &json!({"password": "chosen by alice"}),
            revoke,
        )
        .await;
        assert_eq!(status, expected, "{revoke:?}: {text}");
        if expected == StatusCode::UNAUTHORIZED {
            assert_eq!(text, "Invalid credentials", "{revoke:?}");
        }
    }
}

/// AssumeRole reads its body through `body::bytes`: an admin deleted while
/// the body arrives gets 401 before the role is read.
#[tokio::test]
async fn an_assume_role_whose_admin_is_deleted_during_the_body_is_refused() {
    let f = fixture().await;
    let (status, text) = send_revoking(
        &f,
        "198.51.100.80",
        (
            "POST",
            &format!("/accounts/{ACCOUNT}/roles/no-such-role/assume"),
        ),
        "ops",
        &json!({"caller_arn": format!("arn:aws:iam::{ACCOUNT}:root"), "session_name": "s1"}),
        Revoke::AdminDeleted,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{text}");
    assert_eq!(text, "Invalid credentials");

    // Not revoked, the request reaches the role lookup.
    let f = fixture().await;
    let (status, text) = send_revoking(
        &f,
        "198.51.100.81",
        (
            "POST",
            &format!("/accounts/{ACCOUNT}/roles/no-such-role/assume"),
        ),
        "ops",
        &json!({"caller_arn": format!("arn:aws:iam::{ACCOUNT}:root"), "session_name": "s1"}),
        Revoke::Nothing,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{text}");
}

/// Send an unauthenticated `POST /admins` whose body is `body`, through the
/// router.
async fn send_refused(f: &Fixture, ip: &str, body: Body) -> (StatusCode, String) {
    send_refused_as(f, ip, None, body).await
}

/// [`send_refused`] as `user`, with the test password, when it is given.
async fn send_refused_as(
    f: &Fixture,
    ip: &str,
    user: Option<&str>,
    body: Body,
) -> (StatusCode, String) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/admins")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(user) = user {
        builder = builder.header(header::AUTHORIZATION, basic(user));
    }
    let mut request = builder.body(body).expect("request");
    let addr: SocketAddr = peer(ip);
    request.extensions_mut().insert(ConnectInfo(addr));
    let state = f.management_state_over(f.catalog.clone()).await;
    let response = super::router()
        .with_state(state)
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"))
}

/// A 1 MiB body, 16 frames of 64 KiB, that sets `ended` once it is read to
/// its end.
fn sixteen_frames(ended: &Arc<AtomicBool>) -> Body {
    let seen = ended.clone();
    let mut chunks = vec![Bytes::from(vec![b'a'; 64 * 1024]); 16].into_iter();
    Body::from_stream(futures::stream::poll_fn(move |_| {
        let next = chunks.next();
        if next.is_none() {
            seen.store(true, Ordering::SeqCst);
        }
        std::task::Poll::Ready(next.map(Ok::<_, std::io::Error>))
    }))
}

/// The body of a request refused with 401, 403 or 429 is read to its end
/// before the answer.
#[tokio::test]
async fn the_body_of_a_refused_request_is_read_and_dropped() {
    let f = fixture().await;
    // The admin `ops`, over the failed-login limit from this address.
    let limited = "198.51.100.85";
    for _ in 0..MAX_FAILURES_PER_PRINCIPAL {
        f.catalog.record_failed_login("ops", Some(limited)).await;
    }
    let alice = format!("{ACCOUNT}/alice");
    for (case, ip, user, expected, answer) in [
        (
            "no credentials",
            "198.51.100.82",
            None,
            StatusCode::UNAUTHORIZED,
            "Missing Authorization header",
        ),
        (
            "an IAM user on an admin route",
            "198.51.100.86",
            Some(alice.as_str()),
            StatusCode::FORBIDDEN,
            "Admin access required",
        ),
        (
            "a principal over the failed-login limit",
            limited,
            Some("ops"),
            StatusCode::TOO_MANY_REQUESTS,
            crate::rate_limit::PRINCIPAL_LIMITED,
        ),
    ] {
        let ended = Arc::new(AtomicBool::new(false));
        let (status, text) = send_refused_as(&f, ip, user, sixteen_frames(&ended)).await;
        assert_eq!(status, expected, "{case}: {text}");
        assert_eq!(text, answer, "{case}");
        assert!(
            ended.load(Ordering::SeqCst),
            "{case}: the body was not read to its end"
        );
    }
}

/// The frames of a test body alive now, and the most alive at once.
#[derive(Default)]
struct Alive {
    now: AtomicUsize,
    most: AtomicUsize,
}

/// A frame of a test body, counted in [`Alive`] until it is dropped.
struct Frame {
    bytes: Vec<u8>,
    alive: Arc<Alive>,
}

impl Frame {
    fn new(len: usize, alive: &Arc<Alive>) -> Self {
        let now = alive.now.fetch_add(1, Ordering::SeqCst) + 1;
        alive.most.fetch_max(now, Ordering::SeqCst);
        Self {
            bytes: vec![b'a'; len],
            alive: alive.clone(),
        }
    }
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for Frame {
    fn drop(&mut self) {
        self.alive.now.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A refused body is dropped a frame at a time: the server holds no more
/// than one frame of it at once, under the body limit and over it.
#[tokio::test]
async fn a_refused_body_is_dropped_a_frame_at_a_time() {
    let f = Fixture::new().await;
    for (n, (case, frames)) in [("1 MiB", 16), ("3 MiB", 48)].into_iter().enumerate() {
        let alive = Arc::new(Alive::default());
        let source = alive.clone();
        let body = futures::stream::iter(0..frames).map(move |_| {
            Ok::<_, std::io::Error>(Bytes::from_owner(Frame::new(64 * 1024, &source)))
        });
        let (status, _) = send_refused(
            &f,
            &format!("198.51.100.{}", 87 + n),
            Body::from_stream(body),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{case}");
        assert_eq!(
            alive.most.load(Ordering::SeqCst),
            1,
            "{case}: frames held at once"
        );
        assert_eq!(
            alive.now.load(Ordering::SeqCst),
            0,
            "{case}: frames held after"
        );
    }
}

/// An endless body is read up to the body limit, then the answer is sent.
#[tokio::test]
async fn an_endless_refused_body_is_read_up_to_the_limit() {
    let f = Fixture::new().await;
    let read = Arc::new(AtomicUsize::new(0));
    let counted = read.clone();
    // The stream is pending every other poll, as a socket is, so the
    // timers of the server run.
    let mut ready = false;
    let body = Body::from_stream(futures::stream::poll_fn(move |cx| {
        ready = !ready;
        if !ready {
            cx.waker().wake_by_ref();
            return std::task::Poll::Pending;
        }
        counted.fetch_add(64 * 1024, Ordering::SeqCst);
        std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from(vec![
            b'a';
            64 * 1024
        ]))))
    }));
    let (status, _) = tokio::time::timeout(
        Duration::from_secs(30),
        send_refused(&f, "198.51.100.83", body),
    )
    .await
    .expect("answered");
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let read = read.load(Ordering::SeqCst);
    assert!(read > 2 * 1024 * 1024, "read {read}");
    assert!(read <= 2 * 1024 * 1024 + 64 * 1024, "read {read}");
}

/// A body that never ends is waited for 10 seconds, then the answer is sent.
#[tokio::test]
async fn a_refused_body_that_never_ends_is_waited_for_ten_seconds() {
    let f = Fixture::new().await;
    let body = Body::from_stream(futures::stream::pending::<Result<Bytes, std::io::Error>>());
    let started = Instant::now();
    let (status, _) = tokio::time::timeout(
        Duration::from_secs(30),
        send_refused(&f, "198.51.100.84", body),
    )
    .await
    .expect("answered");
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(10), "{waited:?}");
    assert!(waited < Duration::from_secs(20), "{waited:?}");
}

/// The failed logins recorded for `principal` from `ip`.
async fn failures(f: &Fixture, principal: &str, ip: &str) -> i64 {
    f.catalog
        .count_principal_failures(principal, ip, WINDOW_SECONDS)
        .await
        .expect("count the failures")
}

/// Every route that takes a body checks its caller again after the body. A
/// password set to the same value gets the answer of a request that nothing
/// revoked; a password changed to another value, or a caller deleted, gets
/// 401 `Invalid credentials`, and counts one failed login. The body `{}`
/// does not parse on most routes, so the answer shows that the check runs
/// before the parse error is answered.
#[tokio::test]
async fn every_body_route_checks_its_caller_again_after_the_body() {
    let alice = format!("{ACCOUNT}/alice");
    for (r, &(method, path, _, callers)) in ROUTES.iter().enumerate() {
        let mut cases = vec![(
            "ops",
            [
                Revoke::AdminSamePassword,
                Revoke::AdminPassword,
                Revoke::AdminDeleted,
            ],
        )];
        if callers == Callers::SelfService {
            cases.push((
                alice.as_str(),
                [
                    Revoke::UserSamePassword,
                    Revoke::UserPassword,
                    Revoke::UserDeleted,
                ],
            ));
        }
        for (c, (user, revokes)) in cases.into_iter().enumerate() {
            let ip = |n: usize| format!("100.64.{r}.{}", c * 10 + n);
            let f = fixture().await;
            let unrevoked = send_revoking(
                &f,
                &ip(0),
                (method, path),
                user,
                &json!({}),
                Revoke::Nothing,
            )
            .await;
            assert_ne!(
                unrevoked.0,
                StatusCode::UNAUTHORIZED,
                "{method} {path} as {user}, nothing revoked: {}",
                unrevoked.1
            );
            for (n, revoke) in (1..).zip(revokes) {
                let f = fixture().await;
                let answer =
                    send_revoking(&f, &ip(n), (method, path), user, &json!({}), revoke).await;
                let counted = failures(&f, user, &ip(n)).await;
                if matches!(revoke, Revoke::AdminSamePassword | Revoke::UserSamePassword) {
                    assert_eq!(answer, unrevoked, "{method} {path} as {user}, {revoke:?}");
                    assert_eq!(
                        counted, 0,
                        "{method} {path} as {user}, {revoke:?}: failures"
                    );
                } else {
                    assert_eq!(
                        answer,
                        (StatusCode::UNAUTHORIZED, "Invalid credentials".to_owned()),
                        "{method} {path} as {user}, {revoke:?}"
                    );
                    assert_eq!(
                        counted, 1,
                        "{method} {path} as {user}, {revoke:?}: failures"
                    );
                }
            }
        }
    }
}

/// A request revoked during its body counts as a failed login, so the old
/// password's next attempts reach the limit as they did when the check ran
/// after the body: after one revoked request and four more attempts with
/// the old password, the next attempt is refused 429.
#[tokio::test]
async fn a_revoked_request_counts_toward_the_failed_login_limit() {
    let f = fixture().await;
    let ip = "198.51.100.90";
    let (status, _) = send_revoking(
        &f,
        ip,
        ("POST", "/accounts"),
        "ops",
        &json!({"account_id": "210987654321", "account_name": "revoked"}),
        Revoke::AdminPassword,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(failures(&f, "ops", ip).await, 1);
    for _ in 1..MAX_FAILURES_PER_PRINCIPAL {
        let (status, _) = send_revoking(
            &f,
            ip,
            ("POST", "/accounts"),
            "ops",
            &json!({}),
            Revoke::Nothing,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "the old password");
    }
    assert_eq!(failures(&f, "ops", ip).await, MAX_FAILURES_PER_PRINCIPAL);
    let (status, text) = send_revoking(
        &f,
        ip,
        ("POST", "/accounts"),
        "ops",
        &json!({}),
        Revoke::Nothing,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{text}");
}

/// A caller whose password changed while its body arrived is checked as a
/// new login attempt, which the failed-login limits admit first: over the
/// limit, it gets 429, and nothing more is checked or counted.
#[tokio::test]
async fn a_revoked_request_over_the_failed_login_limit_gets_429() {
    let f = fixture().await;
    let ip = "198.51.100.91";
    let (status, text) = send_revoking(
        &f,
        ip,
        ("POST", "/accounts"),
        "ops",
        &json!({"account_id": "210987654321", "account_name": "revoked"}),
        Revoke::AdminPasswordOverLimit,
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{text}");
    assert_eq!(text, crate::rate_limit::PRINCIPAL_LIMITED);
    assert_eq!(
        failures(&f, "ops", ip).await,
        MAX_FAILURES_PER_PRINCIPAL,
        "failures recorded"
    );
    let created = f
        .catalog
        .get_account_detail("210987654321")
        .await
        .expect("read")
        .is_some();
    assert!(!created, "the account was written");
}
