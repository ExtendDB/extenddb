// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The credentials of a management request are checked when its headers
//! arrive, and its body can arrive long after. A password changed, or a
//! principal deleted, while the body arrives refuses the request with 401,
//! as it did when the check ran after the body. The body of a refused
//! request is read and dropped before the answer, up to the body limit and
//! a time cap.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use extenddb_storage::management_store::{AdminStore, ManagementStore};
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

use super::create_cached_created_at_tests::{ACCOUNT, Fixture, PASSWORD};
use crate::rate_limit::tests::peer;

fn basic(user: &str) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{PASSWORD}"));
    format!("Basic {encoded}")
}

/// What the test does to the caller once the handler first polls the body.
#[derive(Clone, Copy, Debug)]
enum Revoke {
    Nothing,
    AdminPassword,
    AdminDeleted,
    UserPassword,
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
    match revoke {
        Revoke::Nothing => {}
        Revoke::AdminPassword => f
            .catalog
            .change_admin_password("ops", &other)
            .await
            .expect("change the admin's password"),
        Revoke::AdminDeleted => f.catalog.delete_admin("ops").await.expect("delete"),
        Revoke::UserPassword => f
            .catalog
            .change_user_password(ACCOUNT, "alice", &other)
            .await
            .expect("change the user's password"),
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
    let mut request = Request::builder()
        .method("POST")
        .uri("/admins")
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .expect("request");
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

/// The body of a refused request is read to its end before the answer.
#[tokio::test]
async fn the_body_of_a_refused_request_is_read_and_dropped() {
    let f = Fixture::new().await;
    let ended = Arc::new(AtomicBool::new(false));
    let seen = ended.clone();
    let mut chunks = vec![Bytes::from(vec![b'a'; 64 * 1024]); 16].into_iter();
    let body = Body::from_stream(futures::stream::poll_fn(move |_| {
        let next = chunks.next();
        if next.is_none() {
            seen.store(true, Ordering::SeqCst);
        }
        std::task::Poll::Ready(next.map(Ok::<_, std::io::Error>))
    }));
    let (status, text) = send_refused(&f, "198.51.100.82", body).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(text, "Missing Authorization header");
    assert!(
        ended.load(Ordering::SeqCst),
        "the body was not read to its end"
    );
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
