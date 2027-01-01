// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check after the body answers 500 when it cannot be made: when the
//! stored hash cannot be read, and when the password cannot be checked
//! against a hash that changed while the body arrived. The request does not
//! take effect.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use extenddb_storage::CatalogStore;
use extenddb_storage::management_store::{AdminStore, PasswordHashStore};
use extenddb_storage::password::overloaded_while;
use futures::future::BoxFuture;
use serde_json::json;
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

use super::create_cached_created_at_tests::{ACCOUNT, ADMIN, Fixture, PASSWORD};
use super::hooked_catalog_tests::HookedCatalog;
use crate::rate_limit::tests::peer;

/// The admin routes the cases call: one that reads its body with
/// `body::json`, one with `body::bytes`. Neither path names a principal that
/// exists, and the body of the first creates the admin `created`.
fn routes() -> [(&'static str, String, serde_json::Value); 2] {
    [
        (
            "POST",
            "/admins".to_owned(),
            json!({"admin_name": "created", "password": "x".repeat(12)}),
        ),
        (
            "POST",
            format!("/accounts/{ACCOUNT}/roles/r/assume"),
            json!({"caller_arn": format!("arn:aws:iam::{ACCOUNT}:root"), "session_name": "s1"}),
        ),
    ]
}

/// Send `body` as the test admin to `method path` through the router over
/// `catalog`, from `ip`. The body is held back until the handler first polls
/// it; then `during` runs and the body is sent. With `overloaded`, the
/// request runs in [`overloaded_while`] on it.
async fn send(
    f: &Fixture,
    catalog: Arc<dyn CatalogStore>,
    ip: &str,
    (method, path, body): (&str, &str, &serde_json::Value),
    overloaded: Option<Arc<AtomicBool>>,
    during: BoxFuture<'_, ()>,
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
    let credentials =
        base64::engine::general_purpose::STANDARD.encode(format!("{ADMIN}:{PASSWORD}"));
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credentials}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from_stream(stream))
        .expect("request");
    let addr: SocketAddr = peer(ip);
    request.extensions_mut().insert(ConnectInfo(addr));
    let state = f.management_state_over(catalog).await;
    let call = super::router().with_state(state).oneshot(request);
    let call = tokio::spawn(async move {
        match overloaded {
            Some(overloaded) => overloaded_while(overloaded, call).await,
            None => call.await,
        }
    });

    polled_rx.await.expect("the handler polls the body");
    during.await;
    tx.send(Bytes::from(body.to_string())).await.expect("send");
    drop(tx);

    let response = call.await.expect("task").expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"))
}

/// The stored hash cannot be read after the body: 500, and nothing is
/// written.
#[tokio::test]
async fn a_hash_read_that_fails_after_the_body_answers_500() {
    for (n, (method, path, body)) in routes().into_iter().enumerate() {
        let f = Fixture::new().await;
        let failing = Arc::new(AtomicBool::new(false));
        let catalog = HookedCatalog::failing_hash_reads(f.catalog.clone(), failing.clone());
        let fail = Box::pin(async move { failing.store(true, Ordering::SeqCst) });
        let (status, text) = send(
            &f,
            catalog,
            &format!("198.51.100.{}", 120 + n),
            (method, &path, &body),
            None,
            fail,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method} {path}: {text}"
        );
        assert_eq!(text, "", "{method} {path}");
        assert!(
            f.catalog
                .get_admin_password_hash("created")
                .await
                .expect("read")
                .is_none(),
            "{method} {path}: the admin was created"
        );
    }
}

/// The password changed while the body arrived, and the password cannot be
/// checked against the new hash: 500, and nothing is written.
#[tokio::test]
async fn a_password_check_that_fails_after_the_body_answers_500() {
    for (n, (method, path, body)) in routes().into_iter().enumerate() {
        let f = Fixture::new().await;
        let overloaded = Arc::new(AtomicBool::new(false));
        let set = overloaded.clone();
        let catalog = f.catalog.clone();
        let change = Box::pin(async move {
            let other = bcrypt::hash("another password", 4).expect("hash");
            catalog
                .change_admin_password(ADMIN, &other)
                .await
                .expect("change the admin's password");
            set.store(true, Ordering::SeqCst);
        });
        let (status, text) = send(
            &f,
            f.catalog.clone(),
            &format!("198.51.100.{}", 130 + n),
            (method, &path, &body),
            Some(overloaded),
            change,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method} {path}: {text}"
        );
        assert_eq!(text, "", "{method} {path}");
        assert!(
            f.catalog
                .get_admin_password_hash("created")
                .await
                .expect("read")
                .is_none(),
            "{method} {path}: the admin was created"
        );
    }
}

/// Without the failures, the same requests get the answers of a check that
/// holds and of a changed password: the failures above are what answers 500.
#[tokio::test]
async fn without_the_failures_the_check_holds_or_refuses_401() {
    for (n, (method, path, body)) in routes().into_iter().enumerate() {
        let f = Fixture::new().await;
        let (status, text) = send(
            &f,
            f.catalog.clone(),
            &format!("198.51.100.{}", 140 + n),
            (method, &path, &body),
            Some(Arc::new(AtomicBool::new(false))),
            Box::pin(async {}),
        )
        .await;
        // The assume route names a role that does not exist.
        let held = if path == "/admins" {
            StatusCode::CREATED
        } else {
            StatusCode::NOT_FOUND
        };
        assert_eq!(status, held, "{method} {path}: {text}");

        let f = Fixture::new().await;
        let catalog = f.catalog.clone();
        let change = Box::pin(async move {
            let other = bcrypt::hash("another password", 4).expect("hash");
            catalog
                .change_admin_password(ADMIN, &other)
                .await
                .expect("change the admin's password");
        });
        let (status, text) = send(
            &f,
            f.catalog.clone(),
            &format!("198.51.100.{}", 150 + n),
            (method, &path, &body),
            None,
            change,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {path}: {text}");
        assert_eq!(text, "Invalid credentials", "{method} {path}");
    }
}
