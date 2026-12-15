// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! How long a refused request waits for its body. A route without a body
//! answers at once and does not read the body. A route that takes a body
//! reads a body that arrives and keeps the connection, though its parts
//! arrive 150 ms apart; a body announced and not sent is answered once no
//! byte arrives for 100 ms, and one still arriving after a second is answered
//! then, both within two seconds and with `Connection: close`.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use futures::StreamExt as _;
use tower::ServiceExt;

use super::create_cached_created_at_tests::Fixture;
use crate::rate_limit::tests::peer;

/// The answer of a refused request, as the client sees it.
struct Answer {
    status: StatusCode,
    connection: Option<String>,
    took: Duration,
}

/// Send `body` without credentials to `method path` through the router, from
/// `ip`.
async fn send(f: &Fixture, ip: &str, (method, path): (&str, &str), body: Body) -> Answer {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .expect("request");
    let addr: SocketAddr = peer(ip);
    request.extensions_mut().insert(ConnectInfo(addr));
    let state = f.management_state_over(f.catalog.clone()).await;
    let started = Instant::now();
    let response = tokio::time::timeout(
        Duration::from_secs(30),
        super::router().with_state(state).oneshot(request),
    )
    .await
    .expect("answered within 30 s")
    .expect("response");
    let took = started.elapsed();
    Answer {
        status: response.status(),
        connection: response
            .headers()
            .get(header::CONNECTION)
            .map(|v| v.to_str().expect("ascii").to_owned()),
        took,
    }
}

/// A body that is announced and never sent, that sets `polled` when the
/// server polls it.
fn never_sent(polled: &Arc<AtomicBool>) -> Body {
    let polled = polled.clone();
    Body::from_stream(futures::stream::poll_fn(move |_| {
        polled.store(true, Ordering::SeqCst);
        std::task::Poll::<Option<Result<Bytes, std::io::Error>>>::Pending
    }))
}

/// A body that sends one byte every 50 ms and never ends.
fn trickle() -> Body {
    let frames = futures::stream::unfold((), |()| async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Some((Ok::<_, std::io::Error>(Bytes::from_static(b" ")), ()))
    });
    Body::from_stream(frames)
}

/// A body of parts of `sizes` bytes, the first at once and each next one
/// `gap` after the one before, that ends after the last.
fn in_parts(sizes: &[usize], gap: Duration) -> Body {
    let parts: Vec<(usize, bool)> = sizes
        .iter()
        .enumerate()
        .map(|(n, size)| (*size, n > 0))
        .collect();
    let frames = futures::stream::iter(parts).then(move |(size, after_gap)| async move {
        if after_gap {
            tokio::time::sleep(gap).await;
        }
        Ok::<_, std::io::Error>(Bytes::from(vec![b' '; size]))
    });
    Body::from_stream(frames)
}

/// A route without a body answers at once, and does not read the body.
#[tokio::test]
async fn a_route_without_a_body_answers_at_once() {
    let f = Fixture::new().await;
    for (n, route) in [("GET", "/admins"), ("DELETE", "/admins/nobody")]
        .into_iter()
        .enumerate()
    {
        let polled = Arc::new(AtomicBool::new(false));
        let answer = send(
            &f,
            &format!("198.51.100.{}", 160 + n),
            route,
            never_sent(&polled),
        )
        .await;
        assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{route:?}");
        assert!(
            answer.took < Duration::from_secs(2),
            "{route:?}: {:?}",
            answer.took
        );
        assert!(
            !polled.load(Ordering::SeqCst),
            "{route:?}: the body was read"
        );
    }
}

/// A body route whose body is announced and not sent answers within two
/// seconds and closes the connection. It is answered once no byte arrives
/// for 100 ms, before the 1 s bound of a body that keeps arriving.
#[tokio::test]
async fn a_body_that_is_not_sent_is_answered_within_two_seconds_and_closes() {
    let f = Fixture::new().await;
    let polled = Arc::new(AtomicBool::new(false));
    let answer = send(
        &f,
        "198.51.100.170",
        ("POST", "/admins"),
        never_sent(&polled),
    )
    .await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    assert!(
        answer.took < Duration::from_millis(900),
        "{:?}",
        answer.took
    );
    assert_eq!(answer.connection.as_deref(), Some("close"));
}

/// A body route whose 40 KiB body arrives in 16 KiB parts 150 ms apart, as
/// from a client a round trip of 150 ms away, is read to its end and keeps
/// the connection.
#[tokio::test]
async fn a_body_in_parts_150_ms_apart_is_read_and_keeps_the_connection() {
    let f = Fixture::new().await;
    let answer = send(
        &f,
        "198.51.100.173",
        ("POST", "/admins"),
        in_parts(
            &[16 * 1024, 16 * 1024, 8 * 1024],
            Duration::from_millis(150),
        ),
    )
    .await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    assert!(
        answer.took >= Duration::from_millis(300),
        "the body was not read: {:?}",
        answer.took
    );
    assert!(answer.took < Duration::from_secs(1), "{:?}", answer.took);
    assert_eq!(answer.connection, None);
}

/// A body route whose body never ends is answered within two seconds and
/// closes the connection, though a frame arrives every 50 ms.
#[tokio::test]
async fn a_body_that_never_ends_is_answered_within_two_seconds_and_closes() {
    let f = Fixture::new().await;
    let answer = send(&f, "198.51.100.171", ("POST", "/admins"), trickle()).await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    assert!(answer.took < Duration::from_secs(2), "{:?}", answer.took);
    assert_eq!(answer.connection.as_deref(), Some("close"));
}

/// A body route whose small body has arrived answers at once and keeps the
/// connection.
#[tokio::test]
async fn a_body_that_arrived_is_answered_at_once_and_keeps_the_connection() {
    let f = Fixture::new().await;
    let answer = send(
        &f,
        "198.51.100.172",
        ("POST", "/admins"),
        Body::from(r#"{"admin_name":"nobody","password":"xxxxxxxxxxxx"}"#),
    )
    .await;
    assert_eq!(answer.status, StatusCode::UNAUTHORIZED);
    assert!(answer.took < Duration::from_secs(2), "{:?}", answer.took);
    assert_eq!(answer.connection, None);
}
