// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The body of a console request that fails the session check is not
//! parsed, is read for at most `DISCARD_TIME`, and is dropped a frame at a
//! time as it arrives.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::header::{CONTENT_TYPE, COOKIE, LOCATION};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::Response;
use futures::StreamExt;
use serde::{Deserialize, Deserializer};
use tower::ServiceExt;

use super::form_after_session_tests::{FORM, console};
use crate::console::ConsoleState;
use crate::console::form::DISCARD_TIME;
use crate::management::create_cached_created_at_tests::Fixture;

/// How many times a [`Counted`] form was parsed.
static PARSED: AtomicUsize = AtomicUsize::new(0);

/// A form that counts each parse of it in [`PARSED`].
struct Counted;

impl<'de> Deserialize<'de> for Counted {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        PARSED.fetch_add(1, Ordering::SeqCst);
        serde::de::IgnoredAny::deserialize(deserializer)?;
        Ok(Self)
    }
}

/// A form POST with `body` and, when given, the session cookie `cookie`.
fn form_post(cookie: Option<&str>, body: Body) -> Request {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/accounts/new")
        .header(CONTENT_TYPE, FORM);
    if let Some(value) = cookie {
        builder = builder.header(COOKIE, value);
    }
    builder.body(body).expect("request")
}

fn assert_login_redirect(case: &str, response: &Response) {
    assert_eq!(response.status(), StatusCode::SEE_OTHER, "{case}");
    assert_eq!(
        response.headers().get(LOCATION),
        Some(&HeaderValue::from_static("/console/login")),
        "{case}"
    );
}

/// A form of the right shape from a caller without a valid session is not
/// parsed; the same form with an admin session is parsed once.
#[tokio::test]
async fn a_refused_form_is_not_parsed() {
    let f = Fixture::new().await;
    let console = console(&f).await;
    let unknown = format!("extenddb_session={}", "0".repeat(64));
    let refused: [(&str, Option<&str>); 3] = [
        ("no cookie", None),
        ("an unknown session", Some(&unknown)),
        ("an ended session", Some(&console.ended)),
    ];
    for (case, cookie) in refused {
        let request = form_post(cookie, Body::from("a=1&b=2"));
        let headers = request.headers().clone();
        let answer =
            super::require_session_form::<Counted>(&headers, &console.state, request).await;
        let response = answer.err().unwrap_or_else(|| panic!("{case}: refused"));
        assert_login_redirect(case, &response);
        assert_eq!(PARSED.load(Ordering::SeqCst), 0, "{case}: parsed");
    }
    let request = form_post(Some(&console.admin), Body::from("a=1&b=2"));
    let headers = request.headers().clone();
    let answer = super::require_session_form::<Counted>(&headers, &console.state, request).await;
    assert!(answer.is_ok(), "an admin session is let through");
    assert_eq!(PARSED.load(Ordering::SeqCst), 1, "an admin session");
}

/// POST `request` through the console router.
async fn route(state: &Arc<ConsoleState>, request: Request) -> Response {
    crate::console::router()
        .with_state(state.clone())
        .oneshot(request)
        .await
        .expect("response")
}

/// A refused body that sends one byte and then nothing gets the redirect
/// once `DISCARD_TIME` has passed.
#[tokio::test]
async fn a_refused_body_is_read_for_at_most_the_discard_time() {
    let f = Fixture::new().await;
    let console = console(&f).await;
    // The catalog is set up on real time; the wait below is on paused time,
    // which jumps to the next timer while the server waits for the body.
    tokio::time::pause();
    let stalled =
        futures::stream::once(async { Ok::<_, std::io::Error>(Bytes::from_static(b"a")) })
            .chain(futures::stream::pending());
    let request = form_post(None, Body::from_stream(stalled));
    let start = tokio::time::Instant::now();
    let response = tokio::time::timeout(DISCARD_TIME * 2, route(&console.state, request))
        .await
        .expect("the redirect within twice the discard time");
    assert_login_redirect("a stalled body", &response);
    // The timer wheel of tokio counts in whole milliseconds and rounds a
    // deadline up to the next one.
    let waited = start.elapsed();
    assert!(
        waited >= DISCARD_TIME && waited <= DISCARD_TIME + Duration::from_millis(1),
        "the wait for the body: {waited:?}"
    );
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
    let console = console(&f).await;
    for (case, frames) in [("1 MiB", 16), ("3 MiB", 48)] {
        let alive = Arc::new(Alive::default());
        let source = alive.clone();
        let body = futures::stream::iter(0..frames).map(move |_| {
            Ok::<_, std::io::Error>(Bytes::from_owner(Frame::new(64 * 1024, &source)))
        });
        let request = form_post(None, Body::from_stream(body));
        let response = route(&console.state, request).await;
        assert_login_redirect(case, &response);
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
