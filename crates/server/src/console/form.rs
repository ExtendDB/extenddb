// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The form body of a console request, read once the session is checked.
//!
//! A handler of a route that needs a session and takes a form takes the
//! whole request as its last argument and reads the form with [`read`] after
//! its session check. The extractor `axum::Form` runs before the handler, so a
//! request without a session would get the form's error, which names the
//! fields of the route's form, and the server would read and parse the body
//! of a caller it has not checked.
//!
//! [`read`] reads the request as `axum::Form` does, so a request with a
//! session gets the answer that extractor gives: 415 without a form
//! `Content-Type`, 413 over the body limit and 422 for a form of the wrong
//! shape.
//!
//! A request that fails the session check has its body read by [`discard`],
//! which neither parses nor keeps it. A client that sends the whole body
//! before it reads the answer then gets the answer, and the connection can
//! serve the next request, as it could when the server read the form first.

use std::time::Duration;

use axum::extract::rejection::FormRejection;
use axum::extract::{FromRequest, Request};
use futures::StreamExt;
use serde::de::DeserializeOwned;

/// The most of a refused request's body that [`discard`] reads: the body
/// limit of the console's routes, which use axum's default of 2 MiB. Over it
/// the form would have been refused with 413.
pub(crate) const DISCARD_LIMIT: usize = 2 * 1024 * 1024;

/// How long [`discard`] reads a refused request's body. The body timeout of
/// the server starts again with each frame, so a body sent a byte at a time
/// is bounded here.
pub(crate) const DISCARD_TIME: Duration = Duration::from_secs(10);

/// Read and drop the body of `request`, up to [`DISCARD_LIMIT`] bytes and
/// for at most [`DISCARD_TIME`]. Each frame is dropped as it arrives.
pub(crate) async fn discard(request: Request) {
    let mut frames = request.into_body().into_data_stream();
    let _ = tokio::time::timeout(DISCARD_TIME, async move {
        let mut read = 0usize;
        while let Some(Ok(frame)) = frames.next().await {
            read = read.saturating_add(frame.len());
            if read > DISCARD_LIMIT {
                break;
            }
        }
    })
    .await;
}

/// Read the body of `request` and parse it as the form `T`.
pub(crate) async fn read<T: DeserializeOwned>(request: Request) -> Result<T, FormRejection> {
    let axum::Form(form) = axum::Form::<T>::from_request(request, &()).await?;
    Ok(form)
}

/// A POST request whose body is `fields` as a form, as a browser sends it.
#[cfg(test)]
pub(crate) fn request(fields: &[(&str, &str)]) -> Request {
    let body = fields
        .iter()
        .map(|(name, value)| format!("{}={}", encode(name), encode(value)))
        .collect::<Vec<_>>()
        .join("&");
    Request::builder()
        .method(axum::http::Method::POST)
        .header(
            axum::http::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(axum::body::Body::from(body))
        .expect("request")
}

/// `text` percent-encoded for a form body.
#[cfg(test)]
fn encode(text: &str) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}
