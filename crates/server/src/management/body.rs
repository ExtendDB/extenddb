// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The body of a management request, read once the caller is checked.
//!
//! A handler that takes a body takes the whole request as its last argument
//! and reads the body with [`json`] or [`bytes`] after its credential and
//! permission checks. An extractor such as `axum::Json` runs before the
//! handler, so a caller without credentials would get the body's error, which
//! names the fields of the route's body, and the server would read and parse
//! the body of a caller it has not checked.
//!
//! Both read the request as the extractor of the same name does, so a checked
//! caller gets the answer that extractor gives: 415 without a JSON
//! `Content-Type`, 413 over the body limit, 400 for a body that is not JSON
//! and 422 for JSON of the wrong shape.
//!
//! The credentials are checked when the headers arrive, and the body can
//! arrive long after. So both take what `authenticate_verified` accepted and
//! check after the body that it still holds ([`super::auth::verify_again`]):
//! a password changed or a principal deleted while the body arrived refuses
//! the request and counts as a failed login, as it did when the check ran
//! after the body, and a password set to the same value passes.
//!
//! [`discard_refused`] wraps the router, and [`takes_body`] marks the
//! answers of the routes that take a body. When such a route refuses a
//! request before reading its body, the rest of the body is read and dropped
//! for a short time, so the client that sends the whole body before it reads
//! the answer gets that answer and keeps its connection. A body that has not
//! arrived by then is answered with `Connection: close`. A route without a
//! body answers at once.

use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::rejection::{BytesRejection, JsonRejection};
use axum::extract::{FromRequest, Request};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use extenddb_storage::CatalogStore;
use futures::StreamExt as _;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use serde::de::DeserializeOwned;

use super::auth::{Verified, verify_again};

/// The most bytes of a refused request's body that [`discard_refused`]
/// reads: the body limit of the management routes, axum's default.
const DISCARD_LIMIT: usize = 2 * 1024 * 1024;

/// The longest [`discard_refused`] reads the body of a refused request. The
/// body timeout does not bound it, since it restarts with every frame.
const DISCARD_TIME: Duration = Duration::from_secs(1);

/// The longest [`discard_refused`] waits for the first byte of the body of a
/// refused request, so a body announced and not sent is answered after it.
/// Once a byte has arrived, only [`DISCARD_TIME`] and [`DISCARD_LIMIT`] bound
/// the rest, so a body that arrives in parts a round trip apart is read to
/// its end.
const DISCARD_FIRST_BYTE: Duration = Duration::from_millis(100);

/// Why a body was not read.
pub(crate) enum BodyError<R> {
    /// The extractor refused the body.
    Rejected(R),
    /// The caller's credentials no longer hold after the body, or they could
    /// not be checked.
    Refused(Response),
}

impl<R: IntoResponse> IntoResponse for BodyError<R> {
    fn into_response(self) -> Response {
        match self {
            Self::Rejected(rejection) => rejection.into_response(),
            Self::Refused(response) => response,
        }
    }
}

/// Read the body of `request` and parse it as JSON `T`, once `caller` is
/// checked again.
pub(crate) async fn json<T: DeserializeOwned>(
    store: &dyn CatalogStore,
    caller: &Verified,
    request: Request,
) -> Result<T, BodyError<JsonRejection>> {
    let parsed = axum::Json::<T>::from_request(request, &()).await;
    verify_again(caller, store)
        .await
        .map_err(BodyError::Refused)?;
    let axum::Json(body) = parsed.map_err(BodyError::Rejected)?;
    Ok(body)
}

/// Read the body of `request`, once `caller` is checked again.
pub(crate) async fn bytes(
    store: &dyn CatalogStore,
    caller: &Verified,
    request: Request,
) -> Result<Bytes, BodyError<BytesRejection>> {
    let read = Bytes::from_request(request, &()).await;
    verify_again(caller, store)
        .await
        .map_err(BodyError::Refused)?;
    read.map_err(BodyError::Rejected)
}

/// A body that the handler reads while [`discard_refused`] keeps the rest.
struct Shared(Arc<Mutex<Option<Body>>>);

impl HttpBody for Shared {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let mut body = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match body.as_mut() {
            Some(body) => Pin::new(body).poll_frame(cx),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        let body = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        body.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> SizeHint {
        let body = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        body.as_ref().map(HttpBody::size_hint).unwrap_or_default()
    }
}

/// The mark that [`takes_body`] puts on the answer of a route that takes a
/// body.
#[derive(Clone, Copy)]
struct TakesBody;

/// Mark the answer of a route that takes a body, for [`discard_refused`].
pub(crate) async fn takes_body(mut response: Response) -> Response {
    response.extensions_mut().insert(TakesBody);
    response
}

/// Whether `response` carries the mark of [`takes_body`].
#[cfg(test)]
pub(crate) fn marked_takes_body(response: &Response) -> bool {
    response.extensions().get::<TakesBody>().is_some()
}

/// Answer a request that a route that takes a body refused with 401, 403 or
/// 429 once the rest of its body is read and dropped, if its first byte
/// arrives within [`DISCARD_FIRST_BYTE`], up to [`DISCARD_LIMIT`] bytes and
/// [`DISCARD_TIME`] in all. Nothing of it is kept or parsed. A body not read to its end by then is answered with
/// `Connection: close`. Without this, the connection closes with the body
/// unread, and a client still sending it can get a reset instead of the
/// answer. A route without a body, or a request that is not refused, is
/// answered at once.
pub(crate) async fn discard_refused(request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let rest = Arc::new(Mutex::new(Some(body)));
    let mut response = next
        .run(Request::from_parts(parts, Body::new(Shared(rest.clone()))))
        .await;
    let takes_body = response.extensions_mut().remove::<TakesBody>().is_some();
    if takes_body
        && matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
        )
    {
        let body = rest.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(body) = body
            && !read_to_end(body).await
        {
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("close"));
        }
    }
    response
}

/// Read and drop `body` within the bounds of [`discard_refused`]. Whether it
/// was read to its end.
async fn read_to_end(body: Body) -> bool {
    let mut stream = body.into_data_stream();
    let mut read = 0usize;
    let started = tokio::time::Instant::now();
    let deadline = started + DISCARD_TIME;
    let mut wait = started + DISCARD_FIRST_BYTE;
    loop {
        match tokio::time::timeout_at(wait, stream.next()).await {
            Ok(None) => return true,
            Ok(Some(Ok(chunk))) => {
                read += chunk.len();
                if read > DISCARD_LIMIT {
                    return false;
                }
                if read > 0 {
                    wait = deadline;
                }
            }
            Ok(Some(Err(_))) | Err(_) => return false,
        }
    }
}

/// A request whose body is `value` as JSON, as the test admin sends it.
#[cfg(test)]
pub(crate) fn json_request(value: &serde_json::Value) -> Request {
    let headers = super::create_cached_created_at_tests::Fixture::admin_headers();
    Request::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .header(
            axum::http::header::AUTHORIZATION,
            headers[axum::http::header::AUTHORIZATION].clone(),
        )
        .body(axum::body::Body::from(value.to_string()))
        .expect("request")
}
