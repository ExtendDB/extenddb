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
//! arrive long after. So both read the stored password hash of the caller
//! before and after the body, and answer 401 `Invalid credentials` when it
//! changed or the caller is gone: a password changed or a principal deleted
//! while the body arrived refuses the request, as it did when the check ran
//! after the body. The second read checks no password, so it costs no bcrypt
//! check and counts no failed login.
//!
//! [`discard_refused`] wraps the router: when a handler refuses a request
//! before reading its body, it reads the rest of the body and drops it, so
//! the client that sends the whole body before it reads the answer gets that
//! answer.

use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::rejection::{BytesRejection, JsonRejection};
use axum::extract::{FromRequest, Request};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use extenddb_storage::management_store::PasswordHashStore;
use futures::StreamExt as _;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use serde::de::DeserializeOwned;

/// The most bytes of a refused request's body that [`discard_refused`]
/// reads: the body limit of the management routes, axum's default.
const DISCARD_LIMIT: usize = 2 * 1024 * 1024;

/// The longest [`discard_refused`] waits for the body of a refused request.
/// The body timeout does not bound it, since it restarts with every frame.
const DISCARD_TIME: Duration = Duration::from_secs(10);

/// Why a body was not read.
pub(crate) enum BodyError<R> {
    /// The extractor refused the body.
    Rejected(R),
    /// The caller's credentials changed while the body arrived, or the store
    /// could not be read.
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

/// Read the body of `request` and parse it as JSON `T`.
pub(crate) async fn json<T: DeserializeOwned>(
    store: &dyn PasswordHashStore,
    request: Request,
) -> Result<T, BodyError<JsonRejection>> {
    let principal = basic_principal(request.headers());
    let before = stored_hash(store, principal.as_deref()).await?;
    let parsed = axum::Json::<T>::from_request(request, &()).await;
    unchanged(store, principal.as_deref(), before).await?;
    let axum::Json(body) = parsed.map_err(BodyError::Rejected)?;
    Ok(body)
}

/// Read the body of `request`.
pub(crate) async fn bytes(
    store: &dyn PasswordHashStore,
    request: Request,
) -> Result<Bytes, BodyError<BytesRejection>> {
    let principal = basic_principal(request.headers());
    let before = stored_hash(store, principal.as_deref()).await?;
    let read = Bytes::from_request(request, &()).await;
    unchanged(store, principal.as_deref(), before).await?;
    read.map_err(BodyError::Rejected)
}

/// The principal of a Basic `Authorization` header, as `authenticate` reads it.
fn basic_principal(headers: &HeaderMap) -> Option<String> {
    let encoded = headers
        .get("authorization")?
        .to_str()
        .ok()?
        .strip_prefix("Basic ")?;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    let credentials = String::from_utf8(decoded).ok()?;
    let (principal, _) = credentials.split_once(':')?;
    Some(principal.to_owned())
}

/// The stored password hash of `principal`, found as `authenticate` finds
/// it: an admin of that name, else the IAM user `account_id/user_name`.
async fn stored_hash<R>(
    store: &dyn PasswordHashStore,
    principal: Option<&str>,
) -> Result<Option<String>, BodyError<R>> {
    let Some(principal) = principal else {
        return Ok(None);
    };
    let found = match store.get_admin_password_hash(principal).await {
        Ok(None) => match principal.split_once('/') {
            Some((account_id, user_name)) => {
                store.get_user_password_hash(account_id, user_name).await
            }
            None => Ok(None),
        },
        other => other,
    };
    found.map_err(|e| {
        tracing::error!("Management API: read the caller's password hash: {e:?}");
        BodyError::Refused(StatusCode::INTERNAL_SERVER_ERROR.into_response())
    })
}

/// Refuse with 401 when the caller's stored hash is not `before` any more.
async fn unchanged<R>(
    store: &dyn PasswordHashStore,
    principal: Option<&str>,
    before: Option<String>,
) -> Result<(), BodyError<R>> {
    let after = stored_hash(store, principal).await?;
    if after.is_some() && after == before {
        Ok(())
    } else {
        Err(BodyError::Refused(super::auth::invalid_credentials()))
    }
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

/// Answer a request that the handler refused with 401, 403 or 429 once the
/// rest of its body is read and dropped, up to [`DISCARD_LIMIT`] bytes and
/// [`DISCARD_TIME`]. Nothing of it is kept or parsed. Without this, the
/// connection closes with the body unread, and a client still sending it can
/// get a reset instead of the answer.
pub(crate) async fn discard_refused(request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let rest = Arc::new(Mutex::new(Some(body)));
    let response = next
        .run(Request::from_parts(parts, Body::new(Shared(rest.clone()))))
        .await;
    if matches!(
        response.status(),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
    ) {
        let body = rest.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(body) = body {
            let mut stream = body.into_data_stream();
            let mut read = 0usize;
            let _ = tokio::time::timeout(DISCARD_TIME, async {
                while let Some(Ok(chunk)) = stream.next().await {
                    read += chunk.len();
                    if read > DISCARD_LIMIT {
                        break;
                    }
                }
            })
            .await;
        }
    }
    response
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
