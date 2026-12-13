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

use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, JsonRejection};
use axum::extract::{FromRequest, Request};
use serde::de::DeserializeOwned;

/// Read the body of `request` and parse it as JSON `T`.
pub(crate) async fn json<T: DeserializeOwned>(request: Request) -> Result<T, JsonRejection> {
    let axum::Json(body) = axum::Json::<T>::from_request(request, &()).await?;
    Ok(body)
}

/// Read the body of `request`.
pub(crate) async fn bytes(request: Request) -> Result<Bytes, BytesRejection> {
    Bytes::from_request(request, &()).await
}

/// A request whose body is `value` as JSON, as a client sends it.
#[cfg(test)]
pub(crate) fn json_request(value: &serde_json::Value) -> Request {
    Request::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(axum::body::Body::from(value.to_string()))
        .expect("request")
}
