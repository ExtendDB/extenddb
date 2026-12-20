// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Run each request to its end, whether or not the client is still there.
//!
//! hyper polls a request's future inside the connection's future, so a
//! connection that ends drops the handler at whatever `await` it has
//! reached: on HTTP/2 when the client resets the stream or closes the
//! connection, and on either protocol when the stop's drain bound closes
//! the connection. A request that has written part of its effect then
//! stops there: a BatchWriteItem stores the items before that point and
//! not the rest, and on Cassandra a PutItem stores its base row with one
//! statement and its index rows and stream record with the next. On
//! HTTP/1 a client's close does not end a connection while its request is
//! in flight (`half_close` in `listener::with_request_timeouts`). This
//! layer runs the inner service on a task of its own and waits for it, so
//! a dropped connection drops only the wait.
//!
//! The tasks are counted by [`Requests`]. At most
//! [`MAX_REQUESTS_IN_FLIGHT`] run at once; a request beyond that waits for a
//! slot, for up to the request timeout, before its task starts, and is then
//! answered `ServiceUnavailable`. A client that sends and closes in a loop
//! runs at most that many requests at once. On HTTP/1 each of its requests
//! beyond that keeps its connection while it waits, and starts if a slot
//! frees within the wait. After the listener stops, the server waits for the
//! tasks with [`Requests::ended_within`] before it releases its serving
//! registration.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::Response;
use extenddb_core::error::DynamoDbError;
use tokio::sync::Semaphore;

/// How many requests run at once.
pub(crate) const MAX_REQUESTS_IN_FLIGHT: u32 = 4096;

/// How long shutdown waits for the requests still running after the
/// listener stopped.
pub const REQUEST_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// The running requests: one semaphore permit for each.
#[derive(Clone)]
pub(crate) struct Requests {
    permits: Arc<Semaphore>,
    max: u32,
    /// How long a request waits for a slot.
    slot_wait: Duration,
}

impl Requests {
    pub(crate) fn new(max: u32, slot_wait: Duration) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(max as usize)),
            max,
            slot_wait,
        }
    }

    /// Whether every request ended within `bound`. Called once no new
    /// request can arrive, so taking every permit means none is running.
    pub(crate) async fn ended_within(&self, bound: Duration) -> bool {
        matches!(
            tokio::time::timeout(bound, self.permits.acquire_many(self.max)).await,
            Ok(Ok(_))
        )
    }

    /// What the server returns once its listener stopped, with `served`
    /// the listener's result: its error as it is, or whether every request
    /// ended within `bound`.
    pub(crate) async fn after_listener(
        &self,
        served: anyhow::Result<()>,
        bound: Duration,
    ) -> anyhow::Result<bool> {
        served?;
        let ended = self.ended_within(bound).await;
        if !ended {
            tracing::warn!(
                "Requests were still running {}s after the listener stopped",
                bound.as_secs()
            );
        }
        Ok(ended)
    }
}

/// Middleware: run the rest of the stack on its own task, holding a slot.
///
/// A panic in the handler is resumed here, so it reaches the connection as
/// it did before. `/health` writes nothing and is answered without a slot,
/// so it answers while every slot is held by requests a stalled backend
/// keeps waiting.
pub(crate) async fn run_to_completion(
    State(requests): State<Requests>,
    request: Request,
    next: Next,
) -> Response {
    if request.uri().path() == "/health" {
        return next.run(request).await;
    }
    let slot = tokio::time::timeout(requests.slot_wait, requests.permits.clone().acquire_owned());
    let Ok(Ok(permit)) = slot.await else {
        return unavailable("The server is busy. Retry the request.");
    };
    let task = tokio::spawn(async move {
        let response = next.run(request).await;
        drop(permit);
        response
    });
    match task.await {
        Ok(response) => response,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        // A task the runtime cancelled: only at its shutdown, when the
        // connection goes with it, so no client reads this.
        Err(_) => unavailable("The server is shutting down. Retry the request."),
    }
}

/// The `ServiceUnavailable` answer of a request that did not run.
pub(crate) fn unavailable(message: &str) -> Response {
    let request_id = uuid::Uuid::new_v4().to_string();
    crate::response::error_response(
        &DynamoDbError::ServiceUnavailable(message.to_owned()),
        &request_id,
    )
}

#[cfg(test)]
#[path = "run_to_completion_tests.rs"]
mod tests;
