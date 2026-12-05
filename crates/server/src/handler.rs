// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Main `DynamoDB` request handler with per-segment latency instrumentation.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use extenddb_core::error::DynamoDbError;
use extenddb_engine::OperationContext;
use serde_json::Value;

use crate::AppState;
use crate::request_helpers::{
    authorize_request, extract_operation, extract_table_name, metric_table_name,
};
use crate::response::{error_response, record_error_metrics, success_response};
use crate::throttle_helpers::{
    batch_entry_counts, classify_data_operation, extract_partition_value,
    record_partial_batch_throttle, table_description_to_throughput, throttle_error,
    update_throttle_buckets,
};

/// Main Virtual `DynamoDB` request handler.
/// REQ-WIRE-001: Accept HTTP POST to `/`.
/// REQ-WIRE-002: Parse X-Amz-Target header.
/// SP-WIRE-007: Reject bodies exceeding 16 MB with `RequestEntityTooLargeException`.
#[allow(clippy::too_many_lines)] // sequential request pipeline — splitting would obscure the flow
#[allow(clippy::similar_names)] // auth_start/authz_start and auth_us/authz_us are intentionally parallel
pub(crate) async fn handle_request(
    State(state): State<Arc<AppState>>,
    uri: axum::http::Uri,
    ConnectInfo(peer_addr): ConnectInfo<std::net::SocketAddr>,
    mut headers: HeaderMap,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let handler_start = std::time::Instant::now();

    // HTTP/2 uses :authority instead of Host. Ensure the Host header is
    // populated so SigV4 verification can find it in the canonical request.
    if !headers.contains_key("host")
        && let Some(authority) = uri.authority()
        && let Ok(val) = authority.as_str().parse()
    {
        headers.insert("host", val);
    }
    let request_id = uuid::Uuid::new_v4().to_string();

    // A repeated `host` or `authorization` header was refused before routing
    // (see `repeated_headers`), so each is read as one value from here on.

    // SP-WIRE-007: body limit exceeded → 413. Any other failure to read the
    // body is the body timeout (the client stopped sending) → 408.
    let body = match body {
        Ok(body) => body,
        Err(axum::extract::rejection::BytesRejection::FailedToBufferBody(
            axum::extract::rejection::FailedToBufferBody::LengthLimitError(_),
        )) => {
            return error_response(
                &DynamoDbError::RequestEntityTooLargeException(
                    "Request size has exceeded the maximum allowed size".to_owned(),
                ),
                &request_id,
            );
        }
        Err(_) => {
            return (
                axum::http::StatusCode::REQUEST_TIMEOUT,
                [(axum::http::header::CONNECTION, "close")],
                "request body was not received within the server's request timeout",
            )
                .into_response();
        }
    };

    // A thin binary's observer receives one record per request that reached
    // authentication. The body hash is taken from the raw bytes before they
    // are parsed, and only when an observer is installed; with none, nothing
    // below allocates for a record.
    let observing = state.request_observer.is_some();
    let record_body_hash = observing.then(|| crate::extensions::body_hash(body.as_ref()));

    // Extract operation from X-Amz-Target
    let operation = match extract_operation(&headers) {
        Ok(op) => op,
        Err(e) => return error_response(&e, &request_id),
    };

    // --- Pre-auth request checks ---
    // Real DynamoDB validates the operation name, then the request format
    // (empty body, invalid JSON), before checking authentication: an unknown
    // operation returns UnknownOperationException even without auth headers,
    // and a malformed request gets 400 regardless of auth state.
    // `extenddb_engine::parse_request` makes both checks, in that order; the
    // module doc of extenddb-engine's `src/pre_dispatch.rs` says which checks
    // belong in the engine rather than here.
    let request = match extenddb_engine::parse_request(&operation, &body) {
        Ok(request) => request,
        Err(e) => return error_response(&e, &request_id),
    };

    // --- Authentication through dispatch, inside the request scope ---
    // The scope carries the request id and operation (and the two SDK
    // correlation headers when the client sent them) to every storage read
    // the request makes and to the engine's error mappers, so a fault log line
    // can name the x-amzn-RequestId the client received. The early returns
    // above touch no storage and the response building below runs outside it.
    // One record per observed request, built here once with everything known
    // before authentication. The guard holds it: if the client goes away
    // while the request is in flight, hyper drops this future and the guard's
    // Drop reports the record with status 0. On the normal path the guard
    // hands the record back, the exit completes it (account, status, error
    // type, latency) and reports it once.
    let mut abandon_guard = state
        .request_observer
        .as_ref()
        .map(|observer| AbandonGuard {
            observer: Arc::clone(observer),
            record: Some(crate::extensions::RequestRecord {
                request_id: request_id.clone(),
                operation: operation.clone(),
                table_name: metric_table_name(&operation, request.body(), &state.limits),
                account_id: None,
                status: 0,
                error_type: None,
                latency_us: 0,
                body_hash: record_body_hash.unwrap_or_default(),
                sdk_invocation_id: header_string(&headers, "amz-sdk-invocation-id"),
                sdk_request: header_string(&headers, "amz-sdk-request"),
            }),
            started: handler_start,
        });
    let served = extenddb_storage::request_scope::with_scope(
        request_scope_for(&request_id, &operation, &headers),
        serve_request(
            &state,
            &headers,
            &body,
            peer_addr,
            &request_id,
            &operation,
            request,
        ),
    )
    .await;
    let mut record = abandon_guard.as_mut().and_then(AbandonGuard::disarm);
    let Served {
        account_id,
        table_name,
        metric_table,
        partition_value,
        batch_entries,
        dispatch_result,
        auth_us,
        authz_us,
        throttle_us,
        dispatch_us,
    } = match served {
        Ok(served) => served,
        Err(refused) => {
            // A refusal before dispatch (authentication, the point-in-time
            // recovery refusal, authorization or the throttle) is observed
            // too: the operation and table are known and the error names the
            // cause, and a throttle report that could not see throttled
            // requests would be wrong about retries.
            let response = error_response(&refused.error, &request_id);
            if let (Some(observer), Some(mut record)) =
                (state.request_observer.as_ref(), record.take())
            {
                record.account_id = refused.account_id;
                record.status = response.status().as_u16();
                record.error_type = Some(refused.error.error_type().to_owned());
                record.latency_us = elapsed_us(handler_start);
                observe(observer.as_ref(), record);
            }
            return response;
        }
    };

    // --- Response segment ---
    let response_start = std::time::Instant::now();
    let mut succeeded = false;
    let mut record_error_type = None;
    let response = match dispatch_result {
        Ok(result) => {
            update_throttle_buckets(
                &state.throttle,
                &operation,
                &account_id,
                table_name.as_deref(),
                &result.body,
            );
            // A batch a backend served partially is a throttle the server's own
            // bucket never saw; count it so the metrics do not read as zero.
            record_partial_batch_throttle(
                &state.metrics,
                &account_id,
                &operation,
                &result.metrics.throttled_tables,
            );

            let m = &result.metrics;
            if let Some(ref tn) = metric_table {
                if m.read_capacity_units > 0.0 {
                    state.metrics.record(
                        extenddb_core::metrics::MetricName::ConsumedReadCapacityUnits,
                        m.read_capacity_units,
                        Some(&account_id),
                        Some(tn),
                        m.index_name.as_deref(),
                        Some(&operation),
                    );
                }
                if m.write_capacity_units > 0.0 {
                    state.metrics.record(
                        extenddb_core::metrics::MetricName::ConsumedWriteCapacityUnits,
                        m.write_capacity_units,
                        Some(&account_id),
                        Some(tn),
                        m.index_name.as_deref(),
                        Some(&operation),
                    );
                }
                if m.returned_item_count > 0 {
                    state.metrics.record_returned_items(
                        &account_id,
                        tn,
                        &operation,
                        m.returned_item_count,
                    );
                }
                if m.returned_bytes > 0 {
                    state.metrics.record_returned_bytes(
                        &account_id,
                        tn,
                        &operation,
                        m.returned_bytes,
                    );
                }
            }
            // Throttle buckets stay keyed by the name the request sent, which
            // is the name they were registered under above.
            if let Some(ref tn) = table_name {
                state.throttle.consume_with_partition(
                    &account_id,
                    tn,
                    m.read_capacity_units,
                    m.write_capacity_units,
                    partition_value.as_deref(),
                );
            }

            succeeded = true;
            success_response(&result.body, &request_id)
        }
        Err(e) => {
            record_error_metrics(
                &state.metrics,
                &e,
                &account_id,
                metric_table.as_deref(),
                &operation,
            );
            // A throttle error from a batch is the engine's answer to a batch
            // whose every entry a backend throttled: each entry is a throttle
            // event, as on a 200. A throttle the backend reports on the catalog
            // read also comes out as the batch's throttle error and counts every
            // entry; the service has no such failure.
            if e.is_throttle()
                && let Some(entries) = &batch_entries
            {
                record_partial_batch_throttle(&state.metrics, &account_id, &operation, entries);
            }
            if observing {
                record_error_type = Some(e.error_type().to_owned());
            }
            error_response(&e, &request_id)
        }
    };
    #[allow(clippy::cast_precision_loss)]
    let response_us = response_start.elapsed().as_micros() as f64;

    // Record per-segment latency breakdown and total latency.
    #[allow(clippy::cast_precision_loss)]
    let total_us = handler_start.elapsed().as_micros() as f64;
    // `SuccessfulRequestLatency` counts successful requests only, as
    // CloudWatch's does.
    if succeeded {
        state
            .metrics
            .record_latency(&account_id, metric_table.as_deref(), &operation, total_us);
    }
    state.metrics.record_request_count(&account_id, &operation);
    state.metrics.record_segments(
        &account_id,
        &operation,
        metric_table.as_deref(),
        extenddb_core::metrics::LatencySegments {
            auth_us,
            authz_us,
            throttle_us,
            dispatch_us,
            response_us,
            total_us,
        },
    );

    // P79: Request-level trace logging.
    tracing::debug!(
        request_id = %request_id,
        operation = %operation,
        table = table_name.as_deref().unwrap_or("-"),
        auth_us = auth_us,
        authz_us = authz_us,
        throttle_us = throttle_us,
        dispatch_us = dispatch_us,
        response_us = response_us,
        total_us = total_us,
        "request complete"
    );

    // The observed exit for every request that reached dispatch.
    if let (Some(observer), Some(mut record)) = (state.request_observer.as_ref(), record.take()) {
        record.account_id = Some(account_id.to_string());
        record.status = response.status().as_u16();
        record.error_type = record_error_type;
        record.latency_us = elapsed_us(handler_start);
        observe(observer.as_ref(), record);
    }

    response
}

/// Microseconds since `start`, saturating.
fn elapsed_us(start: std::time::Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// Hand one record to the observer. A panic in `on_response` is caught and
/// logged with the request id, and the response is sent as usual: the
/// request may have applied a write, and a connection closed without a
/// response makes an SDK send that write again.
fn observe(
    observer: &dyn crate::extensions::RequestObserver,
    record: crate::extensions::RequestRecord,
) {
    let request_id = record.request_id.clone();
    let call = std::panic::AssertUnwindSafe(|| observer.on_response(record));
    if std::panic::catch_unwind(call).is_err() {
        tracing::error!(
            request_id = %request_id,
            "the request observer panicked; the response is sent as usual"
        );
    }
}

/// Holds the one record of an observed request while `serve_request` runs.
/// If the handler future is dropped before its normal exit (the client went
/// away while the request was in flight), `Drop` reports the record with
/// status 0, so a record of attempts includes the request the client gave up
/// on. On the normal path `disarm` hands the record back for the exit to
/// complete and report. A handler that panics drops the guard during
/// unwinding; the observer is not called then, since a panic in the observer
/// at that point would abort the process. When no panic is unwinding,
/// `observe` catches a panic in the observer here as on the other exits.
struct AbandonGuard {
    observer: Arc<dyn crate::extensions::RequestObserver>,
    record: Option<crate::extensions::RequestRecord>,
    started: std::time::Instant,
}

impl AbandonGuard {
    fn disarm(&mut self) -> Option<crate::extensions::RequestRecord> {
        self.record.take()
    }
}

impl Drop for AbandonGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            return;
        }
        if let Some(mut record) = self.record.take() {
            record.latency_us = elapsed_us(self.started);
            observe(self.observer.as_ref(), record);
        }
    }
}

/// A refusal before dispatch, with the account authentication had produced
/// when it had. The table name is on the record already, from the parsed
/// body; there is no `From` for the bare error, so every refusal site states
/// the account.
struct Refused {
    error: DynamoDbError,
    account_id: Option<String>,
}

/// What the request produced between authentication and the end of dispatch:
/// the dispatch result and what the response segment needs to account for it.
struct Served {
    account_id: Arc<str>,
    table_name: Option<String>,
    metric_table: Option<String>,
    partition_value: Option<String>,
    /// The entries of a batch by table, for the throttle events of a batch
    /// whose every entry a backend throttled; `None` for any other request.
    batch_entries: Option<std::collections::BTreeMap<String, u32>>,
    dispatch_result: Result<extenddb_engine::DispatchResult, DynamoDbError>,
    auth_us: f64,
    authz_us: f64,
    throttle_us: f64,
    dispatch_us: f64,
}

/// Authenticate, authorize, throttle and dispatch one request. Every storage
/// read the request makes happens here, so `handle_request` runs this whole
/// future inside the request scope. A refusal before dispatch returns `Err`
/// with the account the refusal had resolved; a dispatch error is inside
/// `Served::dispatch_result`, because the response segment accounts for it
/// differently.
#[allow(clippy::too_many_lines)] // sequential request pipeline
async fn serve_request(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    body: &Bytes,
    peer_addr: std::net::SocketAddr,
    request_id: &str,
    operation: &str,
    request: extenddb_engine::ParsedRequest<'_>,
) -> Result<Served, Refused> {
    // --- Auth segment ---
    let auth_start = std::time::Instant::now();
    let identity = state
        .auth
        .authenticate(headers, body)
        .await
        .map_err(|error| Refused {
            error,
            account_id: None,
        })?;
    #[allow(clippy::cast_precision_loss)]
    let auth_us = auth_start.elapsed().as_micros() as f64;

    let account_id: Arc<str> = match &identity {
        extenddb_auth::AuthIdentity::User { account_id, .. }
        | extenddb_auth::AuthIdentity::RoleSession { account_id, .. } => {
            Arc::from(account_id.as_str())
        }
    };

    // Point-in-time recovery is not in this release: `admit` refuses a restore
    // and an enable here, for every caller and before any table is read, where
    // the service would authorize them first. The point-in-time refusal is the
    // only one `admit` makes, so the log line names it.
    let input: Value = match request.admit() {
        Ok(input) => input,
        Err(e) => {
            tracing::warn!(
                request_id = %request_id,
                operation = %operation,
                principal = crate::authz_resource::cross_account::principal_arn(&identity),
                "Point-in-time recovery refused"
            );
            record_error_metrics(&state.metrics, &e, &account_id, None, operation);
            state.metrics.record_request_count(&account_id, operation);
            return Err(Refused {
                error: e,
                account_id: Some(account_id.to_string()),
            });
        }
    };

    // --- Authz segment ---
    let authz_start = std::time::Instant::now();
    let authorized_key_info;
    let item_authorizer;
    {
        if state.catalog_store.is_none() {
            tracing::error!("Authorization required but catalog_store is not configured");
            return Err(Refused {
                error: DynamoDbError::AccessDeniedException(
                    "User: is not authorized to perform this operation".to_owned(),
                ),
                account_id: Some(account_id.to_string()),
            });
        }
        // aws:SourceIp is the connection peer address; aws:UserAgent is the
        // User-Agent header. Behind a proxy only the peer address is trusted,
        // never an X-Forwarded-For header.
        let source_ip = crate::authorization::condition_source_ip(&peer_addr);
        let user_agent = headers
            .get("user-agent")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned);
        authorized_key_info = authorize_request(
            state,
            &identity,
            &input,
            operation,
            &account_id,
            Some(source_ip.as_str()),
            user_agent.as_deref(),
        )
        .await
        .map_err(|error| Refused {
            error,
            account_id: Some(account_id.to_string()),
        })?;
        // The engine authorizes each PartiQL statement through it.
        item_authorizer =
            crate::item_authz::for_request(state, identity, &account_id, source_ip, user_agent);
    }
    #[allow(clippy::cast_precision_loss)]
    let authz_us = authz_start.elapsed().as_micros() as f64;

    // Dispatch
    let ctx = OperationContext {
        storage: state.storage.clone(),
        backup: state.backup_runtime.clone(),
        limits: state.limits.clone(),
        region: state.region.clone(),
        account_id,
        import_paths: state.import_paths.clone(),
        export_paths: state.export_paths.clone(),
        authorized_key_info,
        auth_cache: state.auth_cache.clone(),
        table_key_info_lookup: Some(
            state.table_key_info_cache.clone() as Arc<dyn extenddb_storage::TableKeyInfoLookup>
        ),
        item_authorizer: Some(item_authorizer),
    };

    let table_name = extract_table_name(&input);
    // The table the metrics are recorded under: the request's `TableName` only
    // when the operation acts on the table it names and the name passes the
    // table name rules, with a table ARN reduced to its name. See
    // `metric_table_name`.
    let metric_table = metric_table_name(operation, &input, &state.limits);

    // --- Throttle segment ---
    let throttle_start = std::time::Instant::now();
    let (is_read_op, is_write_op) = classify_data_operation(operation);
    let partition_value = extract_partition_value(&input, operation);
    // A name the table name rules refuse (length or pattern), and the ARN of
    // a table in another Region, are not throttled: the engine answers them
    // as it does with capacity left. The service refuses such a name before
    // any throttle (measured 2026-11-25 with GetItem and PutItem on `ab`, an
    // empty name, 256 characters and the ARN of a table in another Region).
    // The ARN of a table in this account and Region is checked by the name it
    // carries, and a throttle refusal names that table.
    if let Some(ref tn) = table_name
        && (is_read_op || is_write_op)
        && let name = crate::authz_resource::key_lookup_name(tn, &state.region, &ctx.account_id)
        && extenddb_core::validation::validate_table_name(&name, &state.limits).is_ok()
    {
        if !state.throttle.is_registered(&ctx.account_id, tn)
            && let Ok(desc) = ctx
                .storage
                .describe_table(
                    &ctx.account_id,
                    extenddb_core::types::DescribeTableInput {
                        table_name: tn.clone(),
                    },
                )
                .await
        {
            let throughput = table_description_to_throughput(&desc);
            state
                .throttle
                .register_table(&ctx.account_id, tn, throughput);
        }

        let result = state.throttle.check_capacity_with_partition(
            &ctx.account_id,
            tn,
            is_read_op,
            is_write_op,
            partition_value.as_deref(),
        );
        if let Some(cause) = result.cause() {
            let throttled_read = matches!(
                result,
                extenddb_core::throttle::ThrottleResult::ThrottledRead(_)
            );
            let metric = if throttled_read {
                extenddb_core::metrics::MetricName::ReadThrottleEvents
            } else {
                extenddb_core::metrics::MetricName::WriteThrottleEvents
            };
            state.metrics.record(
                metric,
                1.0,
                Some(&ctx.account_id),
                metric_table.as_deref(),
                None,
                Some(operation),
            );
            state.metrics.record(
                extenddb_core::metrics::MetricName::ThrottledRequests,
                1.0,
                Some(&ctx.account_id),
                metric_table.as_deref(),
                None,
                Some(operation),
            );
            // The service names the throttled resource and the limit on a
            // throttle: one reason with the table ARN, the same string
            // DescribeTable returns as TableArn. The error class, the message
            // and the limit follow the bucket that refused and the table's
            // billing mode.
            let table_arn =
                extenddb_storage::util::table_arn(&state.region, &ctx.account_id, &name);
            return Err(Refused {
                error: throttle_error(cause, throttled_read, &table_arn),
                account_id: Some(ctx.account_id.to_string()),
            });
        }
    }
    #[allow(clippy::cast_precision_loss)]
    let throttle_us = throttle_start.elapsed().as_micros() as f64;

    // --- Dispatch segment ---
    // The entries of a batch, for the throttle events of a batch whose every
    // entry a backend throttled: the engine answers that one with the error
    // alone (`input` moves into the dispatch).
    let batch_entries = batch_entry_counts(operation, &input);
    let dispatch_start = std::time::Instant::now();
    let dispatch_result =
        extenddb_engine::dispatch(operation, input, &ctx, &state.server_addr).await;
    #[allow(clippy::cast_precision_loss)]
    let dispatch_us = dispatch_start.elapsed().as_micros() as f64;
    // P120c: Record storage query metrics for the request's dispatch phase.
    let category = match operation {
        "CreateTable"
        | "DeleteTable"
        | "DescribeTable"
        | "ListTables"
        | "UpdateTable"
        | "TagResource"
        | "UntagResource"
        | "ListTagsOfResource"
        | "DescribeTimeToLive"
        | "UpdateTimeToLive"
        | "UpdateContinuousBackups"
        | "DescribeContinuousBackups"
        | "CreateGlobalSecondaryIndex"
        | "DeleteGlobalSecondaryIndex" => extenddb_core::metrics::QueryCategory::Catalog,
        "AssumeRole" => extenddb_core::metrics::QueryCategory::Auth,
        _ => extenddb_core::metrics::QueryCategory::Data,
    };
    state.metrics.record_storage_query(
        extenddb_core::metrics::QuerySource::Request,
        category,
        dispatch_us,
    );

    Ok(Served {
        account_id: ctx.account_id,
        table_name,
        metric_table,
        partition_value,
        batch_entries,
        dispatch_result,
        auth_us,
        authz_us,
        throttle_us,
        dispatch_us,
    })
}

/// The scope the request runs inside from authentication through dispatch:
/// the request id the response will carry in `x-amzn-RequestId`, the
/// operation from `X-Amz-Target`, and the two SDK correlation headers when the
/// client sent them. Cost: two `String` clones per request plus the header
/// copies.
fn request_scope_for(
    request_id: &str,
    operation: &str,
    headers: &HeaderMap,
) -> extenddb_storage::RequestScope {
    extenddb_storage::RequestScope::new(request_id.to_owned(), operation.to_owned())
        .with_sdk_headers(
            header_string(headers, "amz-sdk-invocation-id"),
            header_string(headers, "amz-sdk-request"),
        )
}

/// The longest SDK correlation header value the scope carries. The SDKs send
/// a UUID and a short attempt counter; a longer value is read as absent, so a
/// client cannot place arbitrary text of any length in a backend's log line.
const MAX_SDK_HEADER_LEN: usize = 256;

/// The value of header `name` as an owned string, or `None` when the header is
/// absent, holds a byte outside printable ASCII (space through tilde) and tab,
/// or is longer than [`MAX_SDK_HEADER_LEN`]. A header value cannot hold CR or
/// LF, so a value that reads as present cannot split a log line.
fn header_string(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .filter(|s| s.len() <= MAX_SDK_HEADER_LEN)
        .map(str::to_owned)
}

#[cfg(test)]
mod observer_tests;
#[cfg(test)]
mod request_scope_tests;
#[cfg(test)]
mod start_server_tests;
#[cfg(test)]
mod throttle_wire_tests;
