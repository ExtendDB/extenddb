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

use self::expected_nesting::{bare_nesting_text, older_form, older_form_expected};
use crate::AppState;
use crate::request_helpers::{
    acts_on_table_name, authorize_request, extract_operation, extract_table_name, metric_table_name,
};
use crate::response::{
    error_response, record_error_metrics, record_refused_request, success_response,
};
use crate::throttle_helpers::{
    classify_data_operation, extract_partition_value, record_partial_batch_throttle,
    table_description_to_throughput, throttle_error, update_throttle_buckets,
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

    // --- Pre-auth operation validation ---
    // Real DynamoDB validates the operation name before checking authentication.
    // An unknown operation returns UnknownOperationException even without auth
    // headers. `extenddb_engine::check_operation` is the first of the engine's
    // two steps, and `admit` below is the second; the module doc of
    // extenddb-engine's `src/pre_dispatch.rs` says which checks belong in the
    // engine rather than here.
    let known_operation = match extenddb_engine::check_operation(&operation) {
        Ok(known_operation) => known_operation,
        Err(e) => return error_response(&e, &request_id),
    };

    // --- Pre-auth body validation ---
    // The service checks the request's JSON syntax before authentication at
    // every depth but refuses an over deep body only after it (measured
    // 2026-11-19: unsigned, a 20000 wrapper PutItem is
    // MissingAuthenticationTokenException, and the same body without its last
    // byte SerializationException). Its check passes a body of zero bytes
    // (measured 2026-11-20: unsigned, an empty DescribeTable body is
    // MissingAuthenticationTokenException, and a body of one space is
    // SerializationException). So an empty body is parsed, and refused, only
    // after authentication. Any other body within serde_json's default depth
    // is read here with the parser's own rules, as it always was, but builds no
    // tree. A deeper one only has its syntax checked, by a walk that does not
    // recurse, and so does a shallower one the parser refuses for an invalid
    // UTF-8 byte or a lone surrogate escape in a string. Neither builds a tree; the first holds at most about six
    // copies of the body besides the caller's, and up to twice 1.8 times the
    // body more for a capacity figure past the float range (the retry's copies and the
    // scratch buffer each grow by doubling, and the texts of raw values wait
    // in a list), the second only a
    // stack of the open containers (see request_parse), and the body is parsed once the caller is
    // authenticated (#1416). `SearchVectors` skips this check because the
    // service authenticates it before reading the body (measured 2026-12-19:
    // unsigned, a cut SearchVectors body is MissingAuthenticationTokenException).
    // No check before authentication reads a member of
    // the body: the operation comes from the X-Amz-Target header, and the
    // table name, ARN and limit checks run in `authorize_request`.
    // Do not parse the body into a tree above this line: the handler test in
    // `request_parse_memory_tests` fails when this thread builds a tree before
    // `authenticate` (#1416). The test counts the heap of the calling thread
    // only, so a tree built on another thread (`std::thread::scope` in the
    // check, `spawn_blocking` above it) is not seen by it.
    let (depth, first_value_depth) = crate::request_parse::nesting_depths(&body);
    let pre_auth_check =
        crate::request_parse::check_before_authentication_for_operation(&body, depth, &operation);
    if let Err(e) = pre_auth_check {
        return error_response(&e, &request_id);
    }

    // A request signed in the Authorization header that also carries the
    // X-Amz-Algorithm query parameter is refused here, after the checks above
    // and before the header is verified (measured 2026-12-12, see
    // extenddb_auth::sigv4::presigned_query).
    if let Err(e) = extenddb_auth::sigv4::presigned_query::refuse_header_with_presigned_query(
        uri.query(),
        &headers,
    ) {
        return error_response(&e, &request_id);
    }

    // --- Authentication through dispatch, inside the request scope ---
    // The scope carries the request id and operation (and the two SDK
    // correlation headers when the client sent them) to every storage read
    // the request makes and to the engine's error mappers, so a fault log line
    // can name the x-amzn-RequestId the client received. The early returns
    // above touch no storage and the response building below runs outside it.
    // One record per observed request, built here once with everything known
    // before authentication. The guard holds it: if this future is dropped
    // while the request is in flight, the guard's Drop reports the record
    // with status 0. A server stop drops a request still running when the
    // runtime ends. A client that goes away leaves the request running,
    // because each request runs to its end on a task of its own
    // (`run_to_completion`). On the normal path the guard hands the record
    // back, the exit completes it (account, table, status, error type,
    // latency) and reports it once. The table comes from the parsed body, and
    // the body is parsed only after authentication.
    let mut abandon_guard = state
        .request_observer
        .as_ref()
        .map(|observer| AbandonGuard {
            observer: Arc::clone(observer),
            record: Some(crate::extensions::RequestRecord {
                request_id: request_id.clone(),
                operation: operation.clone(),
                table_name: None,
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
            known_operation,
            first_value_depth,
        ),
    )
    .await;
    let mut record = abandon_guard.as_mut().and_then(AbandonGuard::disarm);
    let Served {
        account_id,
        table_name,
        metric_table,
        partition_value,
        batch_throttle_events,
        dispatch_result,
        auth_us,
        authz_us,
        throttle_us,
        dispatch_us,
    } = match served {
        Ok(served) => served,
        Err(refused) => {
            // A refusal before dispatch (authentication, the parse of the
            // body, the UpdateContinuousBackups member types, the
            // point-in-time recovery refusal, the older-form member checks,
            // authorization or the throttle) is observed too: the
            // operation is known, the table is known once the body is parsed,
            // the error names the cause, and a
            // throttle report that could not see throttled requests would be
            // wrong about retries.
            let response = error_response(&refused.error, &request_id);
            if let (Some(observer), Some(mut record)) =
                (state.request_observer.as_ref(), record.take())
            {
                record.account_id = refused.account_id;
                record.table_name = refused.table_name;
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
        Ok(mut result) => {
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

            record_consumed(
                &state,
                &account_id,
                &operation,
                metric_table.as_deref(),
                table_name.as_deref(),
                partition_value.as_deref(),
                &result.metrics,
            );

            succeeded = true;
            extenddb_core::types::order_answer(&operation, &mut result.body);
            success_response(&result.body, &request_id)
        }
        Err(e) => {
            // A write whose condition failed consumed the write units of the
            // item the condition was checked on, with or without
            // `ReturnConsumedCapacity`, though the answer carries none. They
            // count in the metrics of `metric_table`, the `TableName` of a
            // DeleteItem, PutItem or UpdateItem, which is empty for
            // ExecuteStatement. The write throttle takes none of them: on a
            // table of 1 write unit, the service refused none of 300 back to
            // back DeleteItems whose condition failed on an item of 2,996
            // bytes, nor 100 such PutItems and 100 such UpdateItems (measured
            // 2026-12-19).
            let units = e.condition_check_write_units();
            if units > 0.0 {
                record_consumed(
                    &state,
                    &account_id,
                    &operation,
                    metric_table.as_deref(),
                    None,
                    None,
                    &extenddb_engine::DispatchMetrics {
                        write_capacity_units: units,
                        ..Default::default()
                    },
                );
            }
            // A batch whose every entry was throttled counts in
            // `ThrottledRequests` under its table when it names one table,
            // and under the operation alone when it names more (measured
            // 2026-12-05 on BatchGetItem in every minute that had one).
            let throttled_table = match (e.is_throttle(), batch_throttle_events.len()) {
                (true, 1) => batch_throttle_events.keys().next().map(String::as_str),
                _ => metric_table.as_deref(),
            };
            record_error_metrics(&state.metrics, &e, &account_id, throttled_table, &operation);
            // A throttle error from a batch is the engine's answer to a batch
            // whose every entry a backend throttled: its entries are throttle
            // events, as on a 200. A throttle that the backend reports on a
            // table lookup also comes out as the batch's throttle error. Every
            // table is looked up before the first read or write, so that
            // batch records no throttle events and its `ThrottledRequests`
            // point names no table. The service has no such failure.
            if e.is_throttle() {
                record_partial_batch_throttle(
                    &state.metrics,
                    &account_id,
                    &operation,
                    &batch_throttle_events,
                );
            }
            if observing {
                record_error_type = Some(e.error_type().to_owned());
            }
            extenddb_core::types::in_answer_order(&operation, || error_response(&e, &request_id))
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
        &extenddb_core::metrics::LatencySegments {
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
        record.table_name = metric_table;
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
/// logged with the request id, and the caller goes on. An exit then sends its
/// response as usual: the request may have applied a write, and a connection
/// closed without a response makes an SDK send that write again.
fn observe(
    observer: &dyn crate::extensions::RequestObserver,
    record: crate::extensions::RequestRecord,
) {
    let request_id = record.request_id.clone();
    let call = std::panic::AssertUnwindSafe(|| observer.on_response(record));
    if std::panic::catch_unwind(call).is_err() {
        tracing::error!(
            request_id = %request_id,
            "the request observer panicked; the panic is caught"
        );
    }
}

/// Holds the one record of an observed request while `serve_request` runs.
/// If the handler future is dropped before its normal exit (a server stop
/// dropped the request while it was still running), `Drop` reports the
/// record with status 0, so every request that reached authentication gets a
/// record. On the normal path `disarm` hands the record back for the exit to
/// complete and report. A handler that panics drops the guard during
/// unwinding; the guard does not call the observer then, so a request whose
/// handler panics gets no record. `observe` catches a panic in the observer
/// here as on the other exits.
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

/// A refusal before dispatch, with the account that authentication produced
/// and the table that the parsed body names (`metric_table_name`), each
/// `None` when the refusal came before the step that produces it. There is no
/// `From` for the bare error, so every refusal site states both.
struct Refused {
    error: DynamoDbError,
    account_id: Option<String>,
    table_name: Option<String>,
}

/// What the request produced between authentication and the end of dispatch:
/// the dispatch result and what the response segment needs to account for it.
struct Served {
    account_id: Arc<str>,
    table_name: Option<String>,
    metric_table: Option<String>,
    partition_value: Option<String>,
    /// The throttle events the engine kept for a batch whose every entry a
    /// backend throttled; empty for any other request.
    batch_throttle_events: std::collections::BTreeMap<String, u32>,
    dispatch_result: Result<extenddb_engine::DispatchResult, DynamoDbError>,
    auth_us: f64,
    authz_us: f64,
    throttle_us: f64,
    dispatch_us: f64,
}

/// Authenticate, authorize, throttle and dispatch one request. Every storage
/// read the request makes happens here, so `handle_request` runs this whole
/// future inside the request scope. A refusal before dispatch returns `Err`
/// with the account and table the refusal had resolved, apart from a failed
/// `SearchVectors` check. That check's error, like a dispatch error, is inside
/// `Served::dispatch_result`, because the response segment accounts for it
/// differently.
#[allow(clippy::too_many_lines)] // sequential request pipeline
#[allow(clippy::too_many_arguments)]
async fn serve_request(
    state: &Arc<AppState>,
    headers: &HeaderMap,
    body: &Bytes,
    peer_addr: std::net::SocketAddr,
    request_id: &str,
    operation: &str,
    known_operation: extenddb_engine::KnownOperation<'_>,
    depth: usize,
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
            table_name: None,
        })?;
    #[allow(clippy::cast_precision_loss)]
    let auth_us = auth_start.elapsed().as_micros() as f64;

    let account_id: Arc<str> = match &identity {
        extenddb_auth::AuthIdentity::User { account_id, .. }
        | extenddb_auth::AuthIdentity::RoleSession { account_id, .. } => {
            Arc::from(account_id.as_str())
        }
    };

    // The body is parsed now, on a thread whose stack
    // `REQUEST_WORKER_STACK_SIZE` sizes for the ceiling.
    let mut input: Value =
        match crate::request_parse::parse_request_value_for_operation(body, depth, operation) {
            Ok(input) => input,
            Err(error) => {
                return Err(Refused {
                    error,
                    account_id: Some(account_id.to_string()),
                    table_name: None,
                });
            }
        };
    crate::request_parse::mark_integer_members(operation, body, &mut input);
    extenddb_engine::truncate_int32_members(operation, &mut input, || {
        crate::request_parse::member_texts_as_read(body)
    });
    crate::request_figures::mark_capacity_figures(operation, body, &mut input);
    // The service reads an UpdateContinuousBackups body in written order and
    // answers its first member of another JSON type, or a repeated member,
    // ahead of every check after the body parse (see
    // `continuous_backups_members`).
    if operation == "UpdateContinuousBackups"
        && let Err(error) = crate::continuous_backups_members::check(body)
    {
        record_refused_request(&state.metrics, &error, &account_id, operation);
        return Err(Refused {
            error,
            account_id: Some(account_id.to_string()),
            table_name: metric_table_name(operation, &input, &state.limits),
        });
    }

    // Point-in-time recovery is not in this release: `admit` refuses a restore
    // here, for every caller and before any table is read, where the service
    // would authorize it first. An enable is admitted and refused by its
    // handler once its table is found. The point-in-time refusal is the only
    // one `admit` makes, so the log line names it.
    let input: Value = match known_operation.with_body(input).admit() {
        Ok(input) => input,
        Err(e) => {
            tracing::warn!(
                request_id = %request_id,
                operation = %operation,
                principal = crate::authz_resource::cross_account::principal_arn(&identity),
                "Point-in-time recovery refused"
            );
            record_refused_request(&state.metrics, &e, &account_id, operation);
            return Err(Refused {
                error: e,
                account_id: Some(account_id.to_string()),
                // `admit` refuses only `RestoreTableToPointInTime`, for which
                // `metric_table_name` names no table.
                table_name: None,
            });
        }
    };

    // A PutItem, UpdateItem or DeleteItem that the service reads in its older
    // form gets the member checks, the parameter checks, then the
    // `AttributeUpdates` nesting check of that form ahead of the table name
    // gate in `authorize_request` (see `extenddb_engine::check_older_form_members`,
    // `check_older_form_expressions` and `check_older_form_attribute_updates`).
    // A request that `cross_account::find` names another account's table in
    // skips them, so `authorize_request` answers it as main does: with the
    // cross-account refusal when the ARN passes the table name gate. The
    // service refuses such an ARN with `AccessDeniedException` ahead of the
    // member faults (measured 2026-12-17, us-east-1, PutItem at 204 JSON
    // levels with a `ReturnValues` fault).
    let older = older_form(operation, depth, &input);
    if older
        && crate::authz_resource::cross_account::find(operation, &input, &account_id).is_none()
        && let Err(e) = extenddb_engine::check_older_form_members(operation, &input, &state.limits)
            .and_then(|()| extenddb_engine::check_older_form_expressions(operation, &input))
            .and_then(|()| {
                extenddb_engine::check_older_form_attribute_updates(
                    operation,
                    &input,
                    &state.limits,
                )
                .map_err(bare_nesting_text)
            })
    {
        record_refused_request(&state.metrics, &e, &account_id, operation);
        return Err(Refused {
            error: e,
            account_id: Some(account_id.to_string()),
            table_name: metric_table_name(operation, &input, &state.limits),
        });
    }

    // A SearchVectors request is checked before it is authorized, as far as
    // the checks need no table: the body, the member bounds, the table and
    // index names, TopK, the expression maps, the projection and the search
    // condition. A table ARN gets the gate's ARN rules among the name checks,
    // as one clause with no count in front, as the service answers it. The
    // checked request goes to the engine at dispatch, so the checks run once.
    // A failure is recorded in the request metrics as an engine error is: the
    // error, the request count and the latency segments, the checks' time as
    // the dispatch segment.
    let mut checked_search = None;
    if operation == "SearchVectors" {
        let check_start = std::time::Instant::now();
        let table_arn = |arn: &str| {
            crate::arn_gate::check_table_name_arn(operation, arn, &account_id, &state.region)
                .map_err(|e| match e {
                    DynamoDbError::ValidationException(m) => DynamoDbError::ValidationException(
                        m.strip_prefix("1 validation error detected: ")
                            .map_or(m.clone(), str::to_owned),
                    ),
                    other => other,
                })
        };
        match extenddb_engine::check_search_vectors_request(
            &input,
            body,
            &state.storage,
            &account_id,
            &state.limits,
            &table_arn,
        )
        .await
        {
            Ok(checked) => checked_search = Some(checked),
            Err(e) => {
                #[allow(clippy::cast_precision_loss)]
                let dispatch_us = check_start.elapsed().as_micros() as f64;
                return Ok(Served {
                    table_name: extract_table_name(&input),
                    metric_table: metric_table_name(operation, &input, &state.limits),
                    account_id,
                    partition_value: None,
                    batch_throttle_events: std::collections::BTreeMap::new(),
                    dispatch_result: Err(e),
                    auth_us,
                    authz_us: 0.0,
                    throttle_us: 0.0,
                    dispatch_us,
                });
            }
        }
    }

    // --- Authz segment ---
    let authz_start = std::time::Instant::now();
    // aws:SourceIp is the connection peer address; aws:UserAgent is the
    // User-Agent header. Behind a proxy only the peer address is trusted,
    // never an X-Forwarded-For header.
    let source_ip = crate::authorization::condition_source_ip(&peer_addr);
    let user_agent = headers
        .get("user-agent")
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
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
                table_name: metric_table_name(operation, &input, &state.limits),
            });
        }
        match authorize_request(
            state,
            &identity,
            &input,
            operation,
            &account_id,
            Some(source_ip.as_str()),
            user_agent.as_deref(),
        )
        .await
        {
            Ok(ki) => authorized_key_info = ki,
            Err(e) => {
                // A request refused here (a table name or ARN that breaks the
                // rules, a batch outside its count limits, an IAM denial)
                // records UserErrors and RequestCount, as a request the engine
                // refuses does. A single-item request with a value of the
                // wrong JSON type gets that fault first, as the service reads
                // the body before it checks anything, and it records
                // UserErrors. A name refused beside a body of the older form
                // gets that form's answer. Otherwise a storage fault of the
                // key info lookup records SystemErrors in place of UserErrors.
                let e = extenddb_engine::single_item_refusal(operation, &input, &state.limits, e);
                record_refused_request(&state.metrics, &e, &account_id, operation);
                return Err(Refused {
                    error: e,
                    account_id: Some(account_id.to_string()),
                    table_name: metric_table_name(operation, &input, &state.limits),
                });
            }
        }
        // The engine authorizes each PartiQL statement through it.
        item_authorizer = crate::item_authz::for_request(
            state,
            identity.clone(),
            &account_id,
            source_ip.clone(),
            user_agent.clone(),
        );
    }
    #[allow(clippy::cast_precision_loss)]
    let authz_us = authz_start.elapsed().as_micros() as f64;

    // Dispatch
    let mut ctx = OperationContext {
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

    // The table the throttle checks and charges: the request's `TableName`
    // only when the operation acts on the table it names. A stray member in a
    // batch, transaction or PartiQL request names no table (#1536, #1688).
    let table_name = extract_table_name(&input).filter(|_| acts_on_table_name(operation));
    // The table the metrics are recorded under: the request's `TableName` only
    // when the operation acts on the table it names and the name passes the
    // table name rules, with a table ARN reduced to its name. See
    // `metric_table_name`.
    let metric_table = metric_table_name(operation, &input, &state.limits);

    // --- Throttle segment ---
    let throttle_start = std::time::Instant::now();
    let (is_read_op, is_write_op) = classify_data_operation(operation);
    // The partition key's name comes from the key info authorization read.
    let partition_value = extract_partition_value(
        &input,
        operation,
        table_name
            .as_deref()
            .and_then(|tn| ctx.authorized_key_info.get(tn))
            .and_then(Option::as_ref),
    );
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
                table_name: metric_table,
            });
        }
    }
    #[allow(clippy::cast_precision_loss)]
    let throttle_us = throttle_start.elapsed().as_micros() as f64;

    let older_expected = older_form_expected(older, &input);

    // --- Dispatch segment ---
    // The throttle events of a batch whose every entry a backend throttled:
    // the engine answers that one with the error alone and keeps its events
    // here.
    let mut batch_throttle_events = std::collections::BTreeMap::new();
    let dispatch_start = std::time::Instant::now();
    // An index read with key info older than the table runs once more (see
    // `index_read_rerun`).
    let rerun_input = crate::index_read_rerun::input(operation, &input);
    let mut dispatch_result = match checked_search {
        Some(checked) => extenddb_engine::handle_checked_search_vectors(checked, &ctx).await,
        // In the older form the key (the item on PutItem) is read one
        // attribute at a time after authorization, as the engine reads it
        // in the other form (see `extenddb_engine::check_older_form_key`).
        None => match older
            .then(|| extenddb_engine::check_older_form_key(operation, &input, &state.limits))
        {
            Some(Err(e)) => Err(e),
            _ => {
                extenddb_engine::dispatch_with_throttle_events(
                    operation,
                    input,
                    &ctx,
                    &state.server_addr,
                    &mut batch_throttle_events,
                )
                .await
            }
        },
    };
    if let Some(input) = rerun_input
        && crate::index_read_rerun::wanted(&dispatch_result, &ctx, table_name.as_deref())
    {
        dispatch_result = match authorize_request(
            state,
            &identity,
            &input,
            operation,
            &ctx.account_id,
            Some(source_ip.as_str()),
            user_agent.as_deref(),
        )
        .await
        {
            Ok(ki) => {
                ctx.authorized_key_info = ki;
                extenddb_engine::dispatch(operation, input, &ctx, &state.server_addr).await
            }
            Err(e) => Err(e),
        };
    }
    if let Some(expected) = &older_expected {
        dispatch_result = dispatch_result
            .map_err(|err| extenddb_engine::older_form_expected_fault(expected, err));
    }
    // In the older form the nesting text goes without the prefix. The
    // parameter checks above answer every body in that form that carries
    // `ExpressionAttributeValues` beside `Expected` or with no expression.
    if older {
        dispatch_result = dispatch_result.map_err(bare_nesting_text);
    }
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
        batch_throttle_events,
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

/// Record the units, items and bytes `m` counts in the metrics of
/// `metric_table`, and take its units from the throttle buckets of
/// `table_name`. The buckets stay keyed by the name the request sent, which is
/// the name the throttle segment registered them under.
fn record_consumed(
    state: &AppState,
    account_id: &str,
    operation: &str,
    metric_table: Option<&str>,
    table_name: Option<&str>,
    partition_value: Option<&str>,
    m: &extenddb_engine::DispatchMetrics,
) {
    if let Some(tn) = metric_table {
        if m.read_capacity_units > 0.0 {
            state.metrics.record(
                extenddb_core::metrics::MetricName::ConsumedReadCapacityUnits,
                m.read_capacity_units,
                Some(account_id),
                Some(tn),
                m.index_name.as_deref(),
                Some(operation),
            );
        }
        if m.write_capacity_units > 0.0 {
            state.metrics.record(
                extenddb_core::metrics::MetricName::ConsumedWriteCapacityUnits,
                m.write_capacity_units,
                Some(account_id),
                Some(tn),
                m.index_name.as_deref(),
                Some(operation),
            );
        }
        if m.returned_item_count > 0 {
            state
                .metrics
                .record_returned_items(account_id, tn, operation, m.returned_item_count);
        }
        if m.returned_bytes > 0 {
            state
                .metrics
                .record_returned_bytes(account_id, tn, operation, m.returned_bytes);
        }
    }
    if let Some(tn) = table_name {
        state.throttle.consume_with_partition(
            account_id,
            tn,
            m.read_capacity_units,
            m.write_capacity_units,
            partition_value,
        );
    }
}

mod expected_nesting;

#[cfg(test)]
mod number_range_wire_tests;
#[cfg(test)]
mod observer_tests;
#[cfg(test)]
mod request_scope_tests;
#[cfg(test)]
mod scan_select_limits_tests;
#[cfg(test)]
mod start_server_tests;
#[cfg(test)]
mod stray_table_name_tests;
#[cfg(test)]
mod throttle_wire_tests;

#[cfg(test)]
#[path = "handler_member_order_tests.rs"]
mod member_order_tests;

#[cfg(test)]
mod failed_condition_tests;

#[cfg(test)]
mod search_vectors_name_tests;
