// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Main `DynamoDB` request handler with per-segment latency instrumentation.
//!
//! Extracted from `lib.rs` to keep both files under the 500-line limit.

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
use crate::response::{
    error_response, record_error_metrics, record_refused_request, success_response,
};
use crate::throttle_helpers::{
    classify_data_operation, extract_partition_value, table_description_to_throughput,
    throttle_error, update_throttle_buckets,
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
    // recurse. Neither builds a tree; the first holds at most about six
    // copies of the body besides the caller's (the retry's copy and the
    // scratch buffer each grow by doubling, and the texts of raw values wait
    // in a list), the second only a
    // stack of the open containers (see request_parse), and the body is parsed once the caller is
    // authenticated (#1416). No check before authentication reads a member of
    // the body: the operation comes from the X-Amz-Target header, and the
    // table name, ARN and limit checks run in `authorize_request`.
    // Do not parse the body into a tree above this line: the handler test in
    // `request_parse_memory_tests` fails when this thread builds a tree before
    // `authenticate` (#1416). The test counts the heap of the calling thread
    // only, so a tree built on another thread (`std::thread::scope` in the
    // check, `spawn_blocking` above it) is not seen by it.
    let depth = crate::request_parse::nesting_depth(&body);
    let pre_auth_check = crate::request_parse::check_before_authentication(&body, depth);
    if let Err(e) = pre_auth_check {
        return error_response(&e, &request_id);
    }

    // --- Auth segment ---
    let auth_start = std::time::Instant::now();
    let identity = match state.auth.authenticate(&headers, &body).await {
        Ok(id) => id,
        Err(e) => return error_response(&e, &request_id),
    };
    #[allow(clippy::cast_precision_loss)]
    let auth_us = auth_start.elapsed().as_micros() as f64;

    // The body is parsed now, on a thread whose stack
    // `REQUEST_WORKER_STACK_SIZE` sizes for the ceiling.
    let input: Value = match crate::request_parse::parse_request_value(&body, depth) {
        Ok(v) => v,
        Err(e) => return error_response(&e, &request_id),
    };

    let account_id: Arc<str> = match &identity {
        extenddb_auth::AuthIdentity::User { account_id, .. }
        | extenddb_auth::AuthIdentity::RoleSession { account_id, .. } => {
            Arc::from(account_id.as_str())
        }
    };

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
            record_refused_request(&state.metrics, &e, &account_id, &operation);
            return error_response(&e, &request_id);
        }
    };

    // A SearchVectors request is checked before it is authorized, as far as
    // the checks need no table: the body, IndexName, SearchVector, TopK, the
    // expression maps, the projection and the search condition. They run once
    // the table name passes `check_table_name_chars`, or at once for a body
    // that lacks a required member, which the service names before it refuses
    // a name. Otherwise a table name outside its pattern answers first, from
    // `authorize_request`, and no length check applies to the table name here
    // (#1462). The checked request goes to the engine at dispatch, so the
    // checks run once. A failure is recorded in the request metrics as an
    // engine error is: the error, the request count and the latency segments,
    // the checks' time as the dispatch segment.
    let mut checked_search = None;
    if operation == "SearchVectors"
        && (crate::table_name_gate::check_table_name_chars(&operation, &input, &account_id).is_ok()
            || extenddb_engine::search_vectors_lacks_required_member(&input))
    {
        let check_start = std::time::Instant::now();
        match extenddb_engine::check_search_vectors_request(
            &input,
            &state.storage,
            &account_id,
            &state.limits,
        )
        .await
        {
            Ok(checked) => checked_search = Some(checked),
            Err(e) => {
                #[allow(clippy::cast_precision_loss)]
                let dispatch_us = check_start.elapsed().as_micros() as f64;
                let metric_table = metric_table_name(&operation, &input, &state.limits);
                record_error_metrics(
                    &state.metrics,
                    &e,
                    &account_id,
                    metric_table.as_deref(),
                    &operation,
                );
                let response_start = std::time::Instant::now();
                let response = error_response(&e, &request_id);
                #[allow(clippy::cast_precision_loss)]
                let response_us = response_start.elapsed().as_micros() as f64;
                #[allow(clippy::cast_precision_loss)]
                let total_us = handler_start.elapsed().as_micros() as f64;
                state.metrics.record_request_count(&account_id, &operation);
                state.metrics.record_segments(
                    &account_id,
                    &operation,
                    &extenddb_core::metrics::LatencySegments {
                        auth_us,
                        authz_us: 0.0,
                        throttle_us: 0.0,
                        dispatch_us,
                        response_us,
                        total_us,
                    },
                );
                return response;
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
            return error_response(
                &DynamoDbError::AccessDeniedException(
                    "User: is not authorized to perform this operation".to_owned(),
                ),
                &request_id,
            );
        }
        match authorize_request(
            &state,
            &identity,
            &input,
            &operation,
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
                // refuses does. A storage fault of the key info lookup records
                // SystemErrors in place of UserErrors.
                record_refused_request(&state.metrics, &e, &account_id, &operation);
                return error_response(&e, &request_id);
            }
        }
        // The engine authorizes each PartiQL statement through it.
        item_authorizer = crate::item_authz::for_request(
            &state,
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

    let table_name = extract_table_name(&input);
    // The table the metrics are recorded under: the request's `TableName` only
    // when the operation acts on the table it names and the name passes the
    // table name rules, with a table ARN reduced to its name. See
    // `metric_table_name`.
    let metric_table = metric_table_name(&operation, &input, &state.limits);

    // --- Throttle segment ---
    let throttle_start = std::time::Instant::now();
    let (is_read_op, is_write_op) = classify_data_operation(&operation);
    // The partition key's name comes from the key info authorization read.
    let partition_value = extract_partition_value(
        &input,
        &operation,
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
                Some(&operation),
            );
            state.metrics.record(
                extenddb_core::metrics::MetricName::ThrottledRequests,
                1.0,
                Some(&ctx.account_id),
                metric_table.as_deref(),
                None,
                Some(&operation),
            );
            // The service names the throttled resource and the limit on a
            // throttle: one reason with the table ARN, the same string
            // DescribeTable returns as TableArn. The error class, the message
            // and the limit follow the bucket that refused and the table's
            // billing mode.
            let table_arn =
                extenddb_storage::util::table_arn(&state.region, &ctx.account_id, &name);
            return error_response(
                &throttle_error(cause, throttled_read, &table_arn),
                &request_id,
            );
        }
    }
    #[allow(clippy::cast_precision_loss)]
    let throttle_us = throttle_start.elapsed().as_micros() as f64;

    let bare_nesting = expected_nesting_is_bare(&operation, depth, &input);

    // --- Dispatch segment ---
    let dispatch_start = std::time::Instant::now();
    // An index read with key info older than the table runs once more (see
    // `index_read_rerun`).
    let rerun_input = crate::index_read_rerun::input(&operation, &input);
    let mut dispatch_result = match checked_search {
        Some(checked) => extenddb_engine::handle_checked_search_vectors(checked, &ctx).await,
        None => extenddb_engine::dispatch(&operation, input, &ctx, &state.server_addr).await,
    };
    if let Some(input) = rerun_input
        && crate::index_read_rerun::wanted(&dispatch_result, &ctx, table_name.as_deref())
    {
        dispatch_result = match authorize_request(
            &state,
            &identity,
            &input,
            &operation,
            &ctx.account_id,
            Some(source_ip.as_str()),
            user_agent.as_deref(),
        )
        .await
        {
            Ok(ki) => {
                ctx.authorized_key_info = ki;
                extenddb_engine::dispatch(&operation, input, &ctx, &state.server_addr).await
            }
            Err(e) => Err(e),
        };
    }
    if bare_nesting {
        dispatch_result = dispatch_result.map_err(bare_nesting_text);
    }
    #[allow(clippy::cast_precision_loss)]
    let dispatch_us = dispatch_start.elapsed().as_micros() as f64;
    // P120c: Record storage query metrics for the request's dispatch phase.
    let category = match operation.as_str() {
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

    // --- Response segment ---
    let response_start = std::time::Instant::now();
    let mut succeeded = false;
    let response = match dispatch_result {
        Ok(result) => {
            update_throttle_buckets(
                &state.throttle,
                &operation,
                &ctx.account_id,
                table_name.as_deref(),
                &result.body,
            );

            let m = &result.metrics;
            if let Some(ref tn) = metric_table {
                if m.read_capacity_units > 0.0 {
                    state.metrics.record(
                        extenddb_core::metrics::MetricName::ConsumedReadCapacityUnits,
                        m.read_capacity_units,
                        Some(&ctx.account_id),
                        Some(tn),
                        m.index_name.as_deref(),
                        Some(&operation),
                    );
                }
                if m.write_capacity_units > 0.0 {
                    state.metrics.record(
                        extenddb_core::metrics::MetricName::ConsumedWriteCapacityUnits,
                        m.write_capacity_units,
                        Some(&ctx.account_id),
                        Some(tn),
                        m.index_name.as_deref(),
                        Some(&operation),
                    );
                }
                if m.returned_item_count > 0 {
                    state.metrics.record_returned_items(
                        &ctx.account_id,
                        tn,
                        &operation,
                        m.returned_item_count,
                    );
                }
                if m.returned_bytes > 0 {
                    state.metrics.record_returned_bytes(
                        &ctx.account_id,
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
                    &ctx.account_id,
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
                &ctx.account_id,
                metric_table.as_deref(),
                &operation,
            );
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
        state.metrics.record_latency(
            &ctx.account_id,
            metric_table.as_deref(),
            &operation,
            total_us,
        );
    }
    state
        .metrics
        .record_request_count(&ctx.account_id, &operation);
    state.metrics.record_segments(
        &ctx.account_id,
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

    response
}

/// Whether the service reads this request in its older form for the nesting
/// refusal of an `Expected` value: a `PutItem`, `UpdateItem` or `DeleteItem`
/// body of 128 JSON levels or more. There it sends the nesting text without
/// `1 validation error detected: ` (measured 2026-12-14, us-east-1: a `Value`
/// of 62 nested maps, 128 levels, gets the text alone, and one of 61 maps
/// around a string set, 127 levels, gets the prefix). A body with
/// `ExpressionAttributeValues` is left out: the nesting text there comes from
/// those values, which the service names in its older form (#1858).
fn expected_nesting_is_bare(operation: &str, depth: usize, input: &Value) -> bool {
    depth >= 128
        && matches!(operation, "PutItem" | "UpdateItem" | "DeleteItem")
        && input
            .get("ExpressionAttributeValues")
            .is_none_or(Value::is_null)
}

/// `err` without `1 validation error detected: ` when it is the nesting text,
/// and unchanged otherwise.
fn bare_nesting_text(err: DynamoDbError) -> DynamoDbError {
    use extenddb_core::partiql::params::NESTING_MESSAGE;
    match err {
        DynamoDbError::ValidationException(message)
            if message.strip_prefix("1 validation error detected: ") == Some(NESTING_MESSAGE) =>
        {
            DynamoDbError::ValidationException(NESTING_MESSAGE.to_owned())
        }
        other => other,
    }
}

#[cfg(test)]
mod expected_nesting_tests {
    use super::{bare_nesting_text, expected_nesting_is_bare};
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::partiql::params::NESTING_MESSAGE;
    use serde_json::json;

    #[test]
    fn the_prefix_goes_from_128_levels_on_the_three_writes_only() {
        let expected = json!({"TableName": "t", "Expected": {}});
        let with_values = json!({"TableName": "t", "ExpressionAttributeValues": {}});
        for op in ["PutItem", "UpdateItem", "DeleteItem"] {
            assert!(expected_nesting_is_bare(op, 128, &expected), "{op}");
            assert!(!expected_nesting_is_bare(op, 127, &expected), "{op}");
            assert!(!expected_nesting_is_bare(op, 200, &with_values), "{op}");
        }
        assert!(!expected_nesting_is_bare(
            "TransactWriteItems",
            200,
            &expected
        ));
    }

    #[test]
    fn only_the_prefixed_nesting_text_changes() {
        let text = |err| match err {
            DynamoDbError::ValidationException(message) => message,
            other => panic!("{other:?}"),
        };
        let wrapped = format!("1 validation error detected: {NESTING_MESSAGE}");
        assert_eq!(
            text(bare_nesting_text(DynamoDbError::ValidationException(
                wrapped
            ))),
            NESTING_MESSAGE
        );
        let other =
            "1 validation error detected: The parameter cannot be converted to a numeric value: x";
        assert_eq!(
            text(bare_nesting_text(DynamoDbError::ValidationException(
                other.to_owned()
            ))),
            other
        );
    }
}

#[cfg(test)]
mod throttle_wire_tests;

#[cfg(test)]
#[path = "handler_member_order_tests.rs"]
mod member_order_tests;
