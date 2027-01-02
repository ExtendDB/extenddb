// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Wire-format response construction and error metrics recording.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use extenddb_core::error::{DynamoDbError, SERIALIZATION_FAILURE_BODY, error_document};
use serde_json::Value;

#[cfg(test)]
#[path = "response_tests.rs"]
mod message_key_tests;

/// REQ-WIRE-010: `x-amzn-RequestId` on every response.
/// REQ-WIRE-011: `x-amz-crc32` checksum.
/// REQ-WIRE-012: `Content-Type`: `application/x-amz-json-1.0`.
pub(crate) fn success_response(body: &Value, request_id: &str) -> Response {
    // Fix #8: Use fallback error body instead of empty bytes on serialization failure
    let body_bytes =
        serde_json::to_vec(body).unwrap_or_else(|_| SERIALIZATION_FAILURE_BODY.to_vec());
    let crc = crc32fast::hash(&body_bytes);

    (
        StatusCode::OK,
        [
            ("content-type", "application/x-amz-json-1.0"),
            ("x-amzn-RequestId", request_id),
            ("x-amz-crc32", &crc.to_string()),
        ],
        body_bytes,
    )
        .into_response()
}

/// REQ-ERR-001: `__type` with prefix. REQ-ERR-002: message field, under the
/// key `error_document` picks. REQ-ERR-003: Omit the message field when empty
/// (real `DynamoDB` behavior, verified 2026-05-04).
pub(crate) fn error_response(error: &DynamoDbError, request_id: &str) -> Response {
    let status =
        StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    error_response_with_status(error, request_id, status)
}

/// Build the same wire-format error body as [`error_response`] but with an
/// explicit HTTP status instead of the error's own catalog status.
///
/// The dev-mode host guard refuses a browser request with HTTP 403 while still
/// returning the JSON error body the `DynamoDB` API uses, so it sets the status
/// itself. `AccessDeniedException` carries a 400 in the real `DynamoDB` catalog;
/// here the guard pairs it with 403, which is why the status cannot come from
/// the error.
pub(crate) fn error_response_with_status(
    error: &DynamoDbError,
    request_id: &str,
    status: StatusCode,
) -> Response {
    // The body (`__type`, then `CancellationReasons`, `Item` or
    // `ThrottlingReasons`, then the message, then the `throttlingReasons` of a
    // `ThrottlingException`) is written by the shared `error_document` helper
    // so the wire body and the in-process body come from the same code; this
    // transport adds the HTTP status and headers.
    let body_bytes = error_document(error);
    let crc = crc32fast::hash(&body_bytes);

    (
        status,
        [
            ("content-type", "application/x-amz-json-1.0"),
            ("x-amzn-RequestId", request_id),
            ("x-amz-crc32", &crc.to_string()),
        ],
        body_bytes,
    )
        .into_response()
}

/// Classify and record error metrics for a failed `DynamoDB` request.
///
/// M-2: `ServiceUnavailable` is a system error (503), not a user error.
/// M-3: `TransactionConflict` metric maps to `TransactionConflictException` (OCC
/// conflict on individual items), not `TransactionCanceledException`.
///
/// `UserErrors` carries no table name: CloudWatch reports it per account and
/// Region only, and a 4xx is often a request whose `TableName` broke the
/// rules. A failed condition counts in `ConditionalCheckFailedRequests` and not
/// in `UserErrors`, as CloudWatch's metrics page says. A throttle error counts
/// in `ThrottledRequests` and not in `UserErrors`, as the page says of a
/// throttled request. The server's own bucket records its
/// refusals before dispatch, so a throttle error here is one a backend
/// reported. On `BatchGetItem` and `BatchWriteItem` it answers a batch whose
/// every entry was throttled, the one batch CloudWatch counts in
/// `ThrottledRequests`. `table_name` is the name
/// `request_helpers::metric_table_name` checked, or the one table of such a
/// batch, used by the metrics that carry one. Every metric carries
/// `account_id`, the account the request was authenticated for.
pub(crate) fn record_error_metrics(
    metrics: &extenddb_core::metrics::MetricsCollector,
    error: &DynamoDbError,
    account_id: &str,
    table_name: Option<&str>,
    operation: &str,
) {
    match error {
        DynamoDbError::InternalServerError(_) | DynamoDbError::ServiceUnavailable(_) => {
            metrics.record_system_error(account_id, table_name, operation);
        }
        // HTTP 500 like InternalServerError (M-2 counts a 5xx as a system error).
        DynamoDbError::InternalFailure => {
            metrics.record_system_error(account_id, table_name, operation);
        }
        DynamoDbError::ConditionalCheckFailedException(..) => {
            metrics.record_conditional_check_failure(account_id, table_name, operation);
        }
        DynamoDbError::TransactionConflictException(_) => {
            metrics.record_user_error(account_id, None, operation);
            metrics.record_transaction_conflict(account_id, operation);
        }
        e if e.is_throttle() => {
            metrics.record(
                extenddb_core::metrics::MetricName::ThrottledRequests,
                1.0,
                Some(account_id),
                table_name,
                None,
                Some(operation),
            );
        }
        _ => {
            metrics.record_user_error(account_id, None, operation);
        }
    }
}

/// Record a request refused before dispatch, in the `UpdateContinuousBackups`
/// member type check, the point-in-time recovery check or the authorization
/// step: its error as [`record_error_metrics`]
/// records it, with no table name, and its request count. A storage fault of
/// the authorization step's key info lookup counts in `SystemErrors`, and a
/// refusal in `UserErrors`.
pub(crate) fn record_refused_request(
    metrics: &extenddb_core::metrics::MetricsCollector,
    error: &DynamoDbError,
    account_id: &str,
    operation: &str,
) {
    record_error_metrics(metrics, error, account_id, None, operation);
    metrics.record_request_count(account_id, operation);
}

#[cfg(test)]
mod tests {
    use extenddb_core::metrics::{
        Dimension, MetricName, MetricsCollector, MetricsQuery, TimeWindow,
    };

    use super::*;

    const ACCOUNT: &str = "111111111111";

    /// The dimensions of every snapshot of `metric` in `collector`.
    fn dimensions_of(collector: &MetricsCollector, metric: MetricName) -> Vec<Vec<Dimension>> {
        collector
            .query(&MetricsQuery {
                metric: Some(metric),
                window: Some(TimeWindow::AllTime),
                ..Default::default()
            })
            .into_iter()
            .map(|s| s.dimensions)
            .collect()
    }

    fn has_table(dimensions: &[Dimension]) -> bool {
        dimensions
            .iter()
            .any(|d| matches!(d, Dimension::TableName(_)))
    }

    /// How many times `metric` was recorded in `collector`.
    fn count_of(collector: &MetricsCollector, metric: MetricName) -> u64 {
        collector
            .query(&MetricsQuery {
                metric: Some(metric),
                window: Some(TimeWindow::AllTime),
                ..Default::default()
            })
            .iter()
            .map(|s| s.count)
            .sum()
    }

    /// A refused request counts once in `RequestCount`. A storage fault of
    /// the key info lookup, which `authorize_request` answers 503 or 500,
    /// counts in `SystemErrors` and not in `UserErrors`.
    #[test]
    fn a_refused_request_counts_a_storage_fault_as_a_system_error() {
        let cases = [
            (DynamoDbError::ServiceUnavailable(String::new()), 1, 0),
            (DynamoDbError::InternalServerError(String::new()), 1, 0),
            (DynamoDbError::InternalFailure, 1, 0),
            (DynamoDbError::ValidationException(String::new()), 0, 1),
            (DynamoDbError::AccessDeniedException(String::new()), 0, 1),
        ];
        for (error, system, user) in cases {
            let collector = MetricsCollector::new();
            record_refused_request(&collector, &error, ACCOUNT, "GetItem");
            assert_eq!(
                (
                    count_of(&collector, MetricName::SystemErrors),
                    count_of(&collector, MetricName::UserErrors),
                    count_of(&collector, MetricName::RequestCount),
                ),
                (system, user, 1),
                "{error:?}"
            );
        }
    }

    #[test]
    fn user_errors_carry_no_table_name() {
        let collector = MetricsCollector::new();
        for error in [
            DynamoDbError::ValidationException("bad".to_owned()),
            DynamoDbError::ResourceNotFoundException("missing".to_owned()),
            DynamoDbError::TransactionConflictException("conflict".to_owned()),
        ] {
            record_error_metrics(&collector, &error, ACCOUNT, Some("Orders"), "PutItem");
        }
        let user_errors = dimensions_of(&collector, MetricName::UserErrors);
        assert_eq!(user_errors.len(), 1, "{user_errors:?}");
        assert!(!has_table(&user_errors[0]), "{user_errors:?}");
        // The error still names the account the request was made for, and
        // so does the conflict.
        assert!(
            user_errors[0].contains(&Dimension::AccountId(ACCOUNT.to_owned())),
            "{user_errors:?}"
        );
        let conflicts = dimensions_of(&collector, MetricName::TransactionConflict);
        assert_eq!(conflicts.len(), 1, "{conflicts:?}");
        assert!(
            conflicts[0].contains(&Dimension::AccountId(ACCOUNT.to_owned())),
            "{conflicts:?}"
        );
    }

    /// A failed condition counts in `ConditionalCheckFailedRequests` only.
    #[test]
    fn a_failed_condition_is_not_a_user_error() {
        let collector = MetricsCollector::new();
        record_error_metrics(
            &collector,
            &DynamoDbError::ConditionalCheckFailedException("failed".to_owned(), None, 1.0),
            ACCOUNT,
            Some("Orders"),
            "PutItem",
        );
        assert!(dimensions_of(&collector, MetricName::UserErrors).is_empty());
        assert_eq!(
            dimensions_of(&collector, MetricName::ConditionalCheckFailedRequests).len(),
            1
        );
    }

    /// A throttle error of each class counts in `ThrottledRequests`, under the
    /// table the request named, and not in `UserErrors`.
    #[test]
    fn a_throttle_error_is_a_throttled_request_and_not_a_user_error() {
        for error in [
            DynamoDbError::provisioned_throughput_exceeded("capacity", vec![]),
            DynamoDbError::throttling("throughput", vec![]),
            DynamoDbError::request_limit_exceeded("quota", vec![]),
        ] {
            let collector = MetricsCollector::new();
            record_error_metrics(&collector, &error, ACCOUNT, Some("Orders"), "GetItem");
            record_error_metrics(&collector, &error, ACCOUNT, None, "BatchGetItem");
            assert!(
                dimensions_of(&collector, MetricName::UserErrors).is_empty(),
                "{error:?}"
            );
            let mut throttled = dimensions_of(&collector, MetricName::ThrottledRequests);
            throttled.sort_by_key(|dims| has_table(dims));
            assert_eq!(throttled.len(), 2, "{error:?}: {throttled:?}");
            assert!(!has_table(&throttled[0]), "{error:?}: {throttled:?}");
            assert!(
                throttled[1].contains(&Dimension::TableName("Orders".to_owned())),
                "{error:?}: {throttled:?}"
            );
        }
    }

    #[test]
    fn table_scoped_error_metrics_keep_the_checked_table_name() {
        let collector = MetricsCollector::new();
        record_error_metrics(
            &collector,
            &DynamoDbError::ConditionalCheckFailedException("failed".to_owned(), None, 1.0),
            ACCOUNT,
            Some("Orders"),
            "PutItem",
        );
        record_error_metrics(
            &collector,
            &DynamoDbError::InternalServerError("boom".to_owned()),
            ACCOUNT,
            Some("Orders"),
            "PutItem",
        );
        for metric in [
            MetricName::ConditionalCheckFailedRequests,
            MetricName::SystemErrors,
        ] {
            let dims = dimensions_of(&collector, metric);
            assert_eq!(dims.len(), 1, "{metric:?}: {dims:?}");
            assert!(
                dims[0]
                    .iter()
                    .any(|d| matches!(d, Dimension::TableName(t) if t == "Orders")),
                "{metric:?}: {dims:?}"
            );
            assert!(
                dims[0].contains(&Dimension::AccountId(ACCOUNT.to_owned())),
                "{metric:?}: {dims:?}"
            );
        }
    }
}
