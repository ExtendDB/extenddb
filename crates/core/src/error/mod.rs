// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
mod messages;

pub use messages::{
    ErrorMessageKey, INVALID_START_KEY, INVALID_STREAM_ARN, MISSING_SHARD_ITERATOR,
    QUERY_KEY_CONDITION_NOT_SUPPORTED, error_message, hash_attributes_without_equality,
    missed_key_schema_element, missed_range_element, query_conditions_exceed_key_attributes,
    validation_error, validation_errors, validation_errors_detected,
};

use serde::ser::{SerializeMap as _, Serializer as _};

use crate::types::{CancellationReason, Item};

/// One entry of the reasons list the service returns on a throttle error.
/// Measured against Amazon DynamoDB on 2026-10-20 (435 raw throttle bodies,
/// one Region) and 2026-10-24 (9,622, two Regions): every reasons list that
/// was present carried exactly one entry of this shape.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ThrottlingReason {
    /// `ResourceType + OperationType + LimitType`, for example
    /// `TableWriteProvisionedThroughputExceeded` or
    /// `IndexReadProvisionedThroughputExceeded`.
    pub reason: String,
    /// The table or index ARN, the string `DescribeTable` returns as
    /// `TableArn` or `IndexArn`.
    pub resource: String,
}

/// The `ProvisionedThroughputExceededException` message the service sends
/// when a table's own provisioned capacity is exceeded, on every read and
/// write operation, and on a hot key or an index read of a provisioned
/// table. Measured 2026-10-20 (424 of 424: 423 writes on the table's own
/// capacity and one hot-key write) and 2026-10-24 (1,538 read throttles on
/// the table's own capacity, 648 index reads and 162 writes in a second
/// Region, all carrying this text; the 104 index-write bodies of that run
/// carry a different message naming global secondary indexes,
/// [`INDEX_WRITE_PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE`]). Trailing period.
pub const PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE: &str = "The level of configured provisioned throughput for the table was exceeded. Consider increasing your provisioning level with the UpdateTable API.";

/// The `ProvisionedThroughputExceededException` message the service sends
/// when a write to the base table is held back by a provisioned global
/// secondary index's write capacity. Measured 2026-10-24 (104
/// `BatchWriteItem`) and 2026-10-25 (5,876 bodies: 2,376 `PutItem`, 2,000
/// `UpdateItem` and 1,500 single-item `TransactWriteItems`), every body
/// carrying this text with the reason
/// `IndexWriteProvisionedThroughputExceeded` and the index ARN. No trailing
/// period. An index read past its read capacity carries the table message.
pub const INDEX_WRITE_PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE: &str = "The level of configured provisioned throughput for one or more global secondary indexes of the table was exceeded. Consider increasing your provisioning level for the under-provisioned global secondary indexes with the UpdateTable API";

/// The `ThrottlingException` message the service sends on an on-demand table
/// whose partition is hot. Measured 2026-10-20 (11 of 11) and 2026-10-24
/// (7,070 of 7,070, two Regions). No trailing period.
pub const THROTTLING_EXCEPTION_MESSAGE: &str = "Throughput exceeds the current capacity of your table or index. DynamoDB is automatically scaling your table or index so please try again shortly. If exceptions persist, check if you have a hot key: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html";

/// `RequestLimitExceeded` wording. The API Reference (PutItem Errors, read
/// 2026-10-20) describes the error as throughput exceeding the account's
/// quota and points at Support for an increase; the wire `message` field has
/// not been measured, so this text is the documented description.
pub const REQUEST_LIMIT_EXCEEDED_MESSAGE: &str = "Throughput exceeds the current throughput quota for your account. Please contact Amazon Web Services Support to request a quota increase.";

/// The `ExpiredIteratorException` message for a shard iterator older than its
/// 15-minute lifetime. The lifetime is documented under `GetShardIterator` in
/// the API Reference ("A shard iterator expires 15 minutes after it is
/// returned to the requester",
/// <https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_GetShardIterator.html>).
///
/// The message was measured on 2026-10-22 in us-east-1: two iterators, read
/// with `GetRecords` 15 min 20 s and 16 min 30 s after `GetShardIterator`
/// returned them, both answered HTTP 400 `ExpiredIteratorException` with
/// this text. The first response is quoted in the
/// `stream_errors_use_the_streams_namespace` test.
pub const EXPIRED_ITERATOR_MESSAGE: &str = "Shard iterator has expired";

/// The `TrimmedDataAccessException` message: the exception's description
/// under Errors for `GetRecords` and `GetShardIterator` in the API Reference
/// (<https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_GetRecords.html>).
/// It is not a captured response. No read below a shard's trim horizon was
/// provoked on the service, so the text the service sends is unmeasured, and
/// the same Errors entries give a different `message` text, "The data you
/// are trying to access has been trimmed." The one measured Streams error
/// whose Errors entry documents a `message` member,
/// `ExpiredIteratorException`, sent "Shard iterator has expired", where the
/// `GetRecords` entry documents "The provided iterator exceeds the maximum
/// age allowed.", so a documented `message` member is not taken as the wire
/// text.
pub const TRIMMED_DATA_ACCESS_MESSAGE: &str =
    "The operation attempted to read past the oldest stream record in a shard.";

/// All Virtual `DynamoDB` error types with HTTP status codes.
///
/// REQ-ERR-001 through REQ-ERR-004: error JSON format, status codes, and SDK retry behavior.
/// SP-ERR-002: HTTP status codes match the real `DynamoDB` error catalog exactly.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum DynamoDbError {
    #[error("{0}")]
    ValidationException(String),
    #[error("{0}")]
    ResourceNotFoundException(String),
    /// SP-ERR-002: HTTP 400. Backup-specific not-found, distinct from
    /// `ResourceNotFoundException`. Returned by `DescribeBackup`, `DeleteBackup`
    /// and `RestoreTableFromBackup` for a backup ARN in the caller's account
    /// that does not exist (or has been deleted).
    #[error("{0}")]
    BackupNotFoundException(String),
    #[error("{0}")]
    BackupInUseException(String),
    #[error("{0}")]
    ResourceInUseException(String),
    /// HTTP 400. `RestoreTableFromBackup` into a table name that is already
    /// taken. Listed in the operation's errors in the 2012-08-10 service model
    /// (botocore 1.33.13 `service-2.json`, shape `TableAlreadyExistsException`)
    /// and measured on DynamoDB. `CreateTable` keeps
    /// `ResourceInUseException`, which is what the service returns there.
    #[error("{0}")]
    TableAlreadyExistsException(String),
    /// HTTP 400. `RestoreTableFromBackup` into a name that is itself a
    /// `CREATING` restore target. Measured on DynamoDB: `Table: <name> is
    /// already being restored from backup: <arn>`.
    #[error("{0}")]
    TableInUseException(String),
    /// HTTP 400. `CreateBackup` on a table that does not exist or is not yet
    /// `ACTIVE`, and `DescribeContinuousBackups`, `UpdateContinuousBackups`
    /// and `RestoreTableToPointInTime` on a table that does not exist.
    /// Measured on DynamoDB: `Table not found: <name>`. Distinct from
    /// `ResourceNotFoundException`, which the data plane returns.
    #[error("{0}")]
    TableNotFoundException(String),
    /// A per-table or per-account limit was exceeded.
    ///
    /// Distinct from `ValidationException` on purpose: the service uses this
    /// class for the vector-index count limit when the index is added through
    /// `UpdateTable`, while `CreateTable` reports the same limit as a
    /// `ValidationException`. Measured 2026-08-13; see
    /// `VECTOR_INDEX_COUNT_LIMIT_UPDATE`.
    #[error("{0}")]
    LimitExceededException(String),
    /// HTTP 400. The message, the stored item the answer returns under
    /// `ReturnValuesOnConditionCheckFailure` `ALL_OLD`, and the write units
    /// the failed write consumed, which the answer does not carry (see
    /// [`Self::condition_check_write_units`]). The item is boxed so that this
    /// variant is not the largest one: every `Result` that carries the error
    /// is at least as large as the error, and a PartiQL translation holds
    /// such a `Result` on each level of its recursion.
    #[error("{0}")]
    ConditionalCheckFailedException(String, Option<Box<Item>>, f64),
    /// A PartiQL `INSERT` targeted a primary key that already exists.
    ///
    /// `INSERT` is create-only, so a duplicate full key fails with this error
    /// rather than `ConditionalCheckFailedException`. HTTP 400. The message is
    /// always `Duplicate primary key exists in table`, measured on the service.
    #[error("{0}")]
    DuplicateItemException(String),
    #[error("{message}")]
    TransactionCanceledException {
        /// Human-readable message.
        message: String,
        /// Per-item cancellation reasons, ordered by request position.
        cancellation_reasons: Vec<CancellationReason>,
    },
    /// Returned when a `ClientRequestToken` is reused with different parameters.
    #[error("{0}")]
    IdempotentParameterMismatchException(String),
    #[error("{0}")]
    SerializationException(String),
    /// SP-ERR-002: HTTP 400.
    #[error("{0}")]
    UnknownOperationException(String),
    #[error("{0}")]
    InternalServerError(String),
    /// HTTP 500, `com.amazon.coral.service#InternalFailure` with no message.
    /// DescribeStream answers so a `ShardFilter` without `Type` (measured in
    /// us-east-1 on 2026-12-12: `{"__type":"com.amazon.coral.service#InternalFailure"}`).
    #[error("internal failure")]
    InternalFailure,
    #[error("{0}")]
    AccessDeniedException(String),
    /// SP-ERR-002: HTTP 400.
    #[error("{0}")]
    MissingAuthenticationToken(String),
    /// SP-ERR-002: HTTP 400.
    #[error("{0}")]
    IncompleteSignature(String),
    /// SP-ERR-002: HTTP 400.
    #[error("{0}")]
    UnrecognizedClientException(String),
    /// Returned when session credentials (ASIA*) have expired.
    #[error("{0}")]
    ExpiredTokenException(String),
    /// Returned when a shard iterator has expired (older than the iterator
    /// lifetime, 15 minutes on the service). Measured 2026-10-22: HTTP 400,
    /// type `com.amazonaws.dynamodb.streams.v20120810#ExpiredIteratorException`,
    /// message [`EXPIRED_ITERATOR_MESSAGE`]; the raw response is quoted in the
    /// `stream_errors_use_the_streams_namespace` test.
    #[error("{0}")]
    ExpiredIteratorException(String),
    /// Returned when a `GetRecords` iterator points before the shard's trim
    /// horizon (records past the 24-hour retention period). HTTP 400, as the
    /// API Reference gives it. The type is placed in the Streams namespace on
    /// the assumption that it matches the measured `ExpiredIteratorException`;
    /// the API Reference does not give the namespace and a trimmed read was
    /// not provoked on the service. The message is the API Reference's
    /// description ([`TRIMMED_DATA_ACCESS_MESSAGE`]), not a captured response.
    #[error("{0}")]
    TrimmedDataAccessException(String),
    /// SP-ERR-002: HTTP 400. Returned when continuous backups (point-in-time
    /// recovery) cannot be enabled. The service models this exception on
    /// `UpdateContinuousBackups`; ExtendDB returns it there for
    /// `PointInTimeRecoveryEnabled: true` on a table that exists, because no
    /// storage backend implements point-in-time recovery.
    #[error("{0}")]
    ContinuousBackupsUnavailableException(String),
    /// SP-ERR-002: HTTP 400. Returned by `RestoreTableToPointInTime` when
    /// point-in-time recovery is not enabled for the source table, which in
    /// ExtendDB is always: no storage backend implements point-in-time
    /// recovery. The service models this exception on the restore operation,
    /// distinct from `ContinuousBackupsUnavailableException`, which it models
    /// on `UpdateContinuousBackups`.
    #[error("{0}")]
    PointInTimeRecoveryUnavailableException(String),
    #[error("{0}")]
    ServiceUnavailable(String),
    /// SP-ERR-002: Concurrent modification of the same item in a transaction.
    #[error("{0}")]
    TransactionConflictException(String),
    /// SP-ERR-002: Throughput exceeded. HTTP 400. The reasons list is
    /// rendered as `ThrottlingReasons` (capital T, measured 2026-10-20 and
    /// 2026-10-24) and omitted when empty.
    #[error("{message}")]
    ProvisionedThroughputExceededException {
        /// Human-readable message; the service's text for a table's own
        /// capacity is [`PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE`].
        message: String,
        /// One entry per throttled resource.
        reasons: Vec<ThrottlingReason>,
    },
    /// SP-ERR-002: General throttling. HTTP 400. The `__type` namespace is
    /// `com.amazon.coral.availability#` and the reasons list is rendered as
    /// `throttlingReasons` (lower t), both measured 2026-10-20 and
    /// 2026-10-24. The list is omitted when empty, which is what the service
    /// sends for a hot-key `Query` on an on-demand table (5,615 of 5,615
    /// `Query` refusals); a hot-key `GetItem` carries the list.
    #[error("{message}")]
    ThrottlingException {
        /// Human-readable message; [`THROTTLING_EXCEPTION_MESSAGE`] for a hot
        /// key.
        message: String,
        /// One entry per throttled resource.
        reasons: Vec<ThrottlingReason>,
    },
    /// SP-ERR-002: Per-account throughput quota. HTTP 400. The API Reference
    /// documents a `ThrottlingReasons` member on this error (PutItem Errors,
    /// read 2026-10-20); rendered with that casing and omitted when empty.
    /// Not measured: the probes did not reach an account quota.
    #[error("{message}")]
    RequestLimitExceeded {
        /// Human-readable message; [`REQUEST_LIMIT_EXCEEDED_MESSAGE`] is the
        /// documented wording.
        message: String,
        /// One entry per throttled resource.
        reasons: Vec<ThrottlingReason>,
    },
    /// SP-ERR-002 / SP-WIRE-007: Request body exceeds 16 MB. HTTP 413.
    #[error("{0}")]
    RequestEntityTooLargeException(String),
    /// SP-ERR-002: Malformed HTTP request (e.g. bad gzip).
    #[error("{0}")]
    MalformedHttpRequestException(String),
    /// SP-ERR-002: Idempotent transaction still in progress.
    #[error("{0}")]
    TransactionInProgressException(String),
    /// SP-ERR-002: LSI collection size exceeded.
    #[error("{0}")]
    ItemCollectionSizeLimitExceededException(String),
    /// SP-ERR-002: Per-request timeout. HTTP 408.
    #[error("{0}")]
    RequestTimeoutException(String),
    /// SP-ERR-002: `SigV4` signature mismatch. HTTP 400.
    #[error("{0}")]
    InvalidSignatureException(String),
    /// A query string that cannot be read, such as a `%` not followed by two
    /// hex digits. HTTP 400.
    #[error("{0}")]
    InvalidQueryStringException(String),
}

impl DynamoDbError {
    /// The error for a request with no `Authorization` header (measured 2026-11-21).
    #[must_use]
    pub fn missing_authentication_token() -> Self {
        Self::MissingAuthenticationToken("Request is missing Authentication Token".to_owned())
    }

    /// HTTP status code for this error.
    ///
    /// SP-ERR-002: status codes match the real `DynamoDB` error catalog.
    #[must_use]
    pub fn status_code(&self) -> u16 {
        match self {
            Self::ValidationException(_)
            | Self::ResourceNotFoundException(_)
            | Self::BackupNotFoundException(_)
            | Self::BackupInUseException(_)
            | Self::ResourceInUseException(_)
            | Self::TableAlreadyExistsException(_)
            | Self::TableInUseException(_)
            | Self::TableNotFoundException(_)
            | Self::LimitExceededException(_)
            | Self::ConditionalCheckFailedException(..)
            | Self::DuplicateItemException(_)
            | Self::TransactionCanceledException { .. }
            | Self::IdempotentParameterMismatchException(_)
            | Self::SerializationException(_)
            | Self::AccessDeniedException(_)
            | Self::ExpiredTokenException(_)
            | Self::ExpiredIteratorException(_)
            | Self::TrimmedDataAccessException(_)
            | Self::ContinuousBackupsUnavailableException(_)
            | Self::PointInTimeRecoveryUnavailableException(_)
            | Self::TransactionConflictException(_)
            | Self::ProvisionedThroughputExceededException { .. }
            | Self::ThrottlingException { .. }
            | Self::RequestLimitExceeded { .. }
            | Self::MalformedHttpRequestException(_)
            | Self::TransactionInProgressException(_)
            | Self::ItemCollectionSizeLimitExceededException(_)
            // SP-ERR-002: real DynamoDB returns 400 for invalid/unknown credentials.
            | Self::UnrecognizedClientException(_)
            | Self::InvalidSignatureException(_)
            | Self::InvalidQueryStringException(_)
            // SP-ERR-002: DynamoDB returns 400 for missing/incomplete auth
            // (unlike IAM which uses 403). Verified against real DynamoDB.
            | Self::MissingAuthenticationToken(_)
            | Self::IncompleteSignature(_)
            // SP-ERR-002: unknown operation is 400 in DynamoDB.
            | Self::UnknownOperationException(_) => 400,
            // SP-ERR-002: request timeout is 408
            Self::RequestTimeoutException(_) => 408,
            // SP-ERR-002: body too large is 413
            Self::RequestEntityTooLargeException(_) => 413,
            Self::InternalServerError(_) => 500,
            Self::InternalFailure => 500,
            Self::ServiceUnavailable(_) => 503,
        }
    }

    /// Error type string for the `__type` field (without prefix).
    #[must_use]
    pub fn error_type(&self) -> &str {
        match self {
            Self::ValidationException(_) => "ValidationException",
            Self::ResourceNotFoundException(_) => "ResourceNotFoundException",
            Self::BackupNotFoundException(_) => "BackupNotFoundException",
            Self::BackupInUseException(_) => "BackupInUseException",
            Self::ResourceInUseException(_) => "ResourceInUseException",
            Self::TableAlreadyExistsException(_) => "TableAlreadyExistsException",
            Self::TableInUseException(_) => "TableInUseException",
            Self::TableNotFoundException(_) => "TableNotFoundException",
            Self::LimitExceededException(_) => "LimitExceededException",
            Self::ConditionalCheckFailedException(..) => "ConditionalCheckFailedException",
            Self::DuplicateItemException(_) => "DuplicateItemException",
            Self::TransactionCanceledException { .. } => "TransactionCanceledException",
            Self::IdempotentParameterMismatchException(_) => "IdempotentParameterMismatchException",
            Self::SerializationException(_) => "SerializationException",
            Self::UnknownOperationException(_) => "UnknownOperationException",
            Self::InternalServerError(_) => "InternalServerError",
            Self::InternalFailure => "InternalFailure",
            Self::AccessDeniedException(_) => "AccessDeniedException",
            Self::MissingAuthenticationToken(_) => "MissingAuthenticationTokenException",
            Self::IncompleteSignature(_) => "IncompleteSignatureException",
            Self::UnrecognizedClientException(_) => "UnrecognizedClientException",
            Self::ExpiredTokenException(_) => "ExpiredTokenException",
            Self::ExpiredIteratorException(_) => "ExpiredIteratorException",
            Self::TrimmedDataAccessException(_) => "TrimmedDataAccessException",
            Self::ContinuousBackupsUnavailableException(_) => {
                "ContinuousBackupsUnavailableException"
            }
            Self::PointInTimeRecoveryUnavailableException(_) => {
                "PointInTimeRecoveryUnavailableException"
            }
            Self::ServiceUnavailable(_) => "ServiceUnavailable",
            Self::TransactionConflictException(_) => "TransactionConflictException",
            Self::ProvisionedThroughputExceededException { .. } => {
                "ProvisionedThroughputExceededException"
            }
            Self::ThrottlingException { .. } => "ThrottlingException",
            Self::RequestLimitExceeded { .. } => "RequestLimitExceeded",
            Self::RequestEntityTooLargeException(_) => "RequestEntityTooLargeException",
            Self::MalformedHttpRequestException(_) => "MalformedHttpRequestException",
            Self::TransactionInProgressException(_) => "TransactionInProgressException",
            Self::ItemCollectionSizeLimitExceededException(_) => {
                "ItemCollectionSizeLimitExceededException"
            }
            Self::RequestTimeoutException(_) => "RequestTimeoutException",
            Self::InvalidSignatureException(_) => "InvalidSignatureException",
            Self::InvalidQueryStringException(_) => "InvalidQueryStringException",
        }
    }

    /// Full `__type` value with wire format prefix.
    ///
    /// REQ-ERR-001: Real `DynamoDB` uses different prefixes per error variant.
    /// SDKs strip the prefix at `#`, so only raw HTTP tests observe the difference.
    ///
    /// - `ValidationException` → `com.amazon.coral.validate#`
    /// - Infrastructure/auth errors → `com.amazon.coral.service#`
    ///   (`SerializationException`, `UnknownOperationException`,
    ///   `InvalidQueryStringException`,
    ///   `MissingAuthenticationToken`, `IncompleteSignature`,
    ///   `UnrecognizedClientException` (measured 2026-11-21),
    ///   `ExpiredTokenException` (measured 2026-12-10 and 2026-12-19),
    ///   `AccessDeniedException` (measured 2026-12-24),
    ///   `InvalidSignatureException`)
    /// - `ThrottlingException` → `com.amazon.coral.availability#` (measured
    ///   2026-10-20, 11 of 11, and 2026-10-24, 7,170 of 7,170 on-demand
    ///   throttles)
    /// - `ExpiredIteratorException`, `TrimmedDataAccessException` →
    ///   `com.amazonaws.dynamodb.streams.v20120810#` (the expiry measured
    ///   2026-10-22, quoted in `stream_errors_use_the_streams_namespace`; the
    ///   trimmed read assumed to match it, neither measured nor documented)
    /// - All other `DynamoDB` errors → `com.amazonaws.dynamodb.v20120810#`
    ///
    /// The other rules were verified against the service 2026-05-04 and
    /// 2026-10-24.
    #[must_use]
    pub fn full_error_type(&self) -> String {
        let prefix = match self {
            Self::ValidationException(_) => "com.amazon.coral.validate#",
            Self::SerializationException(_)
            | Self::UnknownOperationException(_)
            | Self::InvalidQueryStringException(_)
            | Self::MissingAuthenticationToken(_)
            | Self::IncompleteSignature(_)
            | Self::UnrecognizedClientException(_)
            | Self::ExpiredTokenException(_)
            | Self::AccessDeniedException(_)
            | Self::InvalidSignatureException(_) => "com.amazon.coral.service#",
            Self::ThrottlingException { .. } => "com.amazon.coral.availability#",
            Self::ExpiredIteratorException(_) | Self::TrimmedDataAccessException(_) => {
                "com.amazonaws.dynamodb.streams.v20120810#"
            }
            Self::InternalFailure => "com.amazon.coral.service#",
            _ => "com.amazonaws.dynamodb.v20120810#",
        };
        format!("{prefix}{}", self.error_type())
    }

    /// The error message (the inner string).
    #[must_use]
    pub fn message(&self) -> &str {
        match self {
            Self::ValidationException(m)
            | Self::ResourceNotFoundException(m)
            | Self::BackupNotFoundException(m)
            | Self::BackupInUseException(m)
            | Self::ResourceInUseException(m)
            | Self::TableAlreadyExistsException(m)
            | Self::TableInUseException(m)
            | Self::TableNotFoundException(m)
            | Self::LimitExceededException(m)
            | Self::ConditionalCheckFailedException(m, ..)
            | Self::DuplicateItemException(m)
            | Self::IdempotentParameterMismatchException(m)
            | Self::SerializationException(m)
            | Self::UnknownOperationException(m)
            | Self::InternalServerError(m)
            | Self::AccessDeniedException(m)
            | Self::MissingAuthenticationToken(m)
            | Self::IncompleteSignature(m)
            | Self::UnrecognizedClientException(m)
            | Self::ExpiredTokenException(m)
            | Self::ExpiredIteratorException(m)
            | Self::TrimmedDataAccessException(m)
            | Self::ContinuousBackupsUnavailableException(m)
            | Self::PointInTimeRecoveryUnavailableException(m)
            | Self::ServiceUnavailable(m)
            | Self::TransactionConflictException(m)
            | Self::ProvisionedThroughputExceededException { message: m, .. }
            | Self::ThrottlingException { message: m, .. }
            | Self::RequestLimitExceeded { message: m, .. }
            | Self::RequestEntityTooLargeException(m)
            | Self::MalformedHttpRequestException(m)
            | Self::TransactionInProgressException(m)
            | Self::ItemCollectionSizeLimitExceededException(m)
            | Self::RequestTimeoutException(m)
            | Self::InvalidSignatureException(m)
            | Self::InvalidQueryStringException(m) => m,
            Self::TransactionCanceledException { message, .. } => message,
            Self::InternalFailure => "",
        }
    }

    /// For `TransactionCanceledException`, returns the per-item cancellation reasons.
    #[must_use]
    pub fn cancellation_reasons(&self) -> Option<&[CancellationReason]> {
        match self {
            Self::TransactionCanceledException {
                cancellation_reasons,
                ..
            } => Some(cancellation_reasons),
            _ => None,
        }
    }

    /// For `ConditionalCheckFailedException`, returns the existing item when
    /// `ReturnValuesOnConditionCheckFailure` was `ALL_OLD`.
    #[must_use]
    pub fn condition_check_item(&self) -> Option<&Item> {
        match self {
            Self::ConditionalCheckFailedException(_, item, _) => item.as_deref(),
            _ => None,
        }
    }

    /// For `ConditionalCheckFailedException`, the write units the failed
    /// write consumed: those of the item its condition was checked on, or 1
    /// for a key with no item. 0 for any other error.
    #[must_use]
    pub fn condition_check_write_units(&self) -> f64 {
        match self {
            Self::ConditionalCheckFailedException(_, _, units) => *units,
            _ => 0.0,
        }
    }

    /// A `ProvisionedThroughputExceededException` carrying `reasons`.
    #[must_use]
    pub fn provisioned_throughput_exceeded(
        message: impl Into<String>,
        reasons: Vec<ThrottlingReason>,
    ) -> Self {
        Self::ProvisionedThroughputExceededException {
            message: message.into(),
            reasons,
        }
    }

    /// A `ThrottlingException` carrying `reasons`.
    #[must_use]
    pub fn throttling(message: impl Into<String>, reasons: Vec<ThrottlingReason>) -> Self {
        Self::ThrottlingException {
            message: message.into(),
            reasons,
        }
    }

    /// A `RequestLimitExceeded` carrying `reasons`.
    #[must_use]
    pub fn request_limit_exceeded(
        message: impl Into<String>,
        reasons: Vec<ThrottlingReason>,
    ) -> Self {
        Self::RequestLimitExceeded {
            message: message.into(),
            reasons,
        }
    }

    /// For the three throttle errors (`ProvisionedThroughputExceededException`,
    /// `ThrottlingException`, `RequestLimitExceeded`), the per-resource
    /// reasons, possibly empty; `None` for every other variant.
    #[must_use]
    pub fn throttling_reasons(&self) -> Option<&[ThrottlingReason]> {
        match self {
            Self::ProvisionedThroughputExceededException { reasons, .. }
            | Self::ThrottlingException { reasons, .. }
            | Self::RequestLimitExceeded { reasons, .. } => Some(reasons),
            _ => None,
        }
    }

    /// Whether this error is one of the three throttle errors.
    #[must_use]
    pub fn is_throttle(&self) -> bool {
        self.throttling_reasons().is_some()
    }
}

/// Fallback body for when serializing an already-built response itself fails.
///
/// A last resort: it gives the client a well-formed DynamoDB error document
/// (`InternalServerError`) instead of empty bytes when `serde_json` cannot
/// serialize the response value. Every transport that writes a response body
/// shares this one constant, so the fallback bytes are the same on the wire and
/// over an in-process call.
#[doc(hidden)]
pub const SERIALIZATION_FAILURE_BODY: &[u8] =
    br#"{"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError","message":"Internal error"}"#;

/// Build the DynamoDB-shaped error document for `error`, as JSON bytes.
///
/// Returns the JSON body a client receives for a failed request, with its
/// members in the order DynamoDB writes them (us-east-1, raw bodies,
/// 2026-11-20 and 2026-12-05): `__type` with its namespace prefix
/// (REQ-ERR-001), then the `CancellationReasons` of a
/// `TransactionCanceledException`, the `Item` of a
/// `ConditionalCheckFailedException` or the `ThrottlingReasons` of a
/// `ProvisionedThroughputExceededException`, then the message under the key
/// `message_key` picks (REQ-ERR-002), omitted when empty (REQ-ERR-003:
/// DynamoDB omits it for `UnknownOperationException` and other messageless
/// errors), then the `throttlingReasons` of a `ThrottlingException`. A
/// `RequestLimitExceeded`, whose order is not measured, writes its
/// `ThrottlingReasons` where `ProvisionedThroughputExceededException` does.
/// The top-level members are written one by one, so their order does not
/// depend on serde_json's `preserve_order` feature, which bson turns on in any
/// build that includes the MongoDB backend. If the body cannot be serialized,
/// the bytes are [`SERIALIZATION_FAILURE_BODY`]. This is only the body; the
/// HTTP status line and headers belong to a transport and stay with the caller
/// that has one. Error responses are part of the observable contract, so every
/// entry point builds this body the same way.
#[doc(hidden)]
#[must_use]
pub fn error_document(error: &DynamoDbError) -> Vec<u8> {
    error_body(error).unwrap_or_else(|_| SERIALIZATION_FAILURE_BODY.to_vec())
}

/// The members of [`error_document`], in its order.
fn error_body(error: &DynamoDbError) -> serde_json::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut serializer = serde_json::Serializer::new(&mut bytes);
    let mut body = serializer.serialize_map(None)?;
    body.serialize_entry("__type", &error.full_error_type())?;
    // Each reason writes `Code`, `Item`, `Message`, the field order of
    // `CancellationReason` and the order `DynamoDB` writes.
    if let Some(reasons) = error.cancellation_reasons() {
        body.serialize_entry("CancellationReasons", reasons)?;
    }
    // Throttle errors carry one reason per throttled resource. The field name
    // differs by error class: `ThrottlingReasons` on
    // ProvisionedThroughputExceededException and RequestLimitExceeded,
    // `throttlingReasons` on ThrottlingException (measured against the service
    // 2026-10-20, 2026-10-24 and 2026-12-05). Omitted when the list is empty,
    // which is what the service sends for a hot-key Query on an on-demand
    // table. The service writes `ThrottlingReasons` before the message and
    // `throttlingReasons` after it (raw bodies, us-east-1, 2026-12-05).
    // RequestLimitExceeded, whose order is not measured, follows
    // ProvisionedThroughputExceededException.
    let throttling = error.throttling_reasons().filter(|r| !r.is_empty());
    let availability = matches!(error, DynamoDbError::ThrottlingException { .. });
    if let Some(reasons) = throttling.filter(|_| !availability) {
        body.serialize_entry("ThrottlingReasons", reasons)?;
    }
    if let Some(item) = error.condition_check_item() {
        body.serialize_entry("Item", item)?;
    }
    let msg = error.message();
    if !msg.is_empty() {
        body.serialize_entry(message_key(error), msg)?;
    }
    if let Some(reasons) = throttling.filter(|_| availability) {
        body.serialize_entry("throttlingReasons", reasons)?;
    }
    body.end()?;
    Ok(bytes)
}

/// The key that carries the error message: `Message` on the errors matched
/// below, as `DynamoDB` sends them (us-east-1, raw bodies, 2026-10-29 to
/// 2026-11-20, and 2026-12-12 for `UnknownOperationException`), `message` on
/// the others. `DynamoDB` also sends `Message` on
/// `TransactionInProgressException`, which ExtendDB does not raise. `DynamoDB`
/// sends `Message` on every `AccessDeniedException` measured (2026-12-24):
/// the IAM denial and `Access is denied`. An `UnknownOperationException` has
/// a message only in an engine build without its `backup` feature; `DynamoDB`
/// sends its message under `Message` for an operation the endpoint does not
/// serve (`SearchVectors` on us-east-1). REQ-ERR-002 in
/// `docs/design/01-requirements.md` lists the errors measured.
fn message_key(error: &DynamoDbError) -> &'static str {
    match error {
        DynamoDbError::TransactionCanceledException { .. }
        | DynamoDbError::IdempotentParameterMismatchException(_)
        | DynamoDbError::SerializationException(_)
        | DynamoDbError::UnknownOperationException(_)
        | DynamoDbError::AccessDeniedException(_) => "Message",
        _ => "message",
    }
}

/// The `SerializationException` a malformed request body produces.
///
/// Real DynamoDB validates request format before authentication. The message
/// is `Start of structure or map found where not expected: ` followed by the
/// `Display` text of the `serde_json` parse error. The engine's
/// `parse_request` builds its error from this helper. The HTTP server parses
/// a request body with its own parser (`crates/server/src/request_parse.rs`),
/// whose answer to a body can differ.
#[doc(hidden)]
#[must_use]
pub fn malformed_body_error(error: &serde_json::Error) -> DynamoDbError {
    DynamoDbError::SerializationException(format!(
        "Start of structure or map found where not expected: {error}"
    ))
}

/// The message of a request the WebAssembly build refuses because it lacks
/// the facility the request needs: `"{subject} is not supported by the ExtendDB
/// WebAssembly build: {reason}."`.
///
/// Every refusal of that build, in the engine, the `SQLite` backend and the
/// adapter, builds its message here so a caller sees one wording.
#[doc(hidden)]
#[must_use]
pub fn webassembly_unsupported_message(subject: &str, reason: &str) -> String {
    format!("{subject} is not supported by the ExtendDB WebAssembly build: {reason}.")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::AttributeValue;

    /// SP-ERR-002: verify every variant returns the correct HTTP status code.
    #[test]
    fn status_codes_match_sp_err_002() {
        let cases: Vec<(DynamoDbError, u16)> = vec![
            (DynamoDbError::AccessDeniedException(String::new()), 400),
            (
                DynamoDbError::ConditionalCheckFailedException(String::new(), None, 1.0),
                400,
            ),
            (
                DynamoDbError::IdempotentParameterMismatchException(String::new()),
                400,
            ),
            (DynamoDbError::IncompleteSignature(String::new()), 400),
            (DynamoDbError::InternalServerError(String::new()), 500),
            (DynamoDbError::InternalFailure, 500),
            (DynamoDbError::LimitExceededException(String::new()), 400),
            (
                DynamoDbError::ItemCollectionSizeLimitExceededException(String::new()),
                400,
            ),
            (
                DynamoDbError::MalformedHttpRequestException(String::new()),
                400,
            ),
            (
                DynamoDbError::MissingAuthenticationToken(String::new()),
                400,
            ),
            (
                DynamoDbError::provisioned_throughput_exceeded(String::new(), vec![]),
                400,
            ),
            (
                DynamoDbError::RequestEntityTooLargeException(String::new()),
                413,
            ),
            (
                DynamoDbError::request_limit_exceeded(String::new(), vec![]),
                400,
            ),
            (DynamoDbError::RequestTimeoutException(String::new()), 408),
            (DynamoDbError::ResourceInUseException(String::new()), 400),
            (
                DynamoDbError::TableAlreadyExistsException(String::new()),
                400,
            ),
            (DynamoDbError::ResourceNotFoundException(String::new()), 400),
            (DynamoDbError::BackupNotFoundException(String::new()), 400),
            (DynamoDbError::BackupInUseException(String::new()), 400),
            (DynamoDbError::SerializationException(String::new()), 400),
            (DynamoDbError::ServiceUnavailable(String::new()), 503),
            (DynamoDbError::throttling(String::new(), vec![]), 400),
            (
                DynamoDbError::TransactionCanceledException {
                    message: String::new(),
                    cancellation_reasons: vec![],
                },
                400,
            ),
            (
                DynamoDbError::TransactionConflictException(String::new()),
                400,
            ),
            (
                DynamoDbError::TransactionInProgressException(String::new()),
                400,
            ),
            (DynamoDbError::UnknownOperationException(String::new()), 400),
            (
                DynamoDbError::UnrecognizedClientException(String::new()),
                400,
            ),
            (DynamoDbError::ValidationException(String::new()), 400),
            (DynamoDbError::ExpiredTokenException(String::new()), 400),
            (DynamoDbError::ExpiredIteratorException(String::new()), 400),
            (
                DynamoDbError::TrimmedDataAccessException(String::new()),
                400,
            ),
            (
                DynamoDbError::ContinuousBackupsUnavailableException(String::new()),
                400,
            ),
            (
                DynamoDbError::PointInTimeRecoveryUnavailableException(String::new()),
                400,
            ),
            (DynamoDbError::TableNotFoundException(String::new()), 400),
            (DynamoDbError::InvalidSignatureException(String::new()), 400),
            (
                DynamoDbError::InvalidQueryStringException(String::new()),
                400,
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(
                err.status_code(),
                expected,
                "{} should return {}",
                err.error_type(),
                expected
            );
        }
    }

    /// The `__type` the service sends for `UnrecognizedClientException`
    /// (us-east-1, 21 Nov 2026), `ExpiredTokenException` (us-east-1,
    /// 10 and 19 Dec 2026) and `AccessDeniedException` (us-east-1, 24 Dec
    /// 2026), each request sent twice.
    #[test]
    fn error_types_carry_the_namespace_the_service_sends() {
        let rows = [
            (
                DynamoDbError::UnrecognizedClientException(String::new()),
                "com.amazon.coral.service#UnrecognizedClientException",
            ),
            (
                DynamoDbError::ExpiredTokenException(String::new()),
                "com.amazon.coral.service#ExpiredTokenException",
            ),
            (
                DynamoDbError::AccessDeniedException(String::new()),
                "com.amazon.coral.service#AccessDeniedException",
            ),
        ];
        for (err, expected) in rows {
            assert_eq!(err.full_error_type(), expected);
        }
    }

    #[test]
    fn table_already_exists_uses_the_dynamodb_namespace() {
        let err = DynamoDbError::TableAlreadyExistsException("Table already exists: t".to_owned());
        assert_eq!(
            err.full_error_type(),
            "com.amazonaws.dynamodb.v20120810#TableAlreadyExistsException"
        );
        assert_eq!(err.message(), "Table already exists: t");
    }

    /// The two Streams errors carry the Streams API namespace, HTTP 400 and
    /// the message the variant holds.
    ///
    /// The expired-iterator assertions pin a measured response. On
    /// 2026-10-22 in us-east-1, `GetRecords` (`X-Amz-Target:
    /// DynamoDBStreams_20120810.GetRecords`) with an iterator read 15 min
    /// 20 s after `GetShardIterator` returned it answered, at 20:13:59 GMT:
    ///
    /// ```text
    /// 400 {"__type":"com.amazonaws.dynamodb.streams.v20120810#ExpiredIteratorException","message":"Shard iterator has expired"}
    /// ```
    ///
    /// The same iterator was served 14 min 30 s after it was returned. The
    /// trimmed-read assertions pin an assumption instead: the namespace
    /// follows the expired iterator's, and the message is the API
    /// Reference's description of the exception.
    #[test]
    fn stream_errors_use_the_streams_namespace() {
        let expired = DynamoDbError::ExpiredIteratorException(EXPIRED_ITERATOR_MESSAGE.to_owned());
        assert_eq!(
            expired.full_error_type(),
            "com.amazonaws.dynamodb.streams.v20120810#ExpiredIteratorException"
        );
        assert_eq!(expired.status_code(), 400);
        assert_eq!(expired.message(), "Shard iterator has expired");

        let trimmed =
            DynamoDbError::TrimmedDataAccessException(TRIMMED_DATA_ACCESS_MESSAGE.to_owned());
        assert_eq!(
            trimmed.full_error_type(),
            "com.amazonaws.dynamodb.streams.v20120810#TrimmedDataAccessException"
        );
        assert_eq!(trimmed.status_code(), 400);
        assert_eq!(trimmed.error_type(), "TrimmedDataAccessException");
        assert_eq!(
            trimmed.message(),
            "The operation attempted to read past the oldest stream record in a shard."
        );
    }

    /// The bytes of each body: `__type`, then `CancellationReasons` or `Item`,
    /// then the message, which is omitted when empty (REQ-ERR-003), and a
    /// cancellation reason as `Code`, `Item`, `Message`. DynamoDB wrote these
    /// orders in us-east-1 on 2026-11-20 (raw bodies, each request twice),
    /// and the `UnknownOperationException` with a message on 2026-12-12
    /// (`SearchVectors`, which that endpoint does not serve, twice). An
    /// `Item` here holds one attribute, because DynamoDB changed the order of
    /// the attributes inside an `Item` between two sends of one request.
    #[test]
    fn error_document_writes_the_members_in_the_service_order() {
        let item = Item::from([("pk".to_owned(), AttributeValue::S("e1222".to_owned()))]);
        let failed = "The conditional request failed";
        let rows = [
            (
                DynamoDbError::ValidationException("bad input".to_owned()),
                r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"bad input"}"#,
            ),
            (
                DynamoDbError::UnknownOperationException(String::new()),
                r#"{"__type":"com.amazon.coral.service#UnknownOperationException"}"#,
            ),
            (
                DynamoDbError::InternalFailure,
                r#"{"__type":"com.amazon.coral.service#InternalFailure"}"#,
            ),
            (
                DynamoDbError::UnknownOperationException(
                    "This operation is not supported by this endpoint".to_owned(),
                ),
                r#"{"__type":"com.amazon.coral.service#UnknownOperationException","Message":"This operation is not supported by this endpoint"}"#,
            ),
            (
                DynamoDbError::TransactionCanceledException {
                    message:
                        "Transaction cancelled, please refer cancellation reasons for specific \
                         reasons [ConditionalCheckFailed]"
                            .to_owned(),
                    cancellation_reasons: vec![CancellationReason {
                        code: "ConditionalCheckFailed".to_owned(),
                        item: Some(item.clone()),
                        message: Some(failed.to_owned()),
                    }],
                },
                r#"{"__type":"com.amazonaws.dynamodb.v20120810#TransactionCanceledException","CancellationReasons":[{"Code":"ConditionalCheckFailed","Item":{"pk":{"S":"e1222"}},"Message":"The conditional request failed"}],"Message":"Transaction cancelled, please refer cancellation reasons for specific reasons [ConditionalCheckFailed]"}"#,
            ),
            (
                DynamoDbError::ConditionalCheckFailedException(
                    failed.to_owned(),
                    Some(Box::new(item)),
                    1.0,
                ),
                r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"pk":{"S":"e1222"}},"message":"The conditional request failed"}"#,
            ),
        ];
        let got: Vec<String> = rows
            .iter()
            .map(|(error, _)| String::from_utf8(error_document(error)).expect("UTF-8 body"))
            .collect();
        let want: Vec<&str> = rows.iter().map(|(_, body)| *body).collect();
        assert_eq!(got, want);
    }

    #[test]
    fn malformed_body_error_names_the_parse_failure() {
        let parse_error = serde_json::from_str::<serde_json::Value>("not json").unwrap_err();
        let err = malformed_body_error(&parse_error);
        assert_eq!(
            err.full_error_type(),
            "com.amazon.coral.service#SerializationException"
        );
        assert!(
            err.message()
                .starts_with("Start of structure or map found where not expected: "),
            "{}",
            err.message()
        );
    }

    #[test]
    fn webassembly_unsupported_message_names_the_subject_build_and_reason() {
        assert_eq!(
            webassembly_unsupported_message("ImportTable", "it has no filesystem"),
            "ImportTable is not supported by the ExtendDB WebAssembly build: it has no filesystem."
        );
    }
}

#[cfg(test)]
mod throttle_tests;
