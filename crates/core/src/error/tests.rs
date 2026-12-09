// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests of the error module.

use super::*;
use crate::types::AttributeValue;

/// SP-ERR-002: verify every variant returns the correct HTTP status code.
#[test]
fn status_codes_match_sp_err_002() {
    let cases: Vec<(DynamoDbError, u16)> = vec![
        (DynamoDbError::AccessDeniedException(String::new()), 400),
        (
            DynamoDbError::ConditionalCheckFailedException(String::new(), None),
            400,
        ),
        (
            DynamoDbError::IdempotentParameterMismatchException(String::new()),
            400,
        ),
        (DynamoDbError::IncompleteSignature(String::new()), 400),
        (DynamoDbError::InternalServerError(String::new()), 500),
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
            DynamoDbError::ProvisionedThroughputExceededException(String::new()),
            400,
        ),
        (
            DynamoDbError::RequestEntityTooLargeException(String::new()),
            413,
        ),
        (DynamoDbError::RequestLimitExceeded(String::new()), 400),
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
        (DynamoDbError::ThrottlingException(String::new()), 400),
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

    let trimmed = DynamoDbError::TrimmedDataAccessException(TRIMMED_DATA_ACCESS_MESSAGE.to_owned());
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
/// orders in us-east-1 on 2026-11-20 (raw bodies, each request twice). An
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
            DynamoDbError::TransactionCanceledException {
                message: "Transaction cancelled, please refer cancellation reasons for specific \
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
        // Measured in us-east-1 on 2026-12-08: a same-token
        // TransactWriteItems sent while the first send was cancelling.
        (
            DynamoDbError::TransactionInProgressException(
                "Transaction from previous request is still in progress".to_owned(),
            ),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#TransactionInProgressException","Message":"Transaction from previous request is still in progress"}"#,
        ),
        (
            DynamoDbError::ConditionalCheckFailedException(failed.to_owned(), Some(item)),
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
