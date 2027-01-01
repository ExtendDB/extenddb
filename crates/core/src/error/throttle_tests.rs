// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The three throttle error classes: status, type name, namespace, reasons,
//! and the error document of each.

use super::*;

const ARN: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/T";

fn reason(code: &str) -> ThrottlingReason {
    ThrottlingReason {
        reason: code.to_owned(),
        resource: ARN.to_owned(),
    }
}

/// The three throttle classes keep their status and type name, carry their
/// reasons through the accessor, and answer `is_throttle`.
#[test]
fn throttle_errors_carry_reasons_and_keep_their_class() {
    let cases = [
        (
            DynamoDbError::provisioned_throughput_exceeded(
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                vec![reason("TableWriteProvisionedThroughputExceeded")],
            ),
            "ProvisionedThroughputExceededException",
            PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
        ),
        (
            DynamoDbError::throttling(
                THROTTLING_EXCEPTION_MESSAGE,
                vec![reason("TableWriteKeyRangeThroughputExceeded")],
            ),
            "ThrottlingException",
            THROTTLING_EXCEPTION_MESSAGE,
        ),
        (
            DynamoDbError::request_limit_exceeded(
                REQUEST_LIMIT_EXCEEDED_MESSAGE,
                vec![reason("TableWriteAccountLimitExceeded")],
            ),
            "RequestLimitExceeded",
            REQUEST_LIMIT_EXCEEDED_MESSAGE,
        ),
    ];
    for (err, type_name, message) in cases {
        assert_eq!(err.status_code(), 400, "{type_name}");
        assert_eq!(err.error_type(), type_name);
        assert_eq!(err.message(), message);
        assert_eq!(err.to_string(), message);
        assert!(err.is_throttle(), "{type_name}");
        let reasons = err.throttling_reasons().expect("reasons");
        assert_eq!(reasons.len(), 1, "{type_name}");
        assert_eq!(reasons[0].resource, ARN);
    }
}

/// An empty reasons list is still `Some` (the class is a throttle); every
/// other variant answers `None` and is not a throttle.
#[test]
fn non_throttle_errors_have_no_reasons() {
    assert_eq!(
        DynamoDbError::throttling("m", vec![]).throttling_reasons(),
        Some(&[][..])
    );
    for err in [
        DynamoDbError::ValidationException("v".to_owned()),
        DynamoDbError::InternalServerError("i".to_owned()),
        DynamoDbError::ServiceUnavailable("s".to_owned()),
        DynamoDbError::TransactionConflictException("c".to_owned()),
    ] {
        assert!(err.throttling_reasons().is_none(), "{err:?}");
        assert!(!err.is_throttle(), "{err:?}");
    }
}

/// The reason entry serializes with the two lower-case field names the
/// service uses, in that order.
#[test]
fn throttling_reason_serializes_with_the_measured_field_names() {
    let json = serde_json::to_string(&reason("TableReadProvisionedThroughputExceeded"))
        .expect("serialize");
    assert_eq!(
        json,
        r#"{"reason":"TableReadProvisionedThroughputExceeded","resource":"arn:aws:dynamodb:us-east-1:123456789012:table/T"}"#
    );
}

/// The bytes of the error document of each throttle class: the namespace,
/// the reasons field and its casing (`ThrottlingReasons` on the provisioned
/// class and `RequestLimitExceeded`, `throttlingReasons` on
/// `ThrottlingException`), the list omitted when empty, the message, and the
/// member order. DynamoDB wrote `__type`, `ThrottlingReasons`, `message` in
/// 86 `ProvisionedThroughputExceededException` bodies and `__type`,
/// `message`, `throttlingReasons` in 41,605 `ThrottlingException` bodies (raw
/// bodies, us-east-1, 2026-12-05). The order of `RequestLimitExceeded` is not
/// measured. The three measured messages are written out here, so a change to a
/// message constant fails this test.
#[test]
fn throttle_error_documents_match_the_service() {
    let one = |code: &str| vec![reason(code)];
    let cases = [
        (
            DynamoDbError::provisioned_throughput_exceeded(
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                one("TableWriteProvisionedThroughputExceeded"),
            ),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","ThrottlingReasons":[{"reason":"TableWriteProvisionedThroughputExceeded","resource":"arn:aws:dynamodb:us-east-1:123456789012:table/T"}],"message":"The level of configured provisioned throughput for the table was exceeded. Consider increasing your provisioning level with the UpdateTable API."}"#,
        ),
        (
            DynamoDbError::provisioned_throughput_exceeded(
                INDEX_WRITE_PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                one("IndexWriteProvisionedThroughputExceeded"),
            ),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","ThrottlingReasons":[{"reason":"IndexWriteProvisionedThroughputExceeded","resource":"arn:aws:dynamodb:us-east-1:123456789012:table/T"}],"message":"The level of configured provisioned throughput for one or more global secondary indexes of the table was exceeded. Consider increasing your provisioning level for the under-provisioned global secondary indexes with the UpdateTable API"}"#,
        ),
        (
            DynamoDbError::throttling(
                THROTTLING_EXCEPTION_MESSAGE,
                one("TableWriteKeyRangeThroughputExceeded"),
            ),
            r#"{"__type":"com.amazon.coral.availability#ThrottlingException","message":"Throughput exceeds the current capacity of your table or index. DynamoDB is automatically scaling your table or index so please try again shortly. If exceptions persist, check if you have a hot key: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html","throttlingReasons":[{"reason":"TableWriteKeyRangeThroughputExceeded","resource":"arn:aws:dynamodb:us-east-1:123456789012:table/T"}]}"#,
        ),
        (
            DynamoDbError::request_limit_exceeded(
                "Too many requests",
                one("TableWriteAccountLimitExceeded"),
            ),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#RequestLimitExceeded","ThrottlingReasons":[{"reason":"TableWriteAccountLimitExceeded","resource":"arn:aws:dynamodb:us-east-1:123456789012:table/T"}],"message":"Too many requests"}"#,
        ),
        // A hot-key Query on an on-demand table: no reasons list under either
        // spelling, which is what the service sends (5,615 of 5,615 Query
        // refusals).
        (
            DynamoDbError::throttling(THROTTLING_EXCEPTION_MESSAGE, vec![]),
            r#"{"__type":"com.amazon.coral.availability#ThrottlingException","message":"Throughput exceeds the current capacity of your table or index. DynamoDB is automatically scaling your table or index so please try again shortly. If exceptions persist, check if you have a hot key: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html"}"#,
        ),
        (
            DynamoDbError::provisioned_throughput_exceeded("m", vec![]),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException","message":"m"}"#,
        ),
        (
            DynamoDbError::request_limit_exceeded("m", vec![]),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#RequestLimitExceeded","message":"m"}"#,
        ),
    ];
    for (error, expected) in cases {
        let document = String::from_utf8(error_document(&error)).expect("UTF-8 body");
        assert_eq!(document, expected, "{error:?}");
    }
}
