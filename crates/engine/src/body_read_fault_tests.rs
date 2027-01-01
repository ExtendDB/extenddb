// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::json;

fn fault(operation: &str, body: &Value) -> Option<String> {
    match body_serialization_fault(operation, body) {
        None => None,
        Some(DynamoDbError::SerializationException(m)) => Some(m),
        Some(other) => panic!("{operation} {body}: unexpected error {other:?}"),
    }
}

/// A body of `operation` with every member it requires and a
/// `ReturnConsumedCapacity`, `Limit` or other member of the wrong JSON type
/// that the operation reads.
fn wrong_typed(operation: &str) -> Value {
    let key = json!({ "pk": { "S": "a" } });
    let mut body = match operation {
        "GetItem" | "DeleteItem" | "UpdateItem" => json!({ "Key": key }),
        "PutItem" => json!({ "Item": key }),
        "Query" | "Scan" => json!({ "Limit": "x" }),
        "CreateTable" => json!({
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
            "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
            "BillingMode": 5 }),
        "UpdateTable" => json!({ "BillingMode": 5 }),
        "UpdateTimeToLive" => json!({ "TimeToLiveSpecification": "x" }),
        "BatchGetItem" => json!({ "RequestItems": { "t": { "Keys": "x" } } }),
        "BatchWriteItem" => json!({ "RequestItems": { "t": "x" } }),
        "TransactGetItems" => json!({ "TransactItems": "x" }),
        "TransactWriteItems" => json!({ "TransactItems": "x" }),
        _ => unreachable!("{operation}"),
    };
    body["TableName"] = json!("a".repeat(1025));
    if matches!(
        operation,
        "GetItem" | "DeleteItem" | "UpdateItem" | "PutItem"
    ) {
        body["ReturnConsumedCapacity"] = json!(5);
    }
    body
}

/// The operations read into an input type that has a member besides
/// `TableName`. `DeleteTable`, `DescribeTable` and `DescribeTimeToLive` have
/// none, so a body with a string `TableName` reads.
const READ_OPERATIONS: [&str; 13] = [
    "GetItem",
    "PutItem",
    "UpdateItem",
    "DeleteItem",
    "Query",
    "Scan",
    "CreateTable",
    "UpdateTable",
    "UpdateTimeToLive",
    "BatchGetItem",
    "BatchWriteItem",
    "TransactGetItems",
    "TransactWriteItems",
];

#[test]
fn each_operation_answers_a_member_of_the_wrong_type() {
    for operation in READ_OPERATIONS {
        assert!(
            fault(operation, &wrong_typed(operation)).is_some(),
            "{operation}: no fault"
        );
    }
}

#[test]
fn a_missing_member_or_an_unknown_variant_is_no_fault() {
    let name = "a".repeat(1025);
    assert_eq!(fault("GetItem", &json!({ "TableName": name })), None);
    assert_eq!(
        fault(
            "GetItem",
            &json!({ "TableName": name, "Key": {}, "ReturnConsumedCapacity": "BOGUS" })
        ),
        None
    );
}

/// serde quotes the client's value in a type fault, so the words of a
/// missing member or an unknown variant inside the value are still a type
/// fault. Measured 2026-12-31: `"Key": "missing field"` answers
/// SerializationException "Unexpected field type" (8C5SCK403RUMDMQ7BENGVOMVT7VV4KQNSO5AEMVJF66Q9ASUAAJG).
#[test]
fn a_type_fault_that_quotes_those_words_is_a_fault() {
    let name = "a".repeat(1025);
    for value in ["missing field", "unknown variant"] {
        assert!(
            fault("GetItem", &json!({ "TableName": name, "Key": value })).is_some(),
            "{value}"
        );
    }
}

/// Measured in us-east-1 on 2026-12-31, each body twice, beside a
/// `TableName` of 1025 characters (request ids in
/// `.git/reports/pr-3045/FEEDBACK-2026-12-31n.md`).
#[test]
fn the_backup_operations_answer_the_service_text() {
    let rows = [
        (
            "ListBackups",
            json!({ "Limit": "x" }),
            "STRING_VALUE cannot be converted to Integer",
        ),
        (
            "ListBackups",
            json!({ "Limit": true }),
            "TRUE_VALUE cannot be converted to Integer",
        ),
        (
            "ListBackups",
            json!({ "Limit": {} }),
            "Start of structure or map found where not expected",
        ),
        (
            "ListBackups",
            json!({ "BackupType": 5 }),
            "NUMBER_VALUE cannot be converted to String",
        ),
        (
            "ListBackups",
            json!({ "ExclusiveStartBackupArn": 5 }),
            "NUMBER_VALUE cannot be converted to String",
        ),
        (
            "ListBackups",
            json!({ "TimeRangeLowerBound": "x" }),
            "STRING_VALUE cannot be converted to Date",
        ),
        (
            "CreateBackup",
            json!({ "BackupName": 5 }),
            "NUMBER_VALUE cannot be converted to String",
        ),
        (
            "UpdateContinuousBackups",
            json!({ "PointInTimeRecoverySpecification": "x" }),
            "Unexpected field type",
        ),
        (
            "UpdateContinuousBackups",
            json!({ "PointInTimeRecoverySpecification": 5 }),
            "Unexpected field type",
        ),
        (
            "UpdateContinuousBackups",
            json!({ "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": "x" } }),
            "Unexpected token received from parser",
        ),
        (
            "UpdateContinuousBackups",
            json!({ "PointInTimeRecoverySpecification":
                { "PointInTimeRecoveryEnabled": true, "RecoveryPeriodInDays": "x" } }),
            "STRING_VALUE cannot be converted to Integer",
        ),
    ];
    for (operation, mut body, text) in rows {
        body["TableName"] = json!("a".repeat(1025));
        assert_eq!(
            fault(operation, &body).as_deref(),
            Some(text),
            "{operation} {body}"
        );
    }
}

/// The first member in body order answers (measured 2026-12-31 with
/// `BackupType` 5 and `Limit` "x" in both orders).
#[test]
fn the_first_backup_member_in_body_order_answers() {
    let name = "a".repeat(1025);
    let read = |text: String| serde_json::from_str::<Value>(&text).unwrap();
    let type_first = read(format!(
        r#"{{"TableName":"{name}","BackupType":5,"Limit":"x"}}"#
    ));
    let limit_first = read(format!(
        r#"{{"TableName":"{name}","Limit":"x","BackupType":5}}"#
    ));
    assert_eq!(
        fault("ListBackups", &type_first).as_deref(),
        Some("NUMBER_VALUE cannot be converted to String")
    );
    assert_eq!(
        fault("ListBackups", &limit_first).as_deref(),
        Some("STRING_VALUE cannot be converted to Integer")
    );
}

#[test]
fn a_backup_body_of_the_right_types_is_no_fault() {
    let name = "a".repeat(1025);
    for (operation, body) in [
        (
            "ListBackups",
            json!({ "TableName": name, "Limit": 5, "BackupType": "ALL" }),
        ),
        ("CreateBackup", json!({ "TableName": name })),
        ("DescribeContinuousBackups", json!({ "TableName": name })),
        (
            "UpdateContinuousBackups",
            json!({ "TableName": name,
                "PointInTimeRecoverySpecification": { "PointInTimeRecoveryEnabled": true } }),
        ),
    ] {
        assert_eq!(fault(operation, &body), None, "{operation}");
    }
}
