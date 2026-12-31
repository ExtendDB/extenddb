// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `SerializationException` text of a `CreateTable` or `UpdateTable`
//! member of the wrong JSON type. Each body was sent twice to us-east-1 on
//! 2026-12-31 and got the same text both times (#1660); an empty text is an
//! answer with no `Message`.

use crate::nested_enums::{CREATE_TABLE, TABLE, UPDATE_TABLE, wrong_type};
use extenddb_core::error::DynamoDbError;
use serde_json::Value;

const ROWS: &[(&str, &str)] = &[
    (
        r#"{"TableName": 5}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "BillingMode": 5}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": 5, "KeyType": "HASH"}]}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": 5.5}"#,
        "DECIMAL_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "BillingMode": 5.5}"#,
        "DECIMAL_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": 5.5, "KeyType": "HASH"}]}"#,
        "DECIMAL_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": true}"#,
        "TRUE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "BillingMode": true}"#,
        "TRUE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": true, "KeyType": "HASH"}]}"#,
        "TRUE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": false}"#,
        "FALSE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "BillingMode": false}"#,
        "FALSE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": false, "KeyType": "HASH"}]}"#,
        "FALSE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": {"a": 1}}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "BillingMode": {"a": 1}}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": {"a": 1}, "KeyType": "HASH"}]}"#,
        "Start of structure or map found where not expected",
    ),
    (r#"{"TableName": ["x"]}"#, ""),
    (r#"{"TableName": "ab", "BillingMode": ["x"]}"#, ""),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": ["x"], "KeyType": "HASH"}]}"#,
        "",
    ),
    (
        r#"{"TableName": "ab", "DeletionProtectionEnabled": 5}"#,
        "NUMBER_VALUE cannot be converted to Boolean",
    ),
    (
        r#"{"TableName": "ab", "DeletionProtectionEnabled": 5.5}"#,
        "DECIMAL_VALUE cannot be converted to Boolean",
    ),
    (
        r#"{"TableName": "ab", "DeletionProtectionEnabled": {"a": 1}}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "DeletionProtectionEnabled": [1]}"#,
        "",
    ),
    (
        r#"{"TableName": "ab", "DeletionProtectionEnabled": "maybe"}"#,
        "Unexpected token received from parser",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": {"ReadCapacityUnits": "5", "WriteCapacityUnits": 1}}"#,
        "STRING_VALUE cannot be converted to Long",
    ),
    (
        r#"{"TableName": "ab", "VectorIndexes": [{"IndexName": "v", "Dimensions": "5"}]}"#,
        "STRING_VALUE cannot be converted to Long",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": {"ReadCapacityUnits": true, "WriteCapacityUnits": 1}}"#,
        "TRUE_VALUE cannot be converted to Long",
    ),
    (
        r#"{"TableName": "ab", "VectorIndexes": [{"IndexName": "v", "Dimensions": true}]}"#,
        "TRUE_VALUE cannot be converted to Long",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": {"ReadCapacityUnits": {"a": 1}, "WriteCapacityUnits": 1}}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "VectorIndexes": [{"IndexName": "v", "Dimensions": {"a": 1}}]}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": {"ReadCapacityUnits": [1], "WriteCapacityUnits": 1}}"#,
        "",
    ),
    (
        r#"{"TableName": "ab", "VectorIndexes": [{"IndexName": "v", "Dimensions": [1]}]}"#,
        "",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": "x"}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": 5}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "ProvisionedThroughput": true}"#,
        "Unexpected field type",
    ),
    (r#"{"TableName": "ab", "ProvisionedThroughput": [1]}"#, ""),
    (
        r#"{"TableName": "ab", "KeySchema": "x"}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": 5}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": true}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": {"a": 1}}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": ["x"]}"#,
        "Unexpected value type in payload",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [5]}"#,
        "Unexpected value type in payload",
    ),
    (r#"{"TableName": "ab", "KeySchema": [["x"]]}"#, ""),
    (
        r#"{"TableName": "ab", "KeySchema": [true]}"#,
        "Unexpected value type in payload",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": "x"}}]}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": 5}}]}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": {"a": 1}}}]}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": [5]}}]}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": [5.5]}}]}"#,
        "DECIMAL_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": [true]}}]}"#,
        "TRUE_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": [{"a": 1}]}}]}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}], "LocalSecondaryIndexes": [{"IndexName": "i1", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}], "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": [["x"]]}}]}"#,
        "",
    ),
    (
        r#"{"TableName": "ab", "Tags": "x"}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": "x"}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": {"a": 1}}"#,
        "Start of structure or map found where not expected",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": ["x"]}"#,
        "Unexpected value type in payload",
    ),
    (r#"{"TableName": "ab", "ReplicaUpdates": [[1]]}"#, ""),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": [5]}"#,
        "Unexpected value type in payload",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": [{"Create": "x"}]}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": [{"Create": [1]}]}"#,
        "",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": [null, {"Create": {"RegionName": 5}}]}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "ReplicaUpdates": [{"Create": {"RegionName": "us-west-2", "GlobalSecondaryIndexes": [null, {"IndexName": 5}]}}]}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "MultiRegionConsistency": 5}"#,
        "NUMBER_VALUE cannot be converted to String",
    ),
    (
        r#"{"TableName": "ab", "SSESpecification": "x"}"#,
        "Unexpected field type",
    ),
    (
        r#"{"TableName": "ab", "GlobalTableWitnessUpdates": {"a": 1}}"#,
        "Start of structure or map found where not expected",
    ),
];

#[test]
fn a_member_of_the_wrong_type_gets_the_service_text() {
    for (body, text) in ROWS {
        let body: Value = serde_json::from_str(body).unwrap();
        match wrong_type(&body, &[TABLE, CREATE_TABLE, UPDATE_TABLE]) {
            Some(DynamoDbError::SerializationException(m)) => assert_eq!(m, *text, "{body}"),
            other => panic!("{body}: {other:?}"),
        }
    }
}
