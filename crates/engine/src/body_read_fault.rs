// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `SerializationException` a request body gets when it is read into its
//! input type, for the server's checks that run before the body is read.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    BatchGetItemInput, BatchWriteItemInput, CreateTableInput, DeleteItemInput, DeleteTableInput,
    DescribeTableInput, DescribeTimeToLiveInput, GetItemInput, PutItemInput, QueryInput, ScanInput,
    TransactGetItemsInput, TransactWriteItemsInput, UpdateItemInput, UpdateTableInput,
    UpdateTimeToLiveInput,
};
use serde_json::Value;

/// The `SerializationException` that reading `body` as the input of
/// `operation` gives, or `None` when the body reads or `operation` is not
/// read into an input type. The service checks the JSON type of every member
/// ahead of the constraints of the values (measured 2026-12-28 with a
/// `TableName` over 1024 characters and another member of the wrong type), and
/// a refusal that comes from a value, such as an enum fault, is not one.
#[must_use]
pub fn body_serialization_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    fn read<T: serde::de::DeserializeOwned>(body: &Value) -> Option<DynamoDbError> {
        let fault = crate::read_body::<T>(body.clone())
            .err()
            .map(crate::deserialize_error)?;
        matches!(fault, DynamoDbError::SerializationException(_)).then_some(fault)
    }
    match operation {
        "GetItem" => read::<GetItemInput>(body),
        "PutItem" => read::<PutItemInput>(body),
        "UpdateItem" => read::<UpdateItemInput>(body),
        "DeleteItem" => read::<DeleteItemInput>(body),
        "Query" => read::<QueryInput>(body),
        "Scan" => read::<ScanInput>(body),
        "CreateTable" => read::<CreateTableInput>(body),
        "UpdateTable" => read::<UpdateTableInput>(body),
        "DeleteTable" => read::<DeleteTableInput>(body),
        "DescribeTable" => read::<DescribeTableInput>(body),
        "DescribeTimeToLive" => read::<DescribeTimeToLiveInput>(body),
        "UpdateTimeToLive" => read::<UpdateTimeToLiveInput>(body),
        "BatchGetItem" => read::<BatchGetItemInput>(body),
        "BatchWriteItem" => read::<BatchWriteItemInput>(body),
        "TransactGetItems" => read::<TransactGetItemsInput>(body),
        "TransactWriteItems" => read::<TransactWriteItemsInput>(body),
        _ => None,
    }
}
