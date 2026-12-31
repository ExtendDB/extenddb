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
/// a refusal that comes from a value (an enum fault, a missing member) is not
/// one.
#[must_use]
pub fn body_serialization_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    fn read<T: serde::de::DeserializeOwned>(body: &Value) -> Option<DynamoDbError> {
        let error = crate::read_body::<T>(body.clone()).err()?;
        // A member that is missing or an enum variant that is unknown is a
        // fault of a value, which the bound precedes. serde starts those
        // messages with these words; a type fault quotes the client's value
        // later in its message, so only the start tells them apart.
        let text = error.to_string();
        if text.starts_with("missing field") || text.starts_with("unknown variant") {
            return None;
        }
        match crate::deserialize_error(error) {
            fault @ DynamoDbError::SerializationException(_) => Some(fault),
            _ => None,
        }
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
        "CreateBackup" => crate::check_create_backup_member_types(body).err(),
        "ListBackups" => first_fault(body, LIST_BACKUPS),
        "UpdateContinuousBackups" => first_fault(body, UPDATE_CONTINUOUS_BACKUPS),
        // `DescribeContinuousBackups` has no member but `TableName`.
        _ => None,
    }
}

/// How the service reads a member of a backup operation, which the engine
/// reads member by member rather than into an input type.
enum Kind {
    Text,
    Integer,
    Date,
    Boolean,
    Structure(&'static [(&'static str, Kind)]),
}

const LIST_BACKUPS: &[(&str, Kind)] = &[
    ("TableName", Kind::Text),
    ("Limit", Kind::Integer),
    ("TimeRangeLowerBound", Kind::Date),
    ("TimeRangeUpperBound", Kind::Date),
    ("ExclusiveStartBackupArn", Kind::Text),
    ("BackupType", Kind::Text),
];

const UPDATE_CONTINUOUS_BACKUPS: &[(&str, Kind)] = &[
    ("TableName", Kind::Text),
    (
        "PointInTimeRecoverySpecification",
        Kind::Structure(&[
            ("PointInTimeRecoveryEnabled", Kind::Boolean),
            ("RecoveryPeriodInDays", Kind::Integer),
        ]),
    ),
];

/// The fault of the first member of `body`, in body order, that holds
/// another JSON type than `model` gives it, with the service's text (measured
/// in us-east-1 on 2026-12-31, each body twice, beside a `TableName` of 1025
/// characters). A null member is absent. A type the service's text is not
/// measured for (a number in place of a boolean or a date) is let through.
fn first_fault(body: &Value, model: &[(&str, Kind)]) -> Option<DynamoDbError> {
    body.as_object()?.iter().find_map(|(name, member)| {
        let (_, kind) = model.iter().find(|(n, _)| n == name)?;
        let text = match (kind, member) {
            (_, Value::Null) => return None,
            (Kind::Text, _) => crate::backup_requests::string_member_text(member)?,
            (Kind::Integer, _) => return crate::int32_member::read(Some(member)).err(),
            (Kind::Date, Value::String(_)) => "STRING_VALUE cannot be converted to Date",
            (Kind::Boolean, Value::String(text)) => {
                return crate::query_key_values::boolean_text(text).err();
            }
            (Kind::Structure(inner), Value::Object(_)) => return first_fault(member, inner),
            (Kind::Structure(_), _) => "Unexpected field type",
            _ => return None,
        };
        Some(DynamoDbError::SerializationException(text.to_owned()))
    })
}

#[cfg(test)]
#[path = "body_read_fault_tests.rs"]
mod tests;
