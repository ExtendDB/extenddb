// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks a `GetItem`, `PutItem`, `UpdateItem` or `DeleteItem` makes
//! before it reads its body as the operation's input: a value of the wrong
//! JSON type, then the `TableName`.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    DeleteItemInput, GetItemInput, PutItemInput, UpdateItemInput, decode_base64,
    decode_padded_base64,
};
use extenddb_core::validation::table_name_length::validate_item_table_name;
use serde_json::Value;

use crate::older_form::{Decode, Walk, type_fault};

/// The `SerializationException` of a `GetItem`, `PutItem`, `UpdateItem` or
/// `DeleteItem` body that holds a value of the wrong JSON type, or `None`.
/// The service gives it ahead of every check of the table name, its length,
/// its pattern and a table ARN of another account, and ahead of the IAM
/// decision (measured in us-east-1 on 2026-12-24, each request twice, for a
/// string or a number in place of a map or a string, at the top level and in
/// an attribute value, for a `B` text that does not decode and for a
/// `TableName` that is absent or null). Beside a `TableName` that is a
/// string it reads a `B` text as an item does, with its `=` padding left out
/// or cut short; beside an absent or null one it reads the text with its
/// padding (measured the same day), as [`crate::check_older_form_members`]
/// does. A body of the older form that passed that check is read again here
/// when authorization refuses it; that check answers a fault of the padded
/// reading itself, so only the reading of an item is left to this one. An
/// enum member outside its value set, a `BOOL`, `NULL`, `Exists` or
/// `ConsistentRead` text that reads as a boolean, a null attribute value,
/// an unknown or second type descriptor and an empty attribute value are no
/// fault here: the service answers the table name first for each (measured
/// the same day). `GetItem` has no `ExpressionAttributeValues` or `Expected`,
/// so its walk reads them as unknown members. The answer is ExtendDB's text,
/// as for the same fault beside a valid name (#1012).
pub fn single_item_type_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    let decode: Decode = if body.get("TableName").is_some_and(Value::is_string) {
        decode_base64
    } else {
        decode_padded_base64
    };
    match operation {
        "GetItem" => type_fault::<GetItemInput>(body, "Key", Walk::Key, decode),
        "PutItem" => type_fault::<PutItemInput>(body, "Item", Walk::Conditions, decode),
        "UpdateItem" => type_fault::<UpdateItemInput>(body, "Key", Walk::Updates, decode),
        "DeleteItem" => type_fault::<DeleteItemInput>(body, "Key", Walk::Conditions, decode),
        _ => None,
    }
}

/// Check the `TableName` of a `GetItem`, `PutItem`, `UpdateItem` or
/// `DeleteItem` before the rest of the body: one that is absent or null, and
/// a name of a bad length or outside the pattern. A table ARN in `GetItem` is
/// checked after the lookup. The service answers each ahead of an enum value
/// outside its set, a null attribute value, an empty attribute value, an
/// unknown type descriptor and the expression checks, and after a value of
/// the wrong JSON type ([`single_item_type_fault`]) (measured in us-east-1 on
/// 2026-12-24, each request twice).
pub(crate) fn check_single_item_table_name(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let refused = match body.get("TableName") {
        None | Some(Value::Null) => DynamoDbError::ValidationException(
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null".to_owned(),
        ),
        Some(Value::String(name)) if operation != "GetItem" || !name.starts_with("arn:") => {
            match validate_item_table_name(name, limits) {
                Ok(()) => return Ok(()),
                Err(refused) => refused,
            }
        }
        _ => return Ok(()),
    };
    Err(single_item_type_fault(operation, body).unwrap_or(refused))
}
