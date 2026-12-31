// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks a `GetItem`, `PutItem`, `UpdateItem` or `DeleteItem` makes
//! before it reads its body as the operation's input: a value of the wrong
//! JSON type, then the `TableName`.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    DeleteItemInput, GetItemInput, PutItemInput, UpdateItemInput, decode_base64,
    decode_padded_base64, reads_unpadded,
};
use extenddb_core::validation::table_name_length::{
    MEMBER_MAX, MEMBER_TOO_LONG, MEMBER_TOO_SHORT, PATTERN_CLAUSE, count_clause,
    member_bound_clause, table_name_bounds, validate_item_table_name,
};
use extenddb_core::validation::validate_table_name_chars;
use serde_json::{Map, Value};

use crate::older_form::{Decode, Walk, check_older_form_members, type_fault};
use crate::query_key_values::reads_as_boolean;
use crate::request_limits::{Found, validation_refusal};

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
/// 2026-12-24, each request twice). A body that the service reads in its
/// older form ([`reads_in_older_form`]) gets the answer of that form for a
/// refused name: the name quoted at `tableName`, listed with the enum faults
/// (measured in us-east-1 on 2026-12-31, each request twice).
pub(crate) fn check_single_item_table_name(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if operation == "GetItem" && empty_attributes_to_get(body) {
        return Err(single_item_type_fault(operation, body)
            .unwrap_or_else(|| empty_projection_refusal(body, limits)));
    }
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
    Err(single_item_refusal(operation, body, limits, refused))
}

/// The answer of a `GetItem`, `PutItem`, `UpdateItem` or `DeleteItem` that
/// ExtendDB refuses with `refused` before it reads the body: the
/// [`single_item_type_fault`] of the body, else, for a `ValidationException`
/// of the table name and a body that the service reads in its older form
/// ([`reads_in_older_form`]), the answer of that form, else `refused`. The
/// server calls it for a refusal before authorization and for an IAM
/// denial.
pub fn single_item_refusal(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
    refused: DynamoDbError,
) -> DynamoDbError {
    if let Some(fault) = single_item_type_fault(operation, body) {
        return fault;
    }
    if operation == "GetItem"
        && matches!(refused, DynamoDbError::ValidationException(_))
        && empty_attributes_to_get(body)
    {
        return empty_projection_refusal(body, limits);
    }
    if !matches!(refused, DynamoDbError::ValidationException(_))
        || !reads_in_older_form(operation, body)
    {
        return refused;
    }
    let answer = match operation {
        "GetItem" => match type_fault::<GetItemInput>(body, "Key", Walk::Key, decode_padded_base64)
        {
            Some(fault) => Err(fault),
            None => get_item_older_form(body, limits),
        },
        "PutItem" | "UpdateItem" | "DeleteItem" => {
            check_older_form_members(operation, body, limits)
        }
        _ => Ok(()),
    };
    answer.err().unwrap_or(refused)
}

/// The older form's refusal of a `GetItem` name: absent or null, or of a bad
/// length or outside the pattern, quoted at `tableName`, then a
/// `ReturnConsumedCapacity` outside its set (measured in us-east-1 on
/// 2026-12-31: an empty name gets the 3 clause and the pattern, one over 1024
/// characters the 1024 clause alone).
fn get_item_older_form(body: &Value, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    let mut found = Found::default();
    match body.get("TableName").and_then(Value::as_str) {
        None => found.null("tableName"),
        // A table ARN is left to the checks that refused it, as in the other three.
        Some(name) if name.starts_with("arn:") => {}
        Some(name) if name.chars().count() > MEMBER_MAX.max(limits.max_table_name_length) => {
            found.add(name, "tableName", MEMBER_TOO_LONG);
        }
        Some(name) => {
            if let Some(clause) =
                count_clause(name.encode_utf16().count(), table_name_bounds(limits))
            {
                found.add(name, "tableName", clause);
            }
            if name.is_empty() || validate_table_name_chars(name).is_err() {
                found.add(name, "tableName", PATTERN_CLAUSE);
            }
        }
    }
    if empty_attributes_to_get(body) {
        found.add("[]", "attributesToGet", MEMBER_TOO_SHORT);
    }
    found.consumed_capacity(body);
    found.into_result()
}

/// Whether a `GetItem` body holds an empty `AttributesToGet`.
fn empty_attributes_to_get(body: &Value) -> bool {
    body.get("AttributesToGet")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
}

/// The refusal of a `GetItem` body with an empty `AttributesToGet` and no
/// value of the wrong JSON type. The service answers it ahead of every other
/// check of the body. For an absent or null `TableName` and a body of the
/// older form it gives the answer of that form, the name clauses, then
/// `Value '[]' at 'attributesToGet'`, then a `ReturnConsumedCapacity`
/// outside its set. Otherwise it gives the `AttributesToGet` clause, then
/// the clause of a name outside the `TableName` member's bounds, and no
/// other fault: a name of 1 to 2 or 256 to 1024 characters, a name outside
/// the pattern, a table ARN and a `ReturnConsumedCapacity` outside its set
/// add none (measured in us-east-1 on 2026-12-31, each request twice).
fn empty_projection_refusal(body: &Value, limits: &LimitsConfig) -> DynamoDbError {
    let name = body.get("TableName").and_then(Value::as_str);
    let older = name.is_none() || reads_in_older_form("GetItem", body);
    if older && let Err(refused) = get_item_older_form(body, limits) {
        return refused;
    }
    let mut clauses = vec![format!(
        "Value at 'AttributesToGet' failed to satisfy constraint: {MEMBER_TOO_SHORT}"
    )];
    if let Some(bound) =
        name.and_then(|name| member_bound_clause(name, limits.max_table_name_length, false))
    {
        clauses.push(format!(
            "Value at 'TableName' failed to satisfy constraint: {bound}"
        ));
    }
    validation_refusal(clauses)
}

/// Whether the service reads `body` in its older form, the one
/// [`check_older_form_members`] checks: an attribute value of the body reads
/// in that form ([`older_value`]), or an `Exists` text or a `GetItem`
/// `ConsistentRead` text reads as a boolean. Measured in us-east-1 on
/// 2026-12-31, each request twice, in `Item` or `Key`, in
/// `ExpressionAttributeValues` (`GetItem` does not read them), in the
/// `Value` and `AttributeValueList` of an `Expected` entry and in the
/// `Value` of an `AttributeUpdates` entry. A null `Value`, and an `Exists` or
/// `AttributeValueList` in an `AttributeUpdates` entry, read in the newer form. A `B` text without its padding,
/// an enum value outside its set and `BOOL` false are read in the newer form.
fn reads_in_older_form(operation: &str, body: &Value) -> bool {
    let map = |member: &str| {
        body.get(member)
            .and_then(Value::as_object)
            .into_iter()
            .flat_map(Map::values)
    };
    let values = if operation == "PutItem" {
        "Item"
    } else {
        "Key"
    };
    if map(values).any(older_value) {
        return true;
    }
    if operation == "GetItem" {
        return body
            .get("ConsistentRead")
            .and_then(Value::as_str)
            .is_some_and(reads_as_boolean);
    }
    let value_older = |entry: &Value| {
        entry
            .get("Value")
            .is_some_and(|value| !value.is_null() && older_value(value))
    };
    let updates = if operation == "UpdateItem" {
        "AttributeUpdates"
    } else {
        ""
    };
    map("ExpressionAttributeValues").any(older_value)
        || map(updates).any(value_older)
        || map("Expected").any(|entry| {
            entry
                .get("Exists")
                .and_then(Value::as_str)
                .is_some_and(reads_as_boolean)
                || value_older(entry)
                || entry
                    .get("AttributeValueList")
                    .and_then(Value::as_array)
                    .is_some_and(|list| list.iter().any(older_value))
        })
}

/// Whether the attribute value `value` reads in the older form: it is null,
/// it holds no type descriptor, more than one or one this model does not
/// know, a `BOOL` or `NULL` text, a `B` text or `BS` member that only the
/// service's second reading decodes (such as `Y=Q=`), or such a value in an
/// `M` or `L`. Each payload of the wrong JSON type is answered before this.
pub(crate) fn older_value(value: &Value) -> bool {
    let Value::Object(members) = value else {
        return value.is_null();
    };
    let mut present = members.iter().filter(|(_, payload)| !payload.is_null());
    let (Some((tag, payload)), None) = (present.next(), present.next()) else {
        return true;
    };
    match (tag.as_str(), payload) {
        ("BOOL" | "NULL", payload) => payload.is_string(),
        ("B", Value::String(text)) => !reads_unpadded(text),
        ("BS", Value::Array(items)) => items
            .iter()
            .any(|item| item.as_str().is_some_and(|text| !reads_unpadded(text))),
        ("M", Value::Object(entries)) => entries.values().any(older_value),
        ("L", Value::Array(items)) => items.iter().any(older_value),
        (tag, _) => !matches!(tag, "S" | "N" | "SS" | "NS"),
    }
}
