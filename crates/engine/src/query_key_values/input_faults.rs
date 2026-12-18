// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Limit` number, an empty `AttributesToGet` and the numbers of an
//! `ExclusiveStartKey`, as the service checks them on `Query` (measured
//! 2026-12-18, us-east-1, each request twice).
//!
//! The service reads `Limit` in one of two ways. An integer token inside the
//! int32 range reaches the handler, which reports an empty `AttributesToGet`
//! and then a `Limit` below 1 in the `Value at '<Member>'` form, and reports
//! no enum fault with them. Any other number (`0.0`, `1.5`, `1e10`, an integer
//! beyond int32) goes through the request validator, which reads it as an
//! int32 truncated toward zero and saturated, and reports every fault in the
//! `Value '<v>' at '<member>'` form, in the order `select`,
//! `returnConsumedCapacity`, `limit`, `attributesToGet`. The order of the last
//! two is not stable on the service; this reports `limit` first.

use serde_json::Value;

use extenddb_core::error::{DynamoDbError, validation_errors_detected};
use extenddb_core::types::{QueryInput, saturated_int32};

use super::{Fault, RETURN_CONSUMED_CAPACITY, SELECT, first_fault, sorted_entries};

/// The constraint of an empty `AttributesToGet`, on every operation.
pub(crate) const ATTRIBUTES_TO_GET_TOO_SHORT: &str =
    "Member must have length greater than or equal to 1";

const LIMIT_TOO_SMALL: &str = "Member must have value greater than or equal to 1";

/// The answer for an empty `AttributesToGet` at `path` (`AttributesToGet`, or
/// `RequestItems.<table>.member.AttributesToGet` on `BatchGetItem`).
pub(crate) fn empty_attributes_to_get(path: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(validation_errors_detected(&[format!(
        "Value at '{path}' failed to satisfy constraint: {ATTRIBUTES_TO_GET_TOO_SHORT}"
    )]))
}

fn atg_empty(body: &Value) -> bool {
    matches!(body.get("AttributesToGet"), Some(Value::Array(attrs)) if attrs.is_empty())
}

/// Refuse a `Limit` below 1 and an empty `AttributesToGet` in the service's
/// form; see the module comment.
///
/// # Errors
///
/// `DynamoDbError::ValidationException` with the service's text.
pub(super) fn limit_and_attributes_to_get(body: &Value) -> Result<(), DynamoDbError> {
    let limit = body.get("Limit").and_then(Value::as_number);
    let in_int32 = limit
        .and_then(serde_json::Number::as_i64)
        .is_some_and(|n| i32::try_from(n).is_ok());
    let mut clauses = Vec::new();
    if limit.is_none() || in_int32 {
        if atg_empty(body) {
            clauses.push(format!(
                "Value at 'AttributesToGet' failed to satisfy constraint: {ATTRIBUTES_TO_GET_TOO_SHORT}"
            ));
        }
        if limit
            .and_then(serde_json::Number::as_i64)
            .is_some_and(|n| n < 1)
        {
            clauses.push(format!(
                "Value at 'Limit' failed to satisfy constraint: {LIMIT_TOO_SMALL}"
            ));
        }
    } else if let Some(limit) = limit {
        clauses.extend(crate::enum_clauses(
            body,
            &[
                crate::EnumField {
                    json_name: "Select",
                    valid: SELECT,
                    clause: crate::EnumClause::Named("select"),
                },
                crate::EnumField {
                    json_name: "ReturnConsumedCapacity",
                    valid: RETURN_CONSUMED_CAPACITY,
                    clause: crate::EnumClause::Named("returnConsumedCapacity"),
                },
            ],
        ));
        let read = saturated_int32(limit);
        if read < 1 {
            clauses.push(format!(
                "Value '{read}' at 'limit' failed to satisfy constraint: {LIMIT_TOO_SMALL}"
            ));
        }
        if atg_empty(body) {
            clauses.push(format!(
                "Value '[]' at 'attributesToGet' failed to satisfy constraint: {ATTRIBUTES_TO_GET_TOO_SHORT}"
            ));
        }
    }
    if clauses.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        validation_errors_detected(&clauses),
    ))
}

/// Give the typed input a `Limit` it can read: a number that is not an `i64`
/// is replaced with its int32 reading. [`limit_and_attributes_to_get`] has
/// already refused one below 1.
pub(crate) fn read_limit_as_int32(body: &mut Value) {
    if let Some(limit) = body.get_mut("Limit")
        && let Some(number) = limit.as_number()
        && !number.is_i64()
    {
        *limit = Value::from(saturated_int32(number));
    }
}

/// Refuse a number the service cannot read in any `N` value or `NS` member of
/// the `ExclusiveStartKey`, key attribute or not, with the number text. The
/// service reads the numbers before it compares the start key with the key
/// schema, on the table and on an index. When several values are faulty it
/// reports one of them (the order varies between sends); this takes the first
/// by name. shortcut: a fault of another kind inside a value (an empty or
/// null value) is left to the start key checks, fine until one is measured
/// beside a bad number.
///
/// # Errors
///
/// `DynamoDbError::ValidationException` with the number text.
pub(crate) fn start_key_numbers(input: &QueryInput) -> Result<(), DynamoDbError> {
    let Some(start_key) = input.exclusive_start_key.as_ref() else {
        return Ok(());
    };
    let values: Vec<(String, Value)> = start_key
        .iter()
        .filter_map(|(name, value)| Some((name.clone(), serde_json::to_value(value).ok()?)))
        .collect();
    let map: serde_json::Map<String, Value> = values.into_iter().collect();
    for (_, value) in sorted_entries(&map) {
        if let Some(fault @ (Fault::NotANumber(_) | Fault::Refused(_))) =
            first_fault(value, None, false)
        {
            return Err(DynamoDbError::ValidationException(
                fault.request_time_text(),
            ));
        }
    }
    Ok(())
}
