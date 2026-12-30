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
//! `Value '<v>' at '<member>'` form, in the order `select`, `indexName`,
//! `returnConsumedCapacity`, `conditionalOperator`, `limit`,
//! `attributesToGet`. The order of the last two is not stable on the service;
//! this reports `limit` first.

use serde_json::Value;

use extenddb_core::error::{DynamoDbError, validation_errors_detected};
use extenddb_core::types::saturated_int32;
use extenddb_core::validation::{MAX_ITEM_NESTING_DEPTH, NESTING_TOO_DEEP};

use super::{
    Fault, RETURN_CONSUMED_CAPACITY, SELECT, TYPE_DESCRIPTORS, first_fault, sorted_entries,
};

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

/// Whether `Limit` is a number the request validator reads (see the module
/// comment): a float, an exponent, or an integer outside int32.
pub(crate) fn validator_form(body: &Value) -> bool {
    body.get("Limit")
        .and_then(Value::as_number)
        .is_some_and(|n| n.as_i64().is_none_or(|i| i32::try_from(i).is_err()))
}

/// The clauses of the request validator form, in the service's order
/// (measured 2026-12-18): `select`, `indexName`, `returnConsumedCapacity`,
/// `conditionalOperator`, `limit`, `attributesToGet`. The service answers a
/// body it cannot read as one type, or that has a non-int32 `Limit`, in this
/// form.
pub(super) fn validator_clauses(body: &Value) -> Vec<String> {
    let enums = |name: &'static str, valid: &'static [&'static str], api: &'static str| {
        crate::enum_clauses(
            body,
            &[crate::EnumField {
                json_name: name,
                valid,
                clause: crate::EnumClause::Named(api),
            }],
        )
    };
    let mut clauses = enums("Select", SELECT, "select");
    if let Some(bound) = body
        .get("IndexName")
        .and_then(Value::as_str)
        .and_then(crate::index_name_length::index_name_bound)
    {
        let name = body["IndexName"].as_str().unwrap_or_default();
        clauses.push(format!(
            "Value '{name}' at 'indexName' failed to satisfy constraint: Member must have length {bound}"
        ));
    }
    clauses.extend(enums(
        "ReturnConsumedCapacity",
        RETURN_CONSUMED_CAPACITY,
        "returnConsumedCapacity",
    ));
    clauses.extend(enums(
        "ConditionalOperator",
        &["OR", "AND"],
        "conditionalOperator",
    ));
    if let Some(limit) = body.get("Limit").and_then(Value::as_number) {
        let read = saturated_int32(limit);
        if read < 1 {
            clauses.push(format!(
                "Value '{read}' at 'limit' failed to satisfy constraint: {LIMIT_TOO_SMALL}"
            ));
        }
    }
    if atg_empty(body) {
        clauses.push(format!(
            "Value '[]' at 'attributesToGet' failed to satisfy constraint: {ATTRIBUTES_TO_GET_TOO_SHORT}"
        ));
    }
    clauses
}

/// Refuse a `Limit` below 1 and an empty `AttributesToGet` in the service's
/// form; see the module comment.
///
/// # Errors
///
/// `DynamoDbError::ValidationException` with the service's text.
pub(crate) fn limit_and_attributes_to_get(body: &Value) -> Result<(), DynamoDbError> {
    let clauses = if validator_form(body) {
        validator_clauses(body)
    } else {
        // The handler form: no enum clause, and the index name only beside
        // another clause (it is refused alone by the table name gate).
        let mut clauses = Vec::new();
        if atg_empty(body) {
            clauses.push(format!(
                "Value at 'AttributesToGet' failed to satisfy constraint: {ATTRIBUTES_TO_GET_TOO_SHORT}"
            ));
        }
        let below_one = body
            .get("Limit")
            .and_then(Value::as_i64)
            .is_some_and(|n| n < 1);
        if (!clauses.is_empty() || below_one)
            && let Some(bound) = body
                .get("IndexName")
                .and_then(Value::as_str)
                .and_then(crate::index_name_length::index_name_bound)
        {
            clauses.push(format!(
                "Value at 'IndexName' failed to satisfy constraint: Member must have length {bound}"
            ));
        }
        if below_one {
            clauses.push(format!(
                "Value at 'Limit' failed to satisfy constraint: {LIMIT_TOO_SMALL}"
            ));
        }
        clauses
    };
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

/// The first fault of an `ExpressionAttributeValues` value beside a `Limit`
/// the request validator reads, in document order, as the text the service
/// wraps with the key (measured 2026-12-24: `{"L": [<33 levels>, {"N":
/// "bob"}]}` answers the nesting text and `{"L": [{"N": "bob"}, <33
/// levels>]}` the number text; a duplicate `NS` or `SS` member, an empty `SS`
/// or `BS`, a `NULL` of false and an empty `N` text are wrapped too). `M`
/// members are visited in [`hash_map_order`].
/// `depth` counts the `L` and `M` wrappers around `value` below the outermost
/// one.
pub(super) fn value_fault(value: &Value, depth: usize) -> Option<String> {
    let only = value.as_object().and_then(|map| {
        let mut payloads = TYPE_DESCRIPTORS.iter().filter_map(|&descriptor| {
            Some((descriptor, map.get(descriptor).filter(|p| !p.is_null())?))
        });
        let first = payloads.next();
        payloads.next().is_none().then_some(first).flatten()
    });
    let children: Vec<&Value> = match only {
        Some(("L", Value::Array(items))) => items.iter().collect(),
        Some(("M", Value::Object(members))) => hash_map_order(members),
        Some(("NULL", Value::Bool(false))) => return Some(NULL_FALSE.to_owned()),
        _ => {
            return first_fault(value, None, true).map(|fault| match fault {
                Fault::NotANumber("") => fault.reason(),
                fault => fault.request_time_text(),
            });
        }
    };
    if depth >= MAX_ITEM_NESTING_DEPTH {
        return Some(NESTING_TOO_DEEP.to_owned());
    }
    children
        .into_iter()
        .find_map(|child| value_fault(child, depth + 1))
}

/// The values of `members` in the order a `java.util.HashMap` of default
/// capacity, filled in written order, iterates them: by bucket, then in
/// written order within a bucket. The service visits `M` members this way
/// (measured 2026-12-30, us-east-1, twice each: `{"a": <bad number>, "p":
/// <NULL false>}` answers the `NULL` text, `{"a": .., "q": ..}` the first
/// written, and with 11 more members the table doubles and `a` comes first).
/// shortcut: a bucket the map turns into a tree (8 names in one bucket of a
/// table of 64 or more) keeps written order; revisit if one is measured.
fn hash_map_order(members: &serde_json::Map<String, Value>) -> Vec<&Value> {
    let mut capacity = 16usize;
    while members.len() > capacity / 4 * 3 {
        capacity *= 2;
    }
    let bucket = |name: &str| {
        let hash = name.encode_utf16().fold(0i32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(i32::from(unit))
        });
        #[allow(clippy::cast_sign_loss)]
        let hash = hash as u32;
        (hash ^ (hash >> 16)) as usize & (capacity - 1)
    };
    let mut entries: Vec<(usize, &Value)> = members
        .iter()
        .map(|(name, value)| (bucket(name), value))
        .collect();
    entries.sort_by_key(|(bucket, _)| *bucket);
    entries.into_iter().map(|(_, value)| value).collect()
}

const NULL_FALSE: &str = "One or more parameter values were invalid: Null attribute value types must have the value of true";

/// Refuse a number the service cannot read in any `N` value or `NS` member of
/// the `ExclusiveStartKey` of a request `body`, key attribute or not, with the
/// number text. The service reads the numbers before it compares the start key
/// with the key schema, on the table and on an index, and ahead of the other
/// faults of a value (several types, a `NULL` of false; measured 2026-12-18).
/// When several values are faulty it reports one of them (the order varies
/// between sends); this takes the first by name. shortcut: a fault of another
/// kind inside a value (an empty value) is left to the start key checks, fine
/// until one is measured beside a bad number.
///
/// # Errors
///
/// `DynamoDbError::ValidationException` with the number text.
pub(crate) fn start_key_numbers(start_key: Option<&Value>) -> Result<(), DynamoDbError> {
    let Some(Value::Object(map)) = start_key else {
        return Ok(());
    };
    for (_, value) in sorted_entries(map) {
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
