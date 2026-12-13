// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `dynamodb:Select`, `dynamodb:ReturnValues` and
//! `dynamodb:ReturnConsumedCapacity` for request authorization.
//!
//! Each key holds the value of the request parameter it is named after. When a
//! request that takes the parameter leaves it out, the service evaluates the
//! value the operation then uses, so the key is present whether or not the
//! caller spells that value out. The list after the bullets says which values
//! were measured, and when, and which follow them:
//!
//! - `dynamodb:Select` on `GetItem`, `Query`, `Scan`, each table of a
//!   `BatchGetItem` and each `Get` of a `TransactGetItems`:
//!   `SPECIFIC_ATTRIBUTES` for a read with a projection (`ProjectionExpression`
//!   or `AttributesToGet`), `ALL_ATTRIBUTES` for a read of a table without one,
//!   and the `Select` of a `Query` or `Scan` that has one. `GetItem`,
//!   `BatchGetItem` and `TransactGetItems` take no `Select` parameter, so a
//!   `Select` member in one of them is not read: the engine ignores it and
//!   returns what the projection asks for.
//! - `dynamodb:ReturnValues` on `PutItem`, `UpdateItem` and `DeleteItem`: the
//!   request's `ReturnValues`, or `NONE`. The `Put`, `Update` and `Delete` items
//!   of a `TransactWriteItems` take no `ReturnValues` and hold `NONE`. A
//!   `BatchWriteItem` and a `ConditionCheck` leave the key absent. A write that
//!   sets `ReturnValuesOnConditionCheckFailure` `ALL_OLD` returns the stored
//!   item when its condition fails, and also holds `ALL_OLD`: in place of
//!   `NONE` on a single-item write, and in a second authorization otherwise
//!   (see [`condition_failure`]).
//! - `dynamodb:ReturnConsumedCapacity` on the item operations and
//!   `SearchVectors`: the request's `ReturnConsumedCapacity`, or `NONE`. A batch
//!   or transaction request carries one value, and each of its tables or items
//!   is evaluated with it.
//!
//! Measured on 2026-11-01: `dynamodb:Select` on `GetItem` and `Query` with and
//! without a projection, on `Scan` without one and with `Select` `COUNT`, on
//! `Query` with `Select` `COUNT`, on a `BatchGetItem` with and without a
//! projection, and on a `TransactGetItems` `Get` without one; `dynamodb:ReturnValues`
//! on `PutItem`, `UpdateItem` and `DeleteItem` with and without the parameter,
//! on a `BatchWriteItem`, and on the `Put`, `Update` and `Delete` items of a
//! `TransactWriteItems`; `dynamodb:ReturnConsumedCapacity` on `GetItem` with and
//! without the parameter, on a `BatchWriteItem` and on a `TransactGetItems`
//! `Get`. `dynamodb:ReturnConsumedCapacity` on the other item operations follows
//! those and was not measured. Measured on 2026-12-04, 2026-12-08 and
//! 2026-12-09: the three keys on `SearchVectors` with and without each
//! parameter. A read that projects with `AttributesToGet` is treated as one
//! with a `ProjectionExpression`, which the engine reads it as; that was not
//! measured. `SPECIFIC_ATTRIBUTES` on a `Scan` with a projection
//! follows the `Query` and `GetItem` rows and was not measured, and a
//! `TransactGetItems` `Get` with a projection was measured only against a `Deny`
//! on `ALL_ATTRIBUTES`, which it passed, so its `SPECIFIC_ATTRIBUTES` value
//! follows the `BatchGetItem` and `GetItem` rows and was not measured directly.
//! A `ConditionCheck` leaving `dynamodb:ReturnValues` absent follows the
//! transaction write items and was not measured. A `Query` or `Scan` of an index
//! with no projection and no `Select` holds `ALL_PROJECTED_ATTRIBUTES`, the
//! default the DynamoDB API reference gives for a read of an index; that was not
//! measured either.
//!
//! On a single table and in a batch or transaction, an operation carries only
//! the keys it takes; a member an operation does not take is not read.

use serde_json::Value;

/// `dynamodb:Select` for a read with a projection and no `Select`.
const SPECIFIC_ATTRIBUTES: &str = "SPECIFIC_ATTRIBUTES";
/// `dynamodb:Select` for a read of a table with neither.
const ALL_ATTRIBUTES: &str = "ALL_ATTRIBUTES";
/// `dynamodb:Select` for a `Query` or `Scan` of an index with neither (the API
/// reference's default, not measured).
const ALL_PROJECTED_ATTRIBUTES: &str = "ALL_PROJECTED_ATTRIBUTES";
/// `dynamodb:ReturnValues` and `dynamodb:ReturnConsumedCapacity` for a request
/// that takes the parameter and leaves it out.
const NONE: &str = "NONE";
/// `dynamodb:ReturnValues` of a write that returns the stored item when its
/// condition fails.
const ALL_OLD: &str = "ALL_OLD";

/// The `dynamodb:Select`, `dynamodb:ReturnValues` and
/// `dynamodb:ReturnConsumedCapacity` values of one authorization. `None`
/// leaves a key absent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct ParameterKeys {
    pub select: Option<String>,
    pub return_values: Option<String>,
    pub return_consumed_capacity: Option<String>,
}

/// The keys of a request authorized once, against one resource. Each key is
/// set only on the operations whose request carries that parameter, the rule
/// `batch_table` and `transact_item` follow: a member an operation does not
/// take (a `Select` or `ReturnValues` on a write, any of the three on a
/// control-plane request) is not read, so a condition on that key cannot be
/// satisfied by a member added to a request the operation does not model.
pub(crate) fn single_table(operation: &str, input: &Value) -> ParameterKeys {
    match operation {
        "GetItem" => ParameterKeys {
            select: Some(projection_select(input).to_owned()),
            return_values: None,
            return_consumed_capacity: Some(consumed_capacity(input)),
        },
        "Query" | "Scan" => ParameterKeys {
            select: Some(
                given(input, "Select").unwrap_or_else(|| range_read_select(input).to_owned()),
            ),
            return_values: None,
            return_consumed_capacity: Some(consumed_capacity(input)),
        },
        "PutItem" | "UpdateItem" | "DeleteItem" => ParameterKeys {
            select: None,
            return_values: Some(write_return_values(input)),
            return_consumed_capacity: Some(consumed_capacity(input)),
        },
        // SearchVectors takes ReturnConsumedCapacity but no Select or
        // ReturnValues.
        "SearchVectors" => ParameterKeys {
            select: None,
            return_values: None,
            return_consumed_capacity: Some(consumed_capacity(input)),
        },
        // Control-plane and every other single-resource operation take none of
        // the three.
        _ => ParameterKeys::default(),
    }
}

/// The keys of one table's part of a `BatchGetItem` or `BatchWriteItem`:
/// `body` is that table's `RequestItems` entry and `request` the whole
/// request, which carries `ReturnConsumedCapacity`.
pub(crate) fn batch_table(operation: &str, body: &Value, request: &Value) -> ParameterKeys {
    ParameterKeys {
        select: (operation == "BatchGetItem").then(|| projection_select(body).to_owned()),
        return_values: None,
        return_consumed_capacity: Some(consumed_capacity(request)),
    }
}

/// The keys of one transaction item: `sub` is the item's member name (`Get`,
/// `Put`, `Update`, `Delete` or `ConditionCheck`), `item` its body and
/// `request` the whole request, which carries `ReturnConsumedCapacity`.
pub(crate) fn transact_item(sub: &str, item: &Value, request: &Value) -> ParameterKeys {
    ParameterKeys {
        select: (sub == "Get").then(|| projection_select(item).to_owned()),
        return_values: matches!(sub, "Put" | "Update" | "Delete").then(|| NONE.to_owned()),
        return_consumed_capacity: Some(consumed_capacity(request)),
    }
}

/// `dynamodb:ReturnValues` of a `PutItem`, `UpdateItem` or `DeleteItem`: its
/// `ReturnValues`, or `NONE`. A write that sets
/// `ReturnValuesOnConditionCheckFailure` `ALL_OLD` with no `ReturnValues`, or
/// with `ReturnValues` `NONE`, holds `ALL_OLD` instead (measured on
/// 2026-12-08).
fn write_return_values(input: &Value) -> String {
    match given(input, "ReturnValues") {
        Some(value) if value != NONE => value,
        _ if returns_old_item_on_failure(input) => ALL_OLD.to_owned(),
        _ => NONE.to_owned(),
    }
}

/// Whether a write returns the stored item when its condition fails.
fn returns_old_item_on_failure(write: &Value) -> bool {
    given(write, "ReturnValuesOnConditionCheckFailure").as_deref() == Some(ALL_OLD)
}

/// The keys of the second authorization of a write that returns the stored
/// item when its condition fails, when `keys` holds another
/// `dynamodb:ReturnValues` value: an `UpdateItem` with a `ReturnValues` such
/// as `ALL_NEW`, or a `Put`, `Update` or `Delete` item of a
/// `TransactWriteItems`, which holds `NONE`. They are `keys` with `ALL_OLD`.
/// DynamoDB grants such a write only when the policies allow both values. An
/// `Allow` gated on either value alone refused it, one gated on both granted
/// it, and a `Deny` on either value refused it (measured on 2026-12-08: the
/// `Allow` side for an `UpdateItem` with `ALL_NEW` and for a transaction
/// `Put`, `Update` and `Delete`, the `Deny` side for the `UpdateItem` and the
/// transaction `Put`).
pub(crate) fn condition_failure(keys: &ParameterKeys, write: &Value) -> Option<ParameterKeys> {
    (returns_old_item_on_failure(write)
        && keys.return_values.as_deref().is_some_and(|v| v != ALL_OLD))
    .then(|| ParameterKeys {
        return_values: Some(ALL_OLD.to_owned()),
        ..keys.clone()
    })
}

/// The request's own value of `parameter`, when it is a string; `None` for a
/// missing member, a `null` or any other JSON type. The engine reads a `null`
/// `Select` or projection member as absent. A `ReturnValues` or
/// `ReturnConsumedCapacity` that is not a string gives the default value here,
/// and the engine refuses the request with a `SerializationException` if a
/// policy on the key does not refuse it first.
fn given(request: &Value, parameter: &str) -> Option<String> {
    request
        .get(parameter)
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
}

/// Whether a read projects. The engine projects whenever the request carries
/// `ProjectionExpression` or `AttributesToGet`, and refuses an empty one, so a
/// read without either returns every attribute. A `null` member is absent.
fn has_projection(read: &Value) -> bool {
    read.get("ProjectionExpression")
        .is_some_and(Value::is_string)
        || read.get("AttributesToGet").is_some_and(Value::is_array)
}

/// `dynamodb:Select` of a read that takes no `Select` parameter.
fn projection_select(read: &Value) -> &'static str {
    if has_projection(read) {
        SPECIFIC_ATTRIBUTES
    } else {
        ALL_ATTRIBUTES
    }
}

/// `dynamodb:Select` of a `Query` or `Scan` with no `Select`.
fn range_read_select(read: &Value) -> &'static str {
    if has_projection(read) {
        SPECIFIC_ATTRIBUTES
    } else if read.get("IndexName").is_some_and(Value::is_string) {
        ALL_PROJECTED_ATTRIBUTES
    } else {
        ALL_ATTRIBUTES
    }
}

/// `dynamodb:ReturnConsumedCapacity` of a request that takes the parameter.
fn consumed_capacity(request: &Value) -> String {
    given(request, "ReturnConsumedCapacity").unwrap_or_else(|| NONE.to_owned())
}

#[cfg(test)]
mod tests;
