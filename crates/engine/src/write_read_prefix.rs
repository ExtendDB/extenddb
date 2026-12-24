// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The prefix `PutItem`, `UpdateItem` and `DeleteItem` put on the attribute
//! value and attribute name refusals of their body read.
//!
//! Measured in us-east-1 on 2026-12-24, each request sent twice. The three
//! writes send a `NULL` of false, an empty `SS`, `NS` or `BS` and a set with
//! duplicates after `1 validation error detected: `, in the item, the key, an
//! `Expected` entry, an `AttributeUpdates` value and `ExpressionAttributeValues`
//! alike. They send them bare when the request also holds a value the
//! service reads in a later pass (see
//! [`extenddb_core::value_faults::holds_unreadable_value`]). They send an empty
//! name in `ExpressionAttributeNames` after the prefix too, unless the map
//! also holds a null name. `GetItem`, `Query`, `Scan`, the batches and the
//! transactions send all of these bare.

use extenddb_core::error::DynamoDbError;
use extenddb_core::value_faults::holds_unreadable_value;
use serde_json::Value;

/// The starts of the value refusals that get the prefix.
const VALUE_REFUSALS: [&str; 5] = [
    "One or more parameter values were invalid: Null attribute value types",
    "One or more parameter values were invalid: An string set  may not be empty",
    "One or more parameter values were invalid: An number set  may not be empty",
    "One or more parameter values were invalid: Binary sets should not be empty",
    "One or more parameter values were invalid: Input collection",
];

/// The start of the empty name refusal.
const EMPTY_NAME: &str = "ExpressionAttributeNames contains invalid value: Empty attribute name";

/// What decides the prefix, read from a write's body before it is read.
pub(crate) struct WriteReadPrefix {
    unreadable_value: bool,
    null_name: bool,
}

impl WriteReadPrefix {
    pub(crate) fn of(body: &Value) -> Self {
        let entries = |member: &str| {
            body.get(member)
                .and_then(Value::as_object)
                .into_iter()
                .flat_map(serde_json::Map::values)
        };
        let expected = entries("Expected").flat_map(|entry| {
            let list = entry.get("AttributeValueList").and_then(Value::as_array);
            entry
                .get("Value")
                .into_iter()
                .chain(list.into_iter().flatten())
        });
        let updates = entries("AttributeUpdates").filter_map(|update| update.get("Value"));
        let unreadable_value = entries("Item")
            .chain(entries("Key"))
            .chain(expected)
            .chain(updates)
            .chain(entries("ExpressionAttributeValues"))
            .any(holds_unreadable_value);
        let null_name = entries("ExpressionAttributeNames").any(Value::is_null);
        Self {
            unreadable_value,
            null_name,
        }
    }

    /// `err` with the prefix when the service sends it so.
    pub(crate) fn apply(&self, err: DynamoDbError) -> DynamoDbError {
        match err {
            DynamoDbError::ValidationException(msg)
                if (!self.unreadable_value
                    && VALUE_REFUSALS.iter().any(|start| msg.starts_with(start)))
                    || (!self.null_name && msg.starts_with(EMPTY_NAME)) =>
            {
                DynamoDbError::ValidationException(format!("1 validation error detected: {msg}"))
            }
            other => other,
        }
    }
}

#[cfg(test)]
mod tests;
