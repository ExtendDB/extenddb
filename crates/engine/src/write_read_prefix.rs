// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The prefix `PutItem`, `UpdateItem` and `DeleteItem` put on the attribute
//! value and attribute name refusals of their body read.
//!
//! Measured in us-east-1 on 2026-12-24, each request sent twice. The three
//! writes send a `NULL` of false, an empty `SS`, `NS` or `BS` and a set with
//! duplicates after `1 validation error detected: `, in the item, the key, an
//! `Expected` entry, an `AttributeUpdates` value and `ExpressionAttributeValues`
//! alike, and an empty name in `ExpressionAttributeNames` too. They read the
//! request in a later pass, and send every refusal bare, when a member of the
//! operation holds a value of
//! [`extenddb_core::value_faults::holds_unreadable_value`] or
//! `ExpressionAttributeNames` holds a null name. A member the operation does
//! not define, such as a `Key` in `PutItem`, is not read. A JSON null as the
//! `Value` of an `Expected` entry or an `AttributeUpdates` action does not
//! count, but a JSON null as the entry itself does. In the later pass the
//! fault of `ExpressionAttributeValues`, keyed, comes ahead of an empty name. `GetItem`, `Query`, `Scan`, the
//! batches and the transactions send all of these bare.

use extenddb_core::error::DynamoDbError;
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::{EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE, is_listed_duplicates};
use extenddb_core::value_faults::{NULL_VALUE, fault, first_keyed_fault, holds_unreadable_value};
use serde_json::Value;

/// The start of the text of a set with duplicates.
const DUPLICATES: &str = "One or more parameter values were invalid: Input collection";

/// The starts of the value refusals that get the prefix.
const VALUE_REFUSALS: [&str; 5] = [
    "One or more parameter values were invalid: Null attribute value types",
    "One or more parameter values were invalid: An string set  may not be empty",
    "One or more parameter values were invalid: An number set  may not be empty",
    "One or more parameter values were invalid: Binary sets should not be empty",
    DUPLICATES,
];

/// The start of the empty name refusal.
const EMPTY_NAME: &str = "ExpressionAttributeNames contains invalid value: Empty attribute name";

/// What decides the answer, read from a write's body before it is read.
pub(crate) struct WriteReadPrefix {
    /// The request is read in the later pass.
    later_pass: bool,
    /// In the later pass: the keyed fault of `ExpressionAttributeValues`.
    keyed_value: Option<String>,
    /// In the later pass: the first fault of the other members, which the
    /// service meets ahead of `ExpressionAttributeValues`.
    other_fault: Option<String>,
}

impl WriteReadPrefix {
    /// `items` names the item members of the operation: `Item` for
    /// `PutItem`, `Key` for `DeleteItem`, `Key` and `AttributeUpdates` for
    /// `UpdateItem`.
    pub(crate) fn of(body: &Value, items: &[&str]) -> Self {
        let map = |member: &str| body.get(member).and_then(Value::as_object);
        let entries = |member: &str| map(member).into_iter().flat_map(serde_json::Map::values);
        let item_values = items.iter().flat_map(|&member| {
            entries(member).filter_map(move |value| {
                if member == "AttributeUpdates" {
                    set_value(value)
                } else {
                    Some(value)
                }
            })
        });
        // The service visits the `Expected` entries as it visits the item.
        let expected = || {
            map("Expected")
                .into_iter()
                .flat_map(|entries| hash_map_order(entries).into_iter().map(|(_, entry)| entry))
                .flat_map(|entry| {
                    let list = entry.get("AttributeValueList").and_then(Value::as_array);
                    set_value(entry)
                        .into_iter()
                        .chain(list.into_iter().flatten())
                })
        };
        // A JSON null entry of `Expected` or `AttributeUpdates` counts too.
        let null_entry = std::iter::once("Expected")
            .chain(items.iter().copied().filter(|&m| m == "AttributeUpdates"))
            .any(|member| entries(member).any(Value::is_null));
        let later_pass = null_entry
            || entries("ExpressionAttributeNames").any(Value::is_null)
            || item_values
                .chain(expected())
                .chain(entries("ExpressionAttributeValues"))
                .any(holds_unreadable_value);
        if !later_pass {
            return Self {
                later_pass,
                keyed_value: None,
                other_fault: None,
            };
        }
        let keyed_value = map("ExpressionAttributeValues").and_then(|values| {
            let members: Vec<(String, Value)> = hash_map_order(values)
                .into_iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            first_keyed_fault(&members)
        });
        let item_fault = |member: &str| {
            hash_map_order(map(member)?)
                .into_iter()
                .find_map(|(name, value)| {
                    if member == "AttributeUpdates" {
                        set_value(value).and_then(fault)
                    } else if value.is_null() {
                        Some(format!("{NULL_VALUE}: {name} is null"))
                    } else {
                        fault(value)
                    }
                })
        };
        let other_fault = items
            .iter()
            .find_map(|member| item_fault(member))
            .or_else(|| expected().find_map(fault));
        Self {
            later_pass,
            keyed_value,
            other_fault,
        }
    }

    /// The answer the service gives for the read error `err`.
    pub(crate) fn apply(&self, err: DynamoDbError) -> DynamoDbError {
        let DynamoDbError::ValidationException(msg) = err else {
            return err;
        };
        let value_refusal = VALUE_REFUSALS.iter().any(|start| msg.starts_with(start));
        let name_refusal = msg.starts_with(EMPTY_NAME);
        if !self.later_pass {
            // The text of a set with duplicates that lists the members as
            // sent, which a `BS` with a member that only the second reading
            // decodes gets, goes out without the prefix (measured 2026-11-22
            // and 2027-01-02).
            let as_sent = msg.starts_with(DUPLICATES) && !is_listed_duplicates(&msg);
            return DynamoDbError::ValidationException(
                if (value_refusal || name_refusal) && !as_sent {
                    format!("1 validation error detected: {msg}")
                } else {
                    msg
                },
            );
        }
        let value_fault = value_refusal
            || name_refusal
            || [
                VALUES_FAULT,
                EMPTY_ATTRIBUTE_VALUE,
                MULTI_ATTRIBUTE_VALUE,
                VALUE_FAULT,
            ]
            .iter()
            .any(|start| msg.starts_with(start));
        let answer = match (&self.other_fault, &self.keyed_value) {
            (Some(other), _) if value_fault => other.clone(),
            (None, Some(keyed)) if value_refusal || name_refusal => keyed.clone(),
            _ => msg,
        };
        DynamoDbError::ValidationException(answer)
    }
}

/// The start of a keyed `ExpressionAttributeValues` refusal.
const VALUES_FAULT: &str = "ExpressionAttributeValues contains invalid value: ";

/// The start of the other value refusals of the attribute value model.
const VALUE_FAULT: &str = "One or more parameter values were invalid: ";

/// The `Value` of an `Expected` entry or an `AttributeUpdates` action,
/// unless it is a JSON null.
fn set_value(entry: &Value) -> Option<&Value> {
    entry.get("Value").filter(|value| !value.is_null())
}

#[cfg(test)]
mod tests;
