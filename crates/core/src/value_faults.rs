// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Which refusal the service gives for a request's attribute values when one
//! of them holds a part it reads in a later pass (see
//! [`holds_unreadable_value`]), such as an empty value.
//!
//! Measured in us-east-1 on 2026-12-24, each request sent twice. Without
//! such a value anywhere, the first fault goes out as the attribute value
//! model words it, and `PutItem`, `UpdateItem` and `DeleteItem` put
//! `1 validation error detected: ` ahead of it. With one, no write adds the
//! prefix, and an `ExpressionAttributeValues` fault goes out as
//! `ExpressionAttributeValues contains invalid value: <text> for key <key>`
//! on every operation. There an empty value is named only when no other value
//! has another fault, and a value with several descriptors only when no value
//! has a payload fault: `{":a": {}, ":b": {"NULL": false}}` names `:b` in
//! either order.

use serde::Deserialize as _;
use serde_json::Value;

use crate::serde_helpers::{KNOWN_DESCRIPTORS, typed_members};
use crate::types::{AttributeValue, EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE};

/// The rank of a fault: the lowest rank in a map or an `M` is named.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    Payload,
    Several,
    Empty,
}

/// Whether `value` holds, at any depth, a part the service reads in a later
/// pass: a JSON null, no type descriptor or more than one, another member
/// beside the descriptor, a null payload, or a null set member. These are
/// the shapes of `query_key_values::unreadable` in the engine plus the null
/// set member (measured 2026-12-24 beside a `NULL` of false).
#[must_use]
pub fn holds_unreadable_value(value: &Value) -> bool {
    let Value::Object(members) = value else {
        return value.is_null();
    };
    let mut known = members
        .iter()
        .filter(|(tag, _)| KNOWN_DESCRIPTORS.contains(&tag.as_str()));
    match (known.next(), known.next()) {
        (Some((tag, payload)), None) => {
            members.len() > 1
                || match (tag.as_str(), payload) {
                    (_, Value::Null) => true,
                    ("L", Value::Array(items)) => items.iter().any(holds_unreadable_value),
                    ("M", Value::Object(entries)) => entries.values().any(holds_unreadable_value),
                    ("SS" | "NS" | "BS", Value::Array(items)) => items.iter().any(Value::is_null),
                    _ => false,
                }
        }
        _ => true,
    }
}

/// The refusal of an `ExpressionAttributeValues` map that holds an unreadable
/// value (see [`holds_unreadable_value`]), with the members in the order the
/// service checks them. `None` when the map holds none.
#[must_use]
pub fn keyed_values_refusal(members: &[(String, Value)]) -> Option<String> {
    if !members
        .iter()
        .any(|(_, value)| holds_unreadable_value(value))
    {
        return None;
    }
    let (_, key, text) = members
        .iter()
        .filter_map(|(key, value)| fault(value).map(|(rank, text)| (rank, key, text)))
        .min_by_key(|(rank, _, _)| *rank)?;
    Some(format!(
        "ExpressionAttributeValues contains invalid value: {text} for key {key}"
    ))
}

/// The members of a value that holds one `M` or one `L` and nothing else.
fn nested(value: &Value) -> Option<Vec<&Value>> {
    let Value::Object(members) = value else {
        return None;
    };
    let mut typed = typed_members(members);
    match (typed.next(), typed.next()) {
        (Some(("M", Value::Object(entries))), None) => Some(entries.values().collect()),
        (Some(("L", Value::Array(items))), None) => Some(items.iter().collect()),
        _ => None,
    }
}

/// The fault the service names for one value: in an `M` the lowest rank,
/// in an `L` the first element with a fault.
fn fault(value: &Value) -> Option<(Rank, String)> {
    if value.is_null() {
        // A JSON null is not a value with a fault (see `serde_helpers`).
        return None;
    }
    if let Some(members) = nested(value) {
        let faults = members.into_iter().filter_map(fault);
        return if matches!(value.get("L"), Some(Value::Array(_))) {
            faults.into_iter().next()
        } else {
            faults.min_by_key(|(rank, _)| *rank)
        };
    }
    let text = match AttributeValue::deserialize(value) {
        Err(e) => e.to_string(),
        // The model keeps a malformed number as written; it is refused later.
        Ok(AttributeValue::N(n)) => number_fault(&n)?,
        Ok(AttributeValue::NS(set)) => set.iter().find_map(|n| number_fault(n))?,
        Ok(_) => return None,
    };
    let rank = match text.as_str() {
        EMPTY_ATTRIBUTE_VALUE => Rank::Empty,
        MULTI_ATTRIBUTE_VALUE => Rank::Several,
        _ => Rank::Payload,
    };
    Some((rank, text))
}

/// The refusal of a malformed number.
fn number_fault(n: &str) -> Option<String> {
    crate::validation::number::validate_and_normalize_number(n)
        .err()
        .map(|e| e.message().to_owned())
}

#[cfg(test)]
mod tests;
