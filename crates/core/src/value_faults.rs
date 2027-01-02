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
//! on every operation. The service names the first value with a fault in
//! the order it visits the map ([`hash_map_order`]), whatever the kind of
//! fault: `{":a": {}, ":b": {"NULL": false}}` names `:b`, and
//! `{":a": {"NULL": false}, ":c": {}}` names `:c`. It visits the members of
//! an `M` in the same way and the elements of an `L` in order.

use serde::Deserialize as _;
use serde::de::value::MapDeserializer;
use serde_json::Value;

use crate::map_order::hash_map_order;
use crate::serde_helpers::{KNOWN_DESCRIPTORS, typed_members};
use crate::types::{
    AttributeValue, EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE, duplicates_as_sent,
};

/// The service's text for a JSON null where a value belongs.
pub const NULL_VALUE: &str = "The supplied Item contains a null AttributeValue";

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
/// service visits them. `None` when the map holds none.
#[must_use]
pub fn keyed_values_refusal(members: &[(String, Value)]) -> Option<String> {
    if !members
        .iter()
        .any(|(_, value)| holds_unreadable_value(value))
    {
        return None;
    }
    first_keyed_fault(members)
}

/// The first fault of `members`, given in the order the service visits them,
/// in the keyed form. `None` when no member has a fault.
#[must_use]
pub fn first_keyed_fault(members: &[(String, Value)]) -> Option<String> {
    members.iter().find_map(|(key, value)| {
        fault(value).map(|text| {
            format!("ExpressionAttributeValues contains invalid value: {text} for key {key}")
        })
    })
}

/// The fault the service names for one value in its later pass: the first
/// fault of an `M` member in the order the service visits them, or of an `L`
/// element in order. A value with no type descriptor, a null payload
/// included, is an empty value. A value with several descriptors names a
/// fault in one of its payloads first (measured 2026-12-24:
/// `{"NULL": false, "S": "x"}` names the `NULL`).
#[must_use]
pub fn fault(value: &Value) -> Option<String> {
    let Value::Object(members) = value else {
        return value.is_null().then(|| NULL_VALUE.to_owned());
    };
    let mut typed = typed_members(members);
    match (typed.next(), typed.next()) {
        (None, _) => Some(EMPTY_ATTRIBUTE_VALUE.to_owned()),
        // A member that is not a descriptor, and a null payload, are not read.
        (Some((tag, payload)), None) => payload_fault(tag, payload),
        // With several descriptors, a fault in a payload comes first.
        (Some(_), Some(_)) => typed_members(members)
            .find_map(|(tag, payload)| payload_fault(tag, payload))
            .or_else(|| Some(MULTI_ATTRIBUTE_VALUE.to_owned())),
    }
}

/// The fault of one type descriptor and its payload. The payload is read in
/// place, so a deep value is not copied at each level. A set that holds a
/// member twice gets the text of [`duplicates_as_sent`]: in this pass the
/// service lists the members of an `SS` or a `BS` as sent, and gives an `NS`
/// `Input collection contains duplicates` (measured 2027-01-02 in `PutItem`,
/// `UpdateItem`, `DeleteItem` and `TransactWriteItems`).
fn payload_fault(tag: &str, payload: &Value) -> Option<String> {
    if let Some(text) = payload
        .as_array()
        .and_then(|members| duplicates_as_sent(tag, members))
    {
        return Some(text);
    }
    match (tag, payload) {
        ("M", Value::Object(entries)) => {
            hash_map_order(entries)
                .into_iter()
                .find_map(|(name, member)| match member {
                    Value::Null => Some(format!("{NULL_VALUE}: {name} is null")),
                    member => fault(member),
                })
        }
        ("L", Value::Array(items)) => items.iter().find_map(fault),
        ("NS", Value::Array(items)) if items.iter().any(Value::is_null) => Some(
            "One or more parameter values were invalid: Numeric sets may not contain null"
                .to_owned(),
        ),
        ("BS", Value::Array(items)) if items.iter().any(Value::is_null) => Some(
            "One or more parameter values were invalid: Binary sets may not contain null or \
             empty values"
                .to_owned(),
        ),
        _ => match AttributeValue::deserialize(MapDeserializer::<_, serde_json::Error>::new(
            std::iter::once((tag, payload)),
        )) {
            // A payload of the wrong JSON type is not a fault of this pass;
            // only a fault of the content is (measured 2026-12-30:
            // `{"BOOL": "yes"}` beside `{}` names the `{}`).
            Err(e) => Some(e.to_string()).filter(|text| text.starts_with(CONTENT_FAULT)),
            // The model keeps a malformed number as written; it is refused later.
            Ok(AttributeValue::N(n)) => number_fault(&n),
            Ok(AttributeValue::NS(set)) => set.iter().find_map(|n| number_fault(n)),
            Ok(_) => None,
        },
    }
}

/// The start of a refusal of a value for its content.
const CONTENT_FAULT: &str = "One or more parameter values were invalid";

/// The refusal of a malformed number.
fn number_fault(n: &str) -> Option<String> {
    crate::validation::number::validate_and_normalize_number(n)
        .err()
        .map(|e| e.message().to_owned())
}

#[cfg(test)]
mod tests;
