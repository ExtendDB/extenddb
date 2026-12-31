// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The JSON type walk that decides whether a `TransactWriteItems` body with a
//! fault of [`super::check_transact_write_members`] answers
//! `SerializationException` instead.
//!
//! The service reads each member it knows with the JSON type of its shape
//! and ignores a member it does not know. A null, a missing member and an
//! unknown type descriptor are no shape fault. The first member of another
//! JSON type, in body order, answers with the text below. Measured
//! 2026-12-30 in us-east-1, each body twice, beside a count fault (101
//! actions, the odd one first and last), a token of 37 characters and an
//! empty name. `TransactGetItems` reads its body the same way (measured
//! 2026-12-31, 35 bodies beside a name outside the pattern and 101 Gets).
//!
//! The walk reads the body by reference and keeps its own stack, so it
//! allocates nothing per action and does not recurse.

use serde_json::Value;

/// What the service expects at a place in the body.
#[derive(Clone, Copy)]
enum Shape {
    /// A string member.
    Text,
    /// `BOOL` or `NULL`: a JSON boolean, or the text `true` or `false`.
    Flag,
    /// `B`, or a member of `BS`: a base64 string.
    Bytes,
    /// A structure member: the body, an operation, an attribute value.
    Struct(Fields),
    /// A map of attribute values (`Item`, `Key`, `M`, values).
    Values,
    /// `ExpressionAttributeNames`.
    Names,
    /// A list: `TransactItems`, `SS`, `NS`, `BS`, `L`.
    List(Element),
}

/// The structures whose members the walk knows.
#[derive(Clone, Copy)]
enum Fields {
    Body,
    Action,
    Put,
    Update,
    KeyOp,
    Attribute,
    GetBody,
    GetAction,
    Get,
}

/// What a list holds.
#[derive(Clone, Copy)]
enum Element {
    Actions,
    GetActions,
    Texts,
    Bytes,
    Attributes,
}

/// Where a value sits, which picks the text for a structure, map or list of
/// another type.
#[derive(Clone, Copy)]
enum Place {
    Member,
    Entry,
}

/// The shape of member `name` of `fields`, or `None` for a member the service
/// ignores.
fn member(fields: Fields, name: &str) -> Option<Shape> {
    use Shape::{Bytes, Flag, Names, Struct, Text, Values};
    Some(match (fields, name) {
        (Fields::Body, "TransactItems") => Shape::List(Element::Actions),
        (
            Fields::Body,
            "ClientRequestToken" | "ReturnConsumedCapacity" | "ReturnItemCollectionMetrics",
        ) => Text,
        (Fields::Action, "Put") => Struct(Fields::Put),
        (Fields::Action, "Update") => Struct(Fields::Update),
        (Fields::Action, "Delete" | "ConditionCheck") => Struct(Fields::KeyOp),
        (Fields::Put, "Item") | (Fields::Update | Fields::KeyOp, "Key") => Values,
        (Fields::Update, "UpdateExpression") => Text,
        (Fields::Put | Fields::Update | Fields::KeyOp, name) => match name {
            "TableName" | "ConditionExpression" | "ReturnValuesOnConditionCheckFailure" => Text,
            "ExpressionAttributeNames" => Names,
            "ExpressionAttributeValues" => Values,
            _ => return None,
        },
        (Fields::GetBody, "TransactItems") => Shape::List(Element::GetActions),
        (Fields::GetBody, "ReturnConsumedCapacity") => Text,
        (Fields::GetAction, "Get") => Struct(Fields::Get),
        (Fields::Get, "TableName" | "ProjectionExpression") => Text,
        (Fields::Get, "Key") => Values,
        (Fields::Get, "ExpressionAttributeNames") => Names,
        (Fields::Attribute, "S" | "N") => Text,
        (Fields::Attribute, "B") => Bytes,
        (Fields::Attribute, "BOOL" | "NULL") => Flag,
        (Fields::Attribute, "SS" | "NS") => Shape::List(Element::Texts),
        (Fields::Attribute, "BS") => Shape::List(Element::Bytes),
        (Fields::Attribute, "L") => Shape::List(Element::Attributes),
        (Fields::Attribute, "M") => Values,
        _ => return None,
    })
}

/// The `SerializationException` text of the first member of the
/// `TransactWriteItems` `body` whose JSON type is not the one the service
/// reads, or `None`.
pub(super) fn shape_fault(body: &Value) -> Option<String> {
    walk(body, Fields::Body)
}

/// [`shape_fault`] for a `TransactGetItems` `body`.
pub(crate) fn get_shape_fault(body: &Value) -> Option<String> {
    walk(body, Fields::GetBody)
}

/// The first fault of `body` read as `root`.
fn walk(body: &Value, root: Fields) -> Option<String> {
    let mut stack = vec![(body, Shape::Struct(root), Place::Member)];
    while let Some((value, shape, place)) = stack.pop() {
        if let Some(text) = fault(value, shape, place) {
            return Some(text);
        }
        // Children go on in reverse, so the first is read first.
        let start = stack.len();
        match (shape, value) {
            (Shape::Struct(fields), Value::Object(members)) => {
                for (name, value) in members {
                    if let Some(shape) = member(fields, name) {
                        stack.push((value, shape, Place::Member));
                    }
                }
            }
            (Shape::Values, Value::Object(values)) => {
                for value in values.values() {
                    stack.push((value, Shape::Struct(Fields::Attribute), Place::Entry));
                }
            }
            (Shape::Names, Value::Object(names)) => {
                for value in names.values() {
                    stack.push((value, Shape::Text, Place::Entry));
                }
            }
            (Shape::List(element), Value::Array(values)) => {
                let shape = match element {
                    Element::Actions => Shape::Struct(Fields::Action),
                    Element::GetActions => Shape::Struct(Fields::GetAction),
                    Element::Texts => Shape::Text,
                    Element::Bytes => Shape::Bytes,
                    Element::Attributes => Shape::Struct(Fields::Attribute),
                };
                for value in values {
                    stack.push((value, shape, Place::Entry));
                }
            }
            _ => {}
        }
        stack[start..].reverse();
    }
    None
}

/// The text for `value` read as `shape`, or `None` when the type fits.
fn fault(value: &Value, shape: Shape, place: Place) -> Option<String> {
    let scalar = |target: &str| match value {
        Value::Number(n) if n.is_f64() => {
            Some(format!("DECIMAL_VALUE cannot be converted to {target}"))
        }
        Value::Number(_) => Some(format!("NUMBER_VALUE cannot be converted to {target}")),
        Value::Bool(true) => Some(format!("TRUE_VALUE cannot be converted to {target}")),
        Value::Bool(false) => Some(format!("FALSE_VALUE cannot be converted to {target}")),
        _ => None,
    };
    let text = match (shape, value) {
        (_, Value::Null) | (Shape::Text, Value::String(_)) | (Shape::Flag, Value::Bool(_)) => {
            return None;
        }
        (Shape::Text | Shape::Flag | Shape::Bytes | Shape::List(_), Value::Object(_)) => {
            START_OF_MAP.to_owned()
        }
        (Shape::Text | Shape::Flag | Shape::Bytes, Value::Array(_)) => String::new(),
        // The service reads these strings as a boolean (measured 2026-12-31).
        (Shape::Flag, Value::String(s)) if crate::query_key_values::reads_as_boolean(s) => {
            return None;
        }
        (Shape::Flag, Value::String(_)) => "Unexpected token received from parser".to_owned(),
        // shortcut: each `B` text is read alone, without the padded reading
        // `read_request` gives the later members of a `BS`; revisit if a
        // `BS` beside a count fault answers another text.
        (Shape::Bytes, Value::String(s)) => extenddb_core::types::decode_base64(s).err()?,
        (Shape::Bytes, _) => "only base-64-encoded strings are convertible to bytes".to_owned(),
        (Shape::Text, _) => scalar("String")?,
        (Shape::Flag, _) => scalar("Boolean")?,
        (Shape::List(_), Value::Array(_)) | (_, Value::Object(_)) => return None,
        // An action that is an empty list is read as no action, though not on
        // `TransactGetItems` (measured 2026-12-31).
        (Shape::Struct(Fields::Action), Value::Array(a)) if a.is_empty() => return None,
        (_, Value::Array(_)) => String::new(),
        (_, _) => match place {
            Place::Member => "Unexpected field type".to_owned(),
            Place::Entry => "Unexpected value type in payload".to_owned(),
        },
    };
    Some(text)
}

const START_OF_MAP: &str = "Start of structure or map found where not expected";
