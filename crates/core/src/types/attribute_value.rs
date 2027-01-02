// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::validation::number::{NUMBER_SET_DUPLICATES, has_equal_numbers};

/// Virtual `DynamoDB` attribute value — the fundamental data type.
///
/// Each variant maps to a `DynamoDB` type descriptor. Custom Serialize/Deserialize
/// impls produce the `DynamoDB` JSON wire format: `{"S": "hello"}`, `{"N": "42"}`.
///
/// REQ-TYPE-001: exactly one type descriptor per value.
#[derive(Debug, Clone, PartialEq)]
pub enum AttributeValue {
    /// String type.
    S(String),
    /// Number type — stored as string to preserve arbitrary precision (up to 38 digits).
    N(String),
    /// Binary type — raw bytes; base64-encoded on wire.
    B(Vec<u8>),
    /// String set.
    SS(BTreeSet<String>),
    /// Number set.
    NS(BTreeSet<String>),
    /// Binary set.
    BS(BTreeSet<Vec<u8>>),
    /// Boolean type.
    Bool(bool),
    /// Null type.
    Null,
    /// List type — ordered, heterogeneous.
    L(Vec<AttributeValue>),
    /// Map type — unordered, heterogeneous.
    M(BTreeMap<String, AttributeValue>),
}

impl Serialize for AttributeValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(1))?;
        match self {
            Self::S(v) => map.serialize_entry("S", v)?,
            Self::N(v) => map.serialize_entry("N", v)?,
            Self::B(v) => map.serialize_entry("B", &BASE64.encode(v))?,
            Self::SS(v) => map.serialize_entry("SS", &v.iter().collect::<Vec<_>>())?,
            Self::NS(v) if ITEM_API_ORDER.get() => map.serialize_entry("NS", &numeric_order(v))?,
            Self::NS(v) => map.serialize_entry("NS", &v.iter().collect::<Vec<_>>())?,
            Self::BS(v) => map.serialize_entry("BS", &encoded(v))?,
            Self::Bool(v) => map.serialize_entry("BOOL", v)?,
            Self::Null => map.serialize_entry("NULL", &true)?,
            Self::L(v) => map.serialize_entry("L", v)?,
            Self::M(v) => map.serialize_entry("M", v)?,
        }
        map.end()
    }
}

thread_local! {
    /// Set while [`in_answer_order`] writes the error answer of an operation
    /// that lists number sets by value.
    static ITEM_API_ORDER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the answers of `operation` list the members of each `NS` in
/// numeric order. `DynamoDB` lists them so in the items that `GetItem`,
/// `Query`, `Scan`, `BatchGetItem`, `TransactGetItems` and `SearchVectors`
/// return, in the `Attributes` of `PutItem`, `UpdateItem` and `DeleteItem`,
/// and in the item of a failed condition of those writes and of
/// `TransactWriteItems` (measured 2026-12-15 and 2026-12-16). Every other
/// answer and the text that the backends store list them in the text order
/// of the members, as 1.1.0 did. The answers of the `PartiQL` operations and
/// stream records are among them, where `DynamoDB` uses another order
/// (#2292). The `PartiQL` operations read and write through the handlers of
/// these operations, so each transport applies the order to the answer of
/// the operation that the request names.
fn lists_number_sets_by_value(operation: &str) -> bool {
    matches!(
        operation,
        "GetItem"
            | "Query"
            | "Scan"
            | "BatchGetItem"
            | "TransactGetItems"
            | "SearchVectors"
            | "PutItem"
            | "UpdateItem"
            | "DeleteItem"
            | "TransactWriteItems"
    )
}

/// Put the members of each `NS` in `answer`, the answer of `operation`, in
/// numeric order when [`lists_number_sets_by_value`] says so. In these
/// answers an object whose one member is `NS` holding strings is an `NS`
/// value: an item maps attribute names to objects, and the `Responses` of
/// `BatchGetItem` maps table names to lists of items.
pub fn order_answer(operation: &str, answer: &mut serde_json::Value) {
    fn order(value: &mut serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                if map.len() == 1
                    && let Some(serde_json::Value::Array(members)) = map.get_mut("NS")
                    && members.iter().all(serde_json::Value::is_string)
                {
                    members.sort_by_cached_key(|n| {
                        crate::expression::number_value(n.as_str().unwrap_or_default())
                    });
                } else {
                    map.values_mut().for_each(order);
                }
            }
            serde_json::Value::Array(values) => values.iter_mut().for_each(order),
            _ => {}
        }
    }
    if lists_number_sets_by_value(operation) {
        order(answer);
    }
}

/// Run `write`, which writes the error answer of `operation`, with the
/// members of each `NS` it serializes in numeric order when
/// [`lists_number_sets_by_value`] says so: the item of a failed condition.
pub fn in_answer_order<R>(operation: &str, write: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            ITEM_API_ORDER.set(self.0);
        }
    }
    let _restore = Restore(ITEM_API_ORDER.replace(lists_number_sets_by_value(operation)));
    write()
}

/// The members of an `NS` in the order the service lists them in an item
/// that an item API returns: by value, as the expression evaluator compares
/// numbers (measured 2026-12-15). A member that is not a number the service
/// can store comes first, in text order: only a request that the number check
/// refuses, or an item that an older release stored, can hold one.
fn numeric_order(set: &BTreeSet<String>) -> Vec<&String> {
    let mut members: Vec<&String> = set.iter().collect();
    members.sort_by_cached_key(|n| crate::expression::number_value(n));
    members
}

impl<'de> Deserialize<'de> for AttributeValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(AttributeValueVisitor)
    }
}

struct AttributeValueVisitor;

/// The deserializer's text for a value with no type descriptor.
pub const EMPTY_ATTRIBUTE_VALUE: &str =
    "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
/// The deserializer's text for a value with more than one type descriptor.
pub const MULTI_ATTRIBUTE_VALUE: &str = "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes";
/// The deserializer's text for an `SS` member that is not a string.
pub const NULL_SET_MEMBER: &str = "One or more parameter values were invalid: An string set may not have a null string as a member";

/// The service's texts for a `B` value or a `BS` member it cannot decode
/// (measured 2026-11-20), with its spelling. See [`decode_base64`].
const BASE64_TEXTS: [&str; 3] = [
    "Buffer is too short for base64 encoding",
    "Base64 encoded length is expected a multiple of 4 bytes but found: ",
    "Invalid last non-pad Base64 character dectected",
];

/// The decoder of a `B` value or a `BS` member outside a PartiQL parameter.
const UNPADDED: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Decode the text of a `B` value or a `BS` member. Measured 2026-11-21: the
/// service reads it with its `=` padding left out or cut short, in an item
/// and in an expression attribute value.
pub fn decode_base64(text: &str) -> Result<Vec<u8>, String> {
    decode_with(&UNPADDED, text)
}

/// Whether the standard decoder of [`decode_base64`] reads `text`, without
/// the service's second reading of a text it refuses (such as `Y=Q=`).
#[must_use]
pub fn reads_unpadded(text: &str) -> bool {
    UNPADDED.decode(text).is_ok()
}

/// Decode the text of a `B` value or a `BS` member of a PartiQL parameter,
/// which must carry its `=` padding (measured 2026-11-21).
pub fn decode_padded_base64(text: &str) -> Result<Vec<u8>, String> {
    decode_with(&BASE64, text)
}

/// Decode `text` with `engine`, and a value it refuses with
/// [`second_reading`].
fn decode_with(engine: &GeneralPurpose, text: &str) -> Result<Vec<u8>, String> {
    engine.decode(text).or_else(|_| second_reading(text))
}

/// How the deserializer reads a `B` text or a `BS` member; see
/// [`read_request`].
enum Reading {
    /// Outside [`read_request`]: each value on its own, with
    /// [`decode_base64`].
    Value,
    /// Inside [`read_request`], while [`UNPADDED`] reads each member: the
    /// first refusal that [`decode_padded_base64`] gives one of them.
    Unpadded(Option<String>),
    /// Inside [`read_request`], from the first member that [`UNPADDED`]
    /// refuses: [`decode_padded_base64`].
    Padded,
}

thread_local! {
    static READING: RefCell<Reading> = const { RefCell::new(Reading::Value) };
}

/// Run `read`, the deserialization of one request, with one reading of the
/// request's `B` texts and `BS` members. When [`UNPADDED`] reads each of
/// them, those are the bytes. When it refuses one, each of them gets the
/// answer of [`decode_padded_base64`], and the first refusal in the order the
/// deserializer reads them is the answer. Measured 2026-12-15 and 2026-12-16
/// in PutItem, UpdateItem, DeleteItem, Query, Scan, BatchGetItem and
/// TransactWriteItems: `Y=Q=` beside `AA`, in one item, `M`, `L` or `BS` or
/// in two parts of the request, gets the length text of `AA`. A member that
/// [`UNPADDED`] reads keeps those bytes: [`decode_padded_base64`] reads the
/// same bytes from it. A member read again gives the answer of its first
/// reading.
///
/// The deserializer stops at the first fault it meets. For a member that
/// [`UNPADDED`] reads, the refusal of [`decode_padded_base64`] is the answer
/// only when the deserializer then reaches a member that [`UNPADDED`]
/// refuses. A fault of another kind that it meets first is the answer.
/// DynamoDB answers these requests otherwise (measured 2026-12-16):
///
/// - After a `B` text without its padding, a value of the wrong JSON type or
///   with an unknown type descriptor: DynamoDB answers the length text of
///   that `B` text (#2330).
/// - Beside a `B` text that only [`second_reading`] reads, such as `Y=Q=`:
///   DynamoDB answers the refusal of [`decode_padded_base64`] ahead of a
///   later empty set, a set with duplicates, an enum fault or the Query
///   `Limit` check (#2313).
pub fn read_request<T>(read: impl FnOnce() -> T) -> T {
    let _scope = Scope(READING.replace(Reading::Unpadded(None)));
    read()
}

/// The reading that [`read_request`] replaced, put back when `read` returns
/// or unwinds.
struct Scope(Reading);

impl Drop for Scope {
    fn drop(&mut self) {
        READING.set(std::mem::replace(&mut self.0, Reading::Value));
    }
}

/// Decode a `B` text or a `BS` member with the reading in effect. A walk of
/// raw JSON that calls it inside [`read_request`], in the order the
/// deserializer reads the members, gets the deserializer's answer.
///
/// # Errors
///
/// The refusal of the reading in effect, empty for no message.
pub fn decode_member(text: &str) -> Result<Vec<u8>, String> {
    READING.with_borrow_mut(|reading| match reading {
        Reading::Value => decode_base64(text),
        Reading::Padded => decode_padded_base64(text),
        Reading::Unpadded(noted) => {
            if let Ok(bytes) = UNPADDED.decode(text) {
                if noted.is_none() {
                    *noted = decode_padded_base64(text).err();
                }
                return Ok(bytes);
            }
            let noted = noted.take();
            *reading = Reading::Padded;
            noted.map_or_else(|| decode_padded_base64(text), Err)
        }
    })
}

/// The service's reading of a value the standard decoder refuses: the bytes,
/// or the text of the refusal, empty for no message (measured 2026-11-20 and
/// 2026-11-21). The steps, on the UTF-8 bytes, in this order:
///
/// 1. One byte is too short, and `==` gets no message. Another length that
///    is not a multiple of 4 is named.
/// 2. Up to two `=` at the end are the padding. Every group of four ahead of
///    the last one, and the last one when there is no padding, must hold
///    only base64 characters. Else there is no message.
/// 3. In the last group, a byte from `(` to DEL outside the alphabet reads
///    as -1, all bits set. Any other byte outside it gets no message.
/// 4. The last character ahead of the padding must have no bits past the
///    last byte. -1 has them. Else the last character is invalid.
///
/// The bytes take the -1 values with a sign-extending shift: `Y=Q=` reads as
/// FF F4 and `=YQ=` as FD 84.
fn second_reading(text: &str) -> Result<Vec<u8>, String> {
    let [too_short, length, last_character] = BASE64_TEXTS;
    match text.len() {
        1 => return Err(too_short.to_owned()),
        2 if text == "==" => return Err(String::new()),
        n if n % 4 != 0 => return Err(format!("{length}{n}")),
        _ => {}
    }
    let pads = (text.len() - text.trim_end_matches('=').len()).min(2);
    let (head, last) = text.as_bytes().split_at(text.len().saturating_sub(4));
    // A value with no padding that the standard decoder refuses holds a byte
    // outside the alphabet.
    if pads == 0 || head.contains(&b'=') {
        return Err(String::new());
    }
    let mut bytes = BASE64.decode(head).map_err(|_| String::new())?;
    let values = last[..4 - pads]
        .iter()
        .map(|&b| sextet(b))
        .collect::<Option<Vec<i32>>>()
        .ok_or_else(String::new)?;
    let past_last_byte = if pads == 1 { 0x3 } else { 0xF };
    if values.last().is_some_and(|v| v & past_last_byte != 0) {
        return Err(last_character.to_owned());
    }
    // Each byte is the low 8 bits of its value.
    bytes.push(((values[0] << 2) | (values[1] >> 4)) as u8);
    if pads == 1 {
        bytes.push((((values[1] & 0xF) << 4) | (values[2] >> 2)) as u8);
    }
    Ok(bytes)
}

/// The value of a byte in the last group of [`second_reading`]: its place in
/// the alphabet, -1 for another byte from `(` to DEL, else none.
fn sextet(byte: u8) -> Option<i32> {
    match base64::alphabet::STANDARD.as_str().find(char::from(byte)) {
        Some(place) => i32::try_from(place).ok(),
        None => (b'('..=0x7F).contains(&byte).then_some(-1),
    }
}

/// Whether `message` is a text of [`decode_base64`], which the service sends
/// as it is, and an empty one as no message.
#[must_use]
pub fn is_base64_refusal(message: &str) -> bool {
    message.is_empty() || BASE64_TEXTS.iter().any(|text| message.starts_with(text))
}

/// Check the `B` text and each string member of a `BS` of a wire attribute
/// value with `decode`, in the values of its `M` and `L` too, in the order
/// the deserializer reads them. An operation whose decoder is not the
/// deserializer's calls it on the raw JSON ahead of deserializing. A payload
/// of another JSON type, a `BS` member that is not a string and a value that
/// is not a JSON object are left to the deserializer, which refuses them.
/// `serde_json` caps the depth at 128.
///
/// # Errors
///
/// The refusal of the first text `decode` refuses.
pub fn check_binaries<E>(
    value: &serde_json::Value,
    decode: fn(&str) -> Result<Vec<u8>, E>,
) -> Result<(), E> {
    use serde_json::Value;
    let Value::Object(members) = value else {
        return Ok(());
    };
    members
        .iter()
        .try_for_each(|(tag, payload)| match (tag.as_str(), payload) {
            ("B", Value::String(text)) => decode(text).map(drop),
            ("BS", Value::Array(set)) => set
                .iter()
                .filter_map(Value::as_str)
                .try_for_each(|text| decode(text).map(drop)),
            ("M", Value::Object(entries)) => entries
                .values()
                .try_for_each(|entry| check_binaries(entry, decode)),
            ("L", Value::Array(items)) => items
                .iter()
                .try_for_each(|item| check_binaries(item, decode)),
            _ => Ok(()),
        })
}

impl<'de> Visitor<'de> for AttributeValueVisitor {
    type Value = AttributeValue;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a DynamoDB AttributeValue map with exactly one type descriptor")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let (key, value): (String, serde_json::Value) = map
            .next_entry()?
            .ok_or_else(|| de::Error::custom(EMPTY_ATTRIBUTE_VALUE))?;

        // REQ-TYPE-001: reject if multiple keys
        if map.next_key::<String>()?.is_some() {
            return Err(de::Error::custom(MULTI_ATTRIBUTE_VALUE));
        }

        from_descriptor(&key, value).map_err(de::Error::custom)
    }
}

/// An element of an `L` or a value of an `M`, converted from the
/// `serde_json::Value` the enclosing level already owns.
///
/// The value is consumed, not cloned and re-deserialized: the earlier
/// `serde_json::from_value(v.clone())` held one more copy of the subtree at
/// every enclosing level, so a value nested 31 deep cost 31 copies of its
/// leaves at once. The result and every error message are those of
/// `serde_json::from_value::<AttributeValue>(value)`: a non-object goes
/// through it unchanged (serde's "invalid type" text; nothing below it is
/// visited), and an object takes the steps `visit_map` takes; the message is
/// the one `visit_map` produces, rendered once per level as `from_value`
/// rendered it: `serde_json::Error::custom` parses a trailing
/// ` at line N column M` out of the message it is given and drops it when
/// N is 0, so each nesting level strips one such suffix, and
/// [`rendered_per_level`] repeats that here.
fn from_nested(value: serde_json::Value) -> Result<AttributeValue, String> {
    let serde_json::Value::Object(object) = value else {
        return serde_json::from_value(value).map_err(|e| e.to_string());
    };
    let mut entries = object.into_iter();
    match (entries.next(), entries.next()) {
        (None, _) => Err(EMPTY_ATTRIBUTE_VALUE.to_owned()),
        (Some(_), Some(_)) => Err(MULTI_ATTRIBUTE_VALUE.to_owned()),
        (Some((key, value)), None) => from_descriptor(&key, value),
    }
    .map_err(rendered_per_level)
}

/// The text `serde_json::from_value` gave for a message its deserializer
/// raised: the message through `serde_json::Error::custom`, displayed.
fn rendered_per_level(message: String) -> String {
    <serde_json::Error as de::Error>::custom(message).to_string()
}

/// The value of one type descriptor: `key` is the descriptor (`S`, `L`, ...)
/// and `value` its payload. The error is the message; the caller turns it
/// into its deserializer's error.
pub(crate) fn from_descriptor(
    key: &str,
    value: serde_json::Value,
) -> Result<AttributeValue, String> {
    use serde_json::Value;
    match key {
        "S" => match value {
            Value::String(s) => Ok(AttributeValue::S(s)),
            _ => Err("S value must be a string".to_owned()),
        },
        "N" => match value {
            // Normalize valid numbers; store raw string for invalid ones so the
            // validation layer can reject them with ValidationException.
            Value::String(n) => Ok(AttributeValue::N(
                crate::validation::number::validate_and_normalize_number(&n).unwrap_or(n),
            )),
            _ => Err("N value must be a string".to_owned()),
        },
        "B" => {
            let b64 = value
                .as_str()
                .ok_or_else(|| "B value must be a base64 string".to_owned())?;
            Ok(AttributeValue::B(decode_member(b64)?))
        }
        "SS" => string_set(&value),
        "NS" => number_set(&value),
        "BS" => binary_set(&value),
        "BOOL" => {
            let b = value
                .as_bool()
                .ok_or_else(|| "BOOL value must be a boolean".to_owned())?;
            Ok(AttributeValue::Bool(b))
        }
        "NULL" => {
            let n = value
                .as_bool()
                .ok_or_else(|| "NULL value must be a boolean".to_owned())?;
            if !n {
                return Err(
                    "One or more parameter values were invalid: Null attribute value types must have the value of true"
                        .to_owned(),
                );
            }
            Ok(AttributeValue::Null)
        }
        // `L` and `M` consume their payload (see `from_nested`).
        "L" => match value {
            Value::Array(arr) => Ok(AttributeValue::L(
                arr.into_iter().map(from_nested).collect::<Result<_, _>>()?,
            )),
            _ => Err("L value must be an array".to_owned()),
        },
        "M" => match value {
            Value::Object(obj) => Ok(AttributeValue::M(
                obj.into_iter()
                    .map(|(k, v)| from_nested(v).map(|av| (k, av)))
                    .collect::<Result<_, _>>()?,
            )),
            _ => Err("M value must be an object".to_owned()),
        },
        other => Err(format!("unknown AttributeValue type descriptor: {other}")),
    }
}

/// The start of the duplicates text of a set.
const INVALID: &str = "One or more parameter values were invalid: ";

/// The members of a set as the service lists them in its duplicates text:
/// the members ahead of the first one equal to an earlier one, sorted, then
/// that member and the members after it, as sent. `None` when no member
/// repeats. Measured 2026-11-22: `[b, a, b]` is listed as `[a, b, b]`,
/// `[b, a, a]` as `[a, b, a]` and `[c, b, a, b]` as `[a, b, c, b]`. A `BS`
/// compares its bytes unsigned and an `SS` its code points.
fn listed<T: Ord + Clone>(members: &[T]) -> Option<Vec<T>> {
    let mut ahead = BTreeSet::new();
    let repeat = members.iter().position(|member| !ahead.insert(member))?;
    Some(
        ahead
            .into_iter()
            .chain(&members[repeat..])
            .cloned()
            .collect(),
    )
}

/// The duplicates text of a set of type `tag`, `SS` or `BS`, with its
/// members printed as `list`.
fn duplicates_text(tag: &str, list: &str) -> String {
    let of_type = if tag == "BS" { "of type BS" } else { "" };
    format!("{INVALID}Input collection {list}{of_type} contains duplicates.")
}

/// Each member of a `BS` as the padded base64 of its bytes.
fn encoded(members: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Vec<String> {
    members.into_iter().map(|b| BASE64.encode(b)).collect()
}

/// Whether `message` is a duplicates text of the deserializer that lists the
/// members as [`listed`] does, or a number set's, which names no member.
/// `PutItem`, `UpdateItem` and `DeleteItem` give such a text after
/// `1 validation error detected: `, and the other operations without it
/// (measured 2026-11-22). The text of a `BS` with a member that only the
/// second reading decodes lists the members as sent and is no such text.
#[must_use]
pub fn is_listed_duplicates(message: &str) -> bool {
    message.strip_prefix(INVALID).is_some_and(|text| {
        text.strip_prefix(NUMBER_SET_DUPLICATES) == Some(".")
            || (text.starts_with("Input collection [\"") && text.ends_with(" contains duplicates."))
    })
}

/// The duplicates text of a set of type `tag` with the JSON `members`, the
/// members as sent, when one repeats: the text of `BatchWriteItem` and of a
/// PartiQL parameter (measured 2026-11-22 and 2026-11-06). `None` when no
/// member repeats, and for a member that is not a string or a `BS` member
/// that [`decode_padded_base64`] refuses, which the deserializer refuses.
#[must_use]
pub fn duplicates_as_sent(tag: &str, members: &[serde_json::Value]) -> Option<String> {
    let texts: Vec<&str> = members
        .iter()
        .map(serde_json::Value::as_str)
        .collect::<Option<_>>()?;
    match tag {
        "SS" => listed(&texts).map(|_| duplicates_text(tag, &format!("[{}]", texts.join(", ")))),
        "NS" => has_equal_numbers(members).then(|| NUMBER_SET_DUPLICATES.to_owned()),
        "BS" => {
            let bytes = texts
                .iter()
                .map(|text| decode_padded_base64(text))
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            listed(&bytes)
                .map(|_| duplicates_text(tag, &format!("[{}]", encoded(&bytes).join(", "))))
        }
        _ => None,
    }
}

/// The text [`duplicates_as_sent`] gives for the first set in a wire value,
/// at any depth, that holds a member twice, visited in the order the
/// deserializer reads the value. Any other payload is walked. An `NS` is not
/// compared, as [`NUMBER_SET_DUPLICATES`] names no member.
#[must_use]
pub fn first_duplicates_as_sent(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Object(members) => members.iter().find_map(|(tag, payload)| {
            payload
                .as_array()
                .filter(|_| tag != "NS")
                .and_then(|set| duplicates_as_sent(tag, set))
                .or_else(|| first_duplicates_as_sent(payload))
        }),
        serde_json::Value::Array(items) => items.iter().find_map(first_duplicates_as_sent),
        _ => None,
    }
}

/// The payload of an `SS`.
fn string_set(value: &serde_json::Value) -> Result<AttributeValue, String> {
    let arr = value
        .as_array()
        .ok_or_else(|| "SS value must be an array".to_owned())?;
    if arr.is_empty() {
        return Err(
            "One or more parameter values were invalid: An string set  may not be empty".to_owned(),
        );
    }
    let members: Vec<&str> = arr
        .iter()
        .map(|v| v.as_str().ok_or_else(|| NULL_SET_MEMBER.to_owned()))
        .collect::<Result<_, _>>()?;
    // Listed as Rust's `Debug` prints a list of strings (measured
    // 2026-11-22: U+E000 is printed as `\u{e000}`).
    if let Some(listed) = listed(&members) {
        return Err(duplicates_text("SS", &format!("{listed:?}")));
    }
    Ok(AttributeValue::SS(
        members.into_iter().map(str::to_owned).collect(),
    ))
}

/// The payload of an `NS`.
fn number_set(value: &serde_json::Value) -> Result<AttributeValue, String> {
    let arr = value
        .as_array()
        .ok_or_else(|| "NS value must be an array".to_owned())?;
    if arr.is_empty() {
        return Err(
            "One or more parameter values were invalid: An number set  may not be empty".to_owned(),
        );
    }
    let set: BTreeSet<String> = arr
        .iter()
        .map(|v| {
            let s = v.as_str().ok_or_else(|| EMPTY_ATTRIBUTE_VALUE.to_owned())?;
            Ok(crate::validation::number::validate_and_normalize_number(s)
                .unwrap_or_else(|_| s.to_owned()))
        })
        .collect::<Result<_, String>>()?;
    if set.len() != arr.len() {
        return Err(format!("{INVALID}{NUMBER_SET_DUPLICATES}."));
    }
    Ok(AttributeValue::NS(set))
}

/// The payload of a `BS`.
fn binary_set(value: &serde_json::Value) -> Result<AttributeValue, String> {
    let arr = value
        .as_array()
        .ok_or_else(|| "BS value must be an array".to_owned())?;
    if arr.is_empty() {
        return Err(
            "One or more parameter values were invalid: Binary sets should not be empty".to_owned(),
        );
    }
    let members: Vec<Vec<u8>> = arr
        .iter()
        .map(|v| {
            let b64 = v.as_str().ok_or_else(|| EMPTY_ATTRIBUTE_VALUE.to_owned())?;
            decode_member(b64)
        })
        .collect::<Result<_, _>>()?;
    let Some(listed) = listed(&members) else {
        return Ok(AttributeValue::BS(members.into_iter().collect()));
    };
    // With a member that only the second reading decodes, wherever it
    // stands, the members as sent, each as the base64 of its bytes. Else the
    // JSON array of the listed members (measured 2026-11-21 and 2026-11-22).
    let second_reading = arr
        .iter()
        .filter_map(serde_json::Value::as_str)
        .any(|text| UNPADDED.decode(text).is_err());
    let list = if second_reading {
        format!("[{}]", encoded(&members).join(", "))
    } else {
        serde_json::Value::from(encoded(&listed)).to_string()
    };
    Err(duplicates_text("BS", &list))
}

#[cfg(test)]
mod tests;
