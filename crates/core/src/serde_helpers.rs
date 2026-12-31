// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Custom serde deserializers for `DynamoDB` input validation.
//!
//! Validate `ExpressionAttributeNames` / `ExpressionAttributeValues` map entries
//! at deserialization time, before expression parsing, matching Amazon
//! `DynamoDB`'s order for each map (see `deserialize_placeholder_map`): a
//! non-empty map and the JSON type of each value come first. Then
//! `ExpressionAttributeValues` checks its keys (`<prefix>[A-Za-z0-9_]+`, <=255
//! bytes incl. prefix) ahead of its values, and `ExpressionAttributeNames` its
//! names ahead of its keys.

use std::collections::HashMap;

use serde::de::{self, Deserialize, Deserializer};
use serde_json::{Map, Value};

use crate::deferred_refusal::{ITEM, PLACEHOLDER, START_KEY, TRANSACT_ITEM, refuse};
use crate::error::INVALID_START_KEY;
use crate::types::{
    AttributeValue, EMPTY_ATTRIBUTE_VALUE, Item, MULTI_ATTRIBUTE_VALUE, decode_padded_base64,
};

/// Maximum placeholder key length in bytes, including the `#` / `:` prefix.
const MAX_PLACEHOLDER_KEY_BYTES: usize = 255;

/// A placeholder identifier (the text after the `#` / `:`) is one or more of
/// `[A-Za-z0-9_]`.
pub(crate) fn is_placeholder_ident(rest: &str) -> bool {
    !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Validate one placeholder key. Length is checked before syntax.
///
/// The too-long message carries `; size of key: N` for both maps: measured
/// 2026-10-25 (us-east-1) on PutItem, Scan and Query for
/// `ExpressionAttributeValues` as well as `ExpressionAttributeNames`.
pub(crate) fn validate_placeholder_key(
    key: &str,
    prefix: char,
    field_name: &str,
) -> Result<(), String> {
    if key.len() > MAX_PLACEHOLDER_KEY_BYTES {
        return Err(format!(
            "{field_name} contains invalid key: The expression attribute map \
             contains a key that is too long; size of key: {}",
            key.len()
        ));
    }
    if !key.strip_prefix(prefix).is_some_and(is_placeholder_ident) {
        return Err(format!(
            "{field_name} contains invalid key: Syntax error; key: \"{key}\""
        ));
    }
    Ok(())
}

/// The placeholder map that [`deserialize_placeholder_map`] reads. Its kind
/// fixes the steps in which the two maps differ (measured 2026-11-19).
#[derive(Clone, Copy, PartialEq, Eq)]
enum MapKind {
    /// `ExpressionAttributeNames`. A name that is not a string is refused
    /// first, and an empty name ahead of a malformed key. A JSON null is
    /// neither: an empty name beside it is refused.
    Names,
    /// `ExpressionAttributeValues`. A value the attribute value model cannot
    /// read is refused first, and so is a value with an unpadded `B` that the
    /// model refuses (see [`check_types`]). Then a malformed key comes ahead
    /// of an empty value. A JSON null is not such a value: an empty value
    /// beside it is refused.
    Values,
}

/// Deserialize a placeholder map, sharing the structure check (non-empty map,
/// well-formed keys). The caller supplies the per-type value checks and the
/// conversion. Values arrive as raw `serde_json::Value` so a value error can
/// name its key (serde errors do not carry the failing key).
///
/// The checks come in Amazon `DynamoDB`'s order (measured 2026-11-19). A
/// value of the wrong JSON type is refused first, the first one written,
/// because the service refuses it while it reads the request's JSON.
/// `wrong_type` finds such a value and `convert` gives the first refusal it
/// meets in the value. For a value whose first problem is its type, that is
/// the type fault. For a value with another problem ahead of it, such as an
/// empty member of an `M` ahead of a member of the wrong type, it is the
/// other refusal, where the service refuses the type (measured 2026-11-23).
/// A value with an unpadded `B` and another fault is refused in the same
/// pass. Of such a value and a value of the wrong JSON type, the one written
/// first is refused, as on the service (measured 2026-12-13). Its text is
/// the other fault's, where the service gives its base64 text (#2173).
///
/// Then come the keys and the values, the values first in
/// `ExpressionAttributeNames`. Both are visited in the order a Java `HashMap`
/// of the map yields them (see [`crate::map_order::hash_map_order`]). The
/// service checks the values of `ExpressionAttributeValues` in that order.
/// For the keys and the names the order is `ExtendDB`'s choice.
fn deserialize_placeholder_map<'de, D, T>(
    deserializer: D,
    prefix: char,
    field_name: &str,
    kind: MapKind,
    check_value: impl Fn(&str, &Value) -> Result<(), String>,
    convert: impl Fn(Value) -> Result<T, serde_json::Error>,
) -> Result<Option<HashMap<String, T>>, D::Error>
where
    D: Deserializer<'de>,
{
    let Some(raw) = Option::<serde_json::Map<String, Value>>::deserialize(deserializer)? else {
        return Ok(None);
    };
    if raw.is_empty() {
        return Err(de::Error::custom(format!("{field_name} must not be empty")));
    }
    let wrong_type = |value: &Value| match kind {
        MapKind::Names => !value.is_string() && !value.is_null(),
        MapKind::Values => !value.is_null() && check_types(value, decode_padded_base64).is_err(),
    };
    for value in raw.values().filter(|value| wrong_type(value)) {
        convert(value.clone()).map_err(de::Error::custom)?;
    }
    let has_null = raw.values().any(Value::is_null);
    if kind == MapKind::Values && has_null {
        // Beside a null, a `B` text without its padding is refused as a
        // shape fault, whatever the order of the entries (measured
        // 2026-12-31, us-east-1).
        for value in raw.values().filter(|value| !value.is_null()) {
            check_types(value, decode_padded_base64).map_err(de::Error::custom)?;
        }
    }
    let members = crate::map_order::hash_map_order(raw);
    if kind == MapKind::Names {
        for (key, value) in &members {
            check_value(key, value).map_err(de::Error::custom)?;
        }
    }
    for (key, _) in &members {
        validate_placeholder_key(key, prefix, field_name).map_err(de::Error::custom)?;
    }
    let mut out = HashMap::with_capacity(members.len());
    for (key, value) in members {
        if kind == MapKind::Values {
            // The refusal of an entry is noted at the rank of a placeholder,
            // so that the answer between it and a key or item does not depend
            // on the order of the request's members (see
            // [`crate::deferred_refusal`]). A bad number counts as a refused
            // entry only beside a null, as in a key or an item; with no null
            // it is refused later, as before.
            let refused = match check_value(&key, &value) {
                Err(text) => Some(text),
                Ok(()) if value.is_null() => Some(format!(
                    "{field_name} contains invalid value: {NULL_MEMBER} for key {key}"
                )),
                Ok(()) => None,
            }
            .or_else(|| {
                let number = has_null
                    .then(|| AttributeValue::deserialize(&value).ok())
                    .flatten()
                    .and_then(|read| number_fault(&read))?;
                Some(format!(
                    "{field_name} contains invalid value: {number} for key {key}"
                ))
            });
            if let Some(text) = refused {
                refuse(PLACEHOLDER, text).map_err(de::Error::custom)?;
                return Ok(None);
            }
        }
        let converted = match convert(value) {
            Ok(converted) => converted,
            Err(e) if kind == MapKind::Values => {
                refuse(PLACEHOLDER, e.to_string()).map_err(de::Error::custom)?;
                return Ok(None);
            }
            Err(e) => return Err(de::Error::custom(e)),
        };
        out.insert(key, converted);
    }
    Ok(Some(out))
}

/// Deserialize a `ReadCapacityUnits` or `WriteCapacityUnits` figure. This
/// reader truncates a fraction toward zero and saturates a figure outside the
/// 64-bit range. `DynamoDB` saturates an integer outside that range, and a
/// figure whose integer part has 20 or more digits (measured 2026-11-14,
/// 2026-11-18 and December 2026). It wraps a figure with a fraction or an
/// exponent modulo 2^64 when its integer part has 19 digits and lies outside
/// that range. In December 2026 `DynamoDB` read `9.3e18` as
/// -9146744073709551616, where this reader reads 9223372036854775807. No
/// wrapped figure lands in 1 to 1000000000000, so both refuse such a figure,
/// with different texts.
/// The saturation goes only as far as the largest 64-bit float, the largest
/// number `serde_json` reads. A larger figure, such as `1e400`, gets the parse
/// error `number out of range`, where `DynamoDB` reads it as
/// 9223372036854775807 too (measured 2026-12-03).
/// A figure with a fraction is read as a 64-bit float before the truncation,
/// because the body is parsed before this reader runs. `DynamoDB` truncates
/// the written decimal. So the answers differ where the float is the next
/// integer up: `1.9999999999999999` reads as 2, where `DynamoDB` reads 1
/// (measured in us-east-1 in December 2026). #1203 tracks the exact reading.
///
/// # Errors
///
/// Returns the deserializer error type when the value is not a number, or is
/// a number past the largest 64-bit float.
pub fn deserialize_capacity_units<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    let number = serde_json::Number::deserialize(deserializer)?;
    // `as` truncates a float toward zero and saturates it at the 64-bit bounds.
    #[allow(clippy::cast_possible_truncation)]
    let float = || number.as_f64().map_or(0, |v| v as i64);
    Ok(number.as_i64().unwrap_or_else(float))
}

/// Deserialize `ExpressionAttributeNames`: keys are `#<ident>` (at most 255
/// bytes), the map is non-empty, and each mapped attribute name is non-empty.
///
/// # Errors
///
/// Returns the deserializer error type when a map entry is malformed.
pub fn deserialize_expression_names<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, String>>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_placeholder_map(
        deserializer,
        '#',
        "ExpressionAttributeNames",
        MapKind::Names,
        |key, value| {
            // Only a genuine empty *string* is rejected. A non-string falls
            // through to `convert` -> type error -> SerializationException,
            // matching Amazon DynamoDB. `is_none_or` would mislabel it.
            if value.as_str().is_some_and(str::is_empty) {
                return Err(format!(
                    "ExpressionAttributeNames contains invalid value: \
                     Empty attribute name for key {key}"
                ));
            }
            Ok(())
        },
        serde_json::from_value::<String>,
    )
}

/// Deserialize `ExpressionAttributeValues`: keys are `:<ident>` (at most 255
/// bytes), the map is non-empty, and each `AttributeValue` carries a datatype.
///
/// # Errors
///
/// Returns the deserializer error type when a map entry is malformed.
pub fn deserialize_expression_values<'de, D>(
    deserializer: D,
) -> Result<Option<HashMap<String, AttributeValue>>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_placeholder_map(
        deserializer,
        ':',
        "ExpressionAttributeValues",
        MapKind::Values,
        |key, value| {
            // Empty AttributeValue (no datatype). Caught here so the error names
            // its key. Mirrors the empty-object check in `types::attribute_value`;
            // keep in sync. Only the empty case is prefixed, matching DynamoDB.
            if value.as_object().is_some_and(serde_json::Map::is_empty) {
                return Err(format!(
                    "ExpressionAttributeValues contains invalid value: Supplied \
                     AttributeValue is empty, must contain exactly one of the \
                     supported datatypes for key {key}"
                ));
            }
            Ok(())
        },
        serde_json::from_value::<AttributeValue>,
    )
}

/// Check the JSON types of a statement's parameters (wire attribute
/// values), the first of the two passes of the PartiQL parameter checks.
/// The caller checks every statement of the request this way before it
/// checks anything else of the request. [`deserialize_expression_values`]
/// checks its values the same way before it checks their keys.
///
/// The walk visits every map and list. The request body's JSON nesting
/// limit bounds its depth, at most one level for each two JSON levels.
///
/// # Errors
///
/// Returns a description of the first value whose JSON the attribute value
/// model cannot read: a value that is not a JSON object, or a member with a
/// payload of the wrong JSON type.
pub fn check_parameter_types(parameters: &[Value]) -> Result<(), String> {
    parameters
        .iter()
        .try_for_each(|parameter| check_types(parameter, decode_padded_base64))
}

/// [`check_parameter_types`] of one wire attribute value, with `decode` for
/// each `B` text and `BS` member. The `PartiQL` checks decode them with their
/// `=` padding: a parameter without it is refused (measured 2026-11-21). An
/// expression attribute value without it is readable, but it goes to the
/// attribute value model ahead of the key checks, so a second fault in the
/// same value, such as a `BS` whose members decode alike, is refused first
/// (measured 2026-12-13).
///
/// # Errors
///
/// The refusal of `decode`, or the description of the first payload of the
/// wrong JSON type.
pub fn check_types(
    value: &Value,
    decode: fn(&str) -> Result<Vec<u8>, String>,
) -> Result<(), String> {
    check_payloads(value, decode, false)
}

/// [`check_types`] for the values a `PutItem` or `BatchWriteItem` writes,
/// where the service reads a `BOOL` or `NULL` payload written as one of the
/// strings in [`reads_as_boolean`] as a boolean. The other readers keep
/// refusing them (#1424).
///
/// # Errors
///
/// As [`check_types`].
pub fn check_written_types(
    value: &Value,
    decode: fn(&str) -> Result<Vec<u8>, String>,
) -> Result<(), String> {
    check_payloads(value, decode, true)
}

/// The strings the service reads as a boolean, in any ASCII case: the first
/// five as true, the others as false. It refuses every other string with
/// `SerializationException`. Measured 2026-11-10 for each of them in
/// `UpdateContinuousBackups` `PointInTimeRecoveryEnabled`, 2026-11-11 for
/// `"yes"` and `"TRUE"` in `GetItem` `ConsistentRead` and `"no"` in `Query`
/// `ScanIndexForward`, and 2026-11-23 on `Query` for `"T"`, `"0"` and the
/// refused `"on"`.
pub const BOOLEAN_TEXTS: [&str; 10] = ["true", "t", "yes", "y", "1", "false", "f", "no", "n", "0"];

/// Whether the service reads `text` in a `BOOL` or `NULL` payload as a
/// boolean: one of [`BOOLEAN_TEXTS`] (measured 2026-12-28, us-east-1, two
/// sends per string; `on`, `off`, the empty string and `x` are refused).
fn reads_as_boolean(text: &str) -> bool {
    BOOLEAN_TEXTS
        .iter()
        .any(|word| text.eq_ignore_ascii_case(word))
}

fn check_payloads(
    value: &Value,
    decode: fn(&str) -> Result<Vec<u8>, String>,
    boolean_text: bool,
) -> Result<(), String> {
    let Value::Object(members) = value else {
        return Err(AttributeValue::deserialize(value).err().map_or_else(
            || "an attribute value must be a JSON object".to_owned(),
            |e| e.to_string(),
        ));
    };
    for (tag, payload) in typed_members(members) {
        match (tag, payload) {
            ("S" | "N", Value::String(_)) | ("NULL" | "BOOL", Value::Bool(_)) => {}
            ("NULL" | "BOOL", Value::String(text)) if boolean_text && reads_as_boolean(text) => {}
            ("B", Value::String(text)) => drop(decode(text)?),
            ("SS" | "NS", Value::Array(items)) => {
                if items
                    .iter()
                    .any(|item| !item.is_string() && !item.is_null())
                {
                    return Err(format!("{tag} member must be a string"));
                }
            }
            ("BS", Value::Array(items)) => {
                for item in items {
                    match item {
                        Value::String(text) => drop(decode(text)?),
                        Value::Null => {}
                        _ => return Err("BS member must be a base64 string".to_owned()),
                    }
                }
            }
            ("M", Value::Object(entries)) => {
                for member in entries.values().filter(|member| !member.is_null()) {
                    check_payloads(member, decode, boolean_text)?;
                }
            }
            ("L", Value::Array(items)) => {
                for item in items.iter().filter(|item| !item.is_null()) {
                    check_payloads(item, decode, boolean_text)?;
                }
            }
            (tag, _) => return Err(wrong_payload(tag)),
        }
    }
    Ok(())
}

/// The description of a payload of the wrong JSON type, in the attribute
/// value deserializer's words.
fn wrong_payload(tag: &str) -> String {
    let expected = match tag {
        "S" | "N" => "a string",
        "B" => "a base64 string",
        "NULL" | "BOOL" => "a boolean",
        "M" => "an object",
        _ => "an array",
    };
    format!("{tag} value must be {expected}")
}

/// The members of an attribute value the model reads: those it names whose
/// value is not null, in the order the value holds them.
pub(crate) fn typed_members(members: &Map<String, Value>) -> impl Iterator<Item = (&str, &Value)> {
    members
        .iter()
        .filter(|(tag, payload)| !payload.is_null() && KNOWN_DESCRIPTORS.contains(&tag.as_str()))
        .map(|(tag, payload)| (tag.as_str(), payload))
}

/// The `AttributeValue` type descriptors ExtendDB recognizes.
const KNOWN_DESCRIPTORS: &[&str] = &["S", "N", "B", "SS", "NS", "BS", "M", "L", "BOOL", "NULL"];

/// Read one `ExclusiveStartKey` value, and each value nested in its `L` or
/// `M`, as DynamoDB does when each payload is valid (measured 2026-12-01,
/// us-east-1). Members that are not descriptors, and descriptors whose
/// payload is null, are ignored. A value with no other descriptor is "empty"
/// and one with several is "more than one datatypes set". These two refusals
/// carry the starting-key sentence. When the one descriptor is an empty `NS`,
/// an `SS` with duplicates or a `NULL` of false, its own text is kept with no
/// prefix. Elements of an `L` are read in order, and the first element that
/// this reader refuses decides the answer. The service reads each payload
/// before it counts the descriptors, so a payload fault such as a bad number
/// decides first there; this reader counts first (#720).
fn start_key_value(value: Value) -> Result<AttributeValue, String> {
    let Value::Object(object) = value else {
        return serde_json::from_value(value).map_err(|e| e.to_string());
    };
    let mut known = object
        .into_iter()
        .filter(|(k, v)| !v.is_null() && KNOWN_DESCRIPTORS.contains(&k.as_str()));
    let (key, value) = match (known.next(), known.next()) {
        (None, _) => return Err(format!("{INVALID_START_KEY}: {EMPTY_ATTRIBUTE_VALUE}")),
        (Some(_), Some(_)) => return Err(format!("{INVALID_START_KEY}: {MULTI_ATTRIBUTE_VALUE}")),
        (Some(only), None) => only,
    };
    match (key.as_str(), value) {
        ("L", Value::Array(elements)) => elements
            .into_iter()
            .map(start_key_value)
            .collect::<Result<_, _>>()
            .map(AttributeValue::L),
        ("M", Value::Object(members)) => members
            .into_iter()
            .map(|(k, v)| start_key_value(v).map(|av| (k, av)))
            .collect::<Result<_, _>>()
            .map(AttributeValue::M),
        (key, value) => crate::types::from_descriptor(key, value),
    }
}

/// Deserialize `ExclusiveStartKey` (Query and Scan); see [`start_key_value`].
/// A valid value deserializes as before.
///
/// # Errors
///
/// Returns the deserializer error type when a key value is malformed.
pub fn deserialize_exclusive_start_key<'de, D>(deserializer: D) -> Result<Option<Item>, D::Error>
where
    D: Deserializer<'de>,
{
    let Some(raw) = Option::<serde_json::Map<String, Value>>::deserialize(deserializer)? else {
        return Ok(None);
    };
    if raw.values().any(Value::is_null) {
        // A value of the wrong JSON type comes first. Then DynamoDB names the
        // first member in the order of a Java `HashMap` that is null or that
        // it refuses, a bad number included (measured 2026-12-28 and
        // 2026-12-31, us-east-1: `{"a": null, "p": null}` names `p`,
        // `{"pk": {}, "zz": null}` names `pk`, `{"sk": {"N": "x"}, "zz":
        // null}` the number).
        check_shapes(&raw).map_err(de::Error::custom)?;
        for (name, value) in crate::map_order::hash_map_order(&raw) {
            let text = if value.is_null() {
                format!("{INVALID_START_KEY}: {}", null_member(name))
            } else {
                match start_key_value(value.clone()) {
                    Err(text) => text,
                    Ok(read) => match number_fault(&read) {
                        Some(text) => text,
                        None => continue,
                    },
                }
            };
            refuse(START_KEY, text).map_err(de::Error::custom)?;
            return Ok(None);
        }
    }
    let mut out = Item::new();
    for (name, value) in raw {
        let av = start_key_value(value).map_err(de::Error::custom)?;
        out.insert(name, av);
    }
    Ok(Some(out))
}

/// The text DynamoDB gives a JSON null in a key or item map, for an attribute
/// value that is null. Followed by `: <name> is null` for a member of such a map.
pub const NULL_MEMBER: &str = "The supplied Item contains a null AttributeValue";

/// Read the members of a key or item map. A member of the wrong JSON type
/// anywhere is a shape fault and comes first. Then DynamoDB refuses the first
/// member in the order of a Java `HashMap` that is null, or that the attribute
/// value model refuses, whichever comes first (measured 2026-12-28, us-east-1,
/// each request twice: a null `a` beside `{}` in `b` names `a`, `{}` in `a`
/// beside a null `b` names `{}`, and a null beside `{"S": 1}` answers the
/// shape fault). `null_text` words the refusal of a null member by its name.
fn read_member_map(
    raw: Map<String, Value>,
    rank: u8,
    null_text: impl Fn(&str) -> String,
) -> Result<Item, String> {
    // A map with no null member is read once, in the request's order, as
    // before: the `B` readings of `read_request` depend on that order.
    if !raw.values().any(Value::is_null) {
        return raw
            .into_iter()
            .map(|(name, value)| {
                AttributeValue::deserialize(value)
                    .map(|read| (name, read))
                    .map_err(|e| e.to_string())
            })
            .collect();
    }
    check_shapes(&raw)?;
    let mut item = Item::new();
    for (name, value) in crate::map_order::hash_map_order(raw) {
        let text = if value.is_null() {
            null_text(&name)
        } else {
            match AttributeValue::deserialize(value) {
                Err(e) => e.to_string(),
                Ok(read) => match number_fault(&read) {
                    Some(text) => text,
                    None => {
                        item.insert(name, read);
                        continue;
                    }
                },
            }
        };
        refuse(rank, text)?;
        break;
    }
    Ok(item)
}

/// The shape faults of the members of a map that holds a null: a value of the
/// wrong JSON type or a `B` text that does not decode with its padding. Each is
/// answered ahead of the null (measured 2026-12-28, us-east-1: a null beside
/// `{"S": 1}`, `{"B": "!!!"}` or `{"B": "YQ"}` answers `SerializationException`).
fn check_shapes(raw: &Map<String, Value>) -> Result<(), String> {
    raw.values()
        .filter(|value| !value.is_null())
        .try_for_each(|value| check_types(value, decode_padded_base64))
}

/// Deserialize a key or an item (`Key`, `Item`): a member that is a JSON null
/// is refused as DynamoDB refuses it, with [`NULL_MEMBER`] and the member name.
///
/// # Errors
///
/// Returns the deserializer error type when the value is not a map, or a
/// member is null or not a valid attribute value.
pub fn deserialize_item<'de, D>(deserializer: D) -> Result<Item, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Map::<String, Value>::deserialize(deserializer)?;
    read_member_map(raw, ITEM, null_member).map_err(de::Error::custom)
}

/// [`deserialize_item`] for the `Key` or `Item` of a transaction member. When
/// it and an entry of `ExpressionAttributeValues` are both refused, the
/// entry is named, where a single-item request names the item.
///
/// # Errors
///
/// As [`deserialize_item`].
pub fn deserialize_transact_item<'de, D>(deserializer: D) -> Result<Item, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = Map::<String, Value>::deserialize(deserializer)?;
    read_member_map(raw, TRANSACT_ITEM, null_member).map_err(de::Error::custom)
}

/// Deserialize the `Keys` of a `BatchGetItem` table, each as [`deserialize_item`].
///
/// # Errors
///
/// Returns the deserializer error type when a key is malformed.
pub fn deserialize_items<'de, D>(deserializer: D) -> Result<Vec<Item>, D::Error>
where
    D: Deserializer<'de>,
{
    Vec::<Map<String, Value>>::deserialize(deserializer)?
        .into_iter()
        .map(|raw| read_member_map(raw, ITEM, null_member).map_err(de::Error::custom))
        .collect()
}

/// The service's text for the first number in `value` that it cannot store,
/// in a `N`, an `NS` or inside an `L` or `M`. A walk that names the first
/// refused member of a map counts such a number as a refusal (measured
/// 2026-12-31, us-east-1).
fn number_fault(value: &AttributeValue) -> Option<String> {
    let bad = |n: &String| {
        crate::validation::number::normalize_number(n)
            .err()
            .map(|fault| fault.message(n))
    };
    match value {
        AttributeValue::N(n) => bad(n),
        AttributeValue::NS(set) => set.iter().find_map(bad),
        AttributeValue::L(list) => list.iter().find_map(number_fault),
        AttributeValue::M(map) => map.values().find_map(number_fault),
        _ => None,
    }
}

/// Whether `message` is the text of a number the service cannot store.
#[must_use]
pub fn is_number_refusal(message: &str) -> bool {
    use crate::validation::number::{NOT_A_NUMBER, NumberFault};
    message.starts_with(NOT_A_NUMBER)
        || [
            NumberFault::Overflow,
            NumberFault::Underflow,
            NumberFault::TooManyDigits,
        ]
        .iter()
        .any(|fault| message == fault.text())
}

/// The refusal text of a null member of a map, with the member name.
fn null_member(name: &str) -> String {
    format!("{NULL_MEMBER}: {name} is null")
}

/// Whether `message` is the refusal of a null member of a key, an item or a
/// start key, which a handler answers as a `ValidationException`.
#[must_use]
pub fn is_null_member_refusal(message: &str) -> bool {
    let message = message
        .strip_prefix(INVALID_START_KEY)
        .map_or(message, |rest| rest.trim_start_matches(": "));
    message.starts_with(NULL_MEMBER)
}

/// Deserialize `AttributesToGet`. A JSON null element is read as an empty
/// name, which the handlers refuse with `Empty attribute name`, as DynamoDB
/// does for a null or an empty element (measured 2026-12-28, us-east-1).
///
/// # Errors
///
/// Returns the deserializer error type when the value is not a list of
/// strings and nulls.
pub fn deserialize_attributes_to_get<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let names = Option::<Vec<Option<String>>>::deserialize(deserializer)?;
    Ok(names.map(|names| names.into_iter().map(Option::unwrap_or_default).collect()))
}

/// [`deserialize_attributes_to_get`] for `BatchGetItem`, where an empty or
/// null name is named ahead of a null key of the same request (measured
/// 2026-12-31, us-east-1: a `Key` null beside `AttributesToGet` `[""]` or
/// `[null]` answers `Empty attribute name`).
///
/// # Errors
///
/// As [`deserialize_attributes_to_get`].
pub fn deserialize_batch_attributes_to_get<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    let names = deserialize_attributes_to_get(deserializer)?;
    if names.iter().flatten().any(String::is_empty) {
        crate::deferred_refusal::note_companion(START_KEY, EMPTY_NAME);
    }
    Ok(names)
}

/// The text of an empty or null `AttributesToGet` name.
pub const EMPTY_NAME: &str = "Empty attribute name";

/// Deserialize `ScanIndexForward`. DynamoDB reads a JSON null as a missing
/// member, which scans forward (measured 2026-12-28, us-east-1).
///
/// # Errors
///
/// Returns the deserializer error type when the value is not a boolean or null.
pub fn deserialize_scan_index_forward<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(true))
}

/// Whether the JSON number token `text`, as written, is a decimal: it has a
/// fraction or an exponent (`1.0`, `-0.0`, `1e5`, `1E5`, `1e20`). The service
/// reads any other token, digits with an optional leading `-`, as an integer
/// however large, `-0` included (measured 2026-12-14, us-east-1). A parsed
/// `Number` has lost this: `18446744073709551616` and `18446744073709551616.0`
/// parse to the same `f64`.
#[must_use]
pub fn is_decimal_token(text: &str) -> bool {
    text.bytes().any(|b| matches!(b, b'.' | b'e' | b'E'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[test]
    fn written_types_read_a_boolean_string_and_check_types_does_not() {
        let decode = decode_padded_base64;
        for word in [
            "true", "FALSE", "t", "Yes", "y", "1", "false", "F", "no", "N", "0",
        ] {
            for tag in ["BOOL", "NULL"] {
                let value = serde_json::json!({ tag: word });
                assert_eq!(check_written_types(&value, decode), Ok(()), "{value}");
                assert!(check_types(&value, decode).is_err(), "{value}");
            }
        }
        for word in ["on", "off", "", "x"] {
            let value = serde_json::json!({"BOOL": word});
            assert!(check_written_types(&value, decode).is_err(), "{value}");
        }
        let in_map = serde_json::json!({"M": {"a": {"BOOL": "y"}, "b": {"NULL": "f"}}});
        assert_eq!(check_written_types(&in_map, decode), Ok(()));
        assert!(check_types(&in_map, decode).is_err());
        let nested = serde_json::json!({"L": [{"BOOL": "true"}, {"NS": [1]}]});
        assert!(check_written_types(&nested, decode).is_err());
    }

    #[test]
    fn a_token_is_a_decimal_when_it_has_a_fraction_or_an_exponent() {
        for text in [
            "1.0",
            "-0.0",
            "1e5",
            "1E5",
            "1e20",
            "18446744073709551616.0",
        ] {
            assert!(is_decimal_token(text), "{text}");
        }
        for text in [
            "0",
            "-0",
            "1",
            "18446744073709551616",
            "-9223372036854775809",
        ] {
            assert!(!is_decimal_token(text), "{text}");
        }
    }

    #[derive(Debug, Deserialize)]
    struct TestNames {
        #[serde(default, deserialize_with = "deserialize_expression_names")]
        names: Option<HashMap<String, String>>,
    }

    #[derive(Debug, Deserialize)]
    struct TestValues {
        #[serde(default, deserialize_with = "deserialize_expression_values")]
        values: Option<HashMap<String, AttributeValue>>,
    }

    fn names_err(json: &str) -> String {
        serde_json::from_str::<TestNames>(json)
            .unwrap_err()
            .to_string()
    }

    fn values_err(json: &str) -> String {
        serde_json::from_str::<TestValues>(json)
            .unwrap_err()
            .to_string()
    }

    #[derive(Debug, Deserialize)]
    struct TestStartKey {
        #[serde(default, deserialize_with = "deserialize_exclusive_start_key")]
        key: Option<Item>,
    }

    fn start_key_err(json: &str) -> String {
        // Match the production path (serde_json::from_value), which does not
        // append a position suffix to a custom error, unlike from_str.
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        serde_json::from_value::<TestStartKey>(value)
            .unwrap_err()
            .to_string()
    }

    const NS_EMPTY: &str =
        "One or more parameter values were invalid: An number set  may not be empty";

    /// Each `pk` value and DynamoDB's answer to a Scan with it as the whole
    /// `ExclusiveStartKey` (us-east-1, 2026-12-01, each sent twice).
    #[test]
    fn start_key_value_shapes_answer_as_the_service() {
        let empty = format!("{INVALID_START_KEY}: {EMPTY_ATTRIBUTE_VALUE}");
        let multi = format!("{INVALID_START_KEY}: {MULTI_ATTRIBUTE_VALUE}");
        let (empty, multi) = (empty.as_str(), multi.as_str());
        let cases = [
            (r#"{}"#, empty),
            (r#"{"X":"1"}"#, empty),
            (r#"{"X":"1","Y":"2"}"#, empty),
            (r#"{"X":1}"#, empty),
            (r#"{"s":"a"}"#, empty),
            (r#"{"S":null}"#, empty),
            (r#"{"S":null,"N":null}"#, empty),
            (r#"{"L":null}"#, empty),
            (r#"{"L":[{"S":null}]}"#, empty),
            (r#"{"S":"a","N":"1"}"#, multi),
            (r#"{"NULL":true,"BOOL":true}"#, multi),
            (r#"{"L":[{}]}"#, empty),
            (r#"{"L":[{"X":"1"}]}"#, empty),
            (r#"{"L":[{"X":"1","Y":"2"}]}"#, empty),
            (r#"{"L":[{"L":[{}]}]}"#, empty),
            (r#"{"M":{"a":{}}}"#, empty),
            (r#"{"M":{"a":{"X":"1"}}}"#, empty),
            (r#"{"L":[{"S":"a","N":"1"}]}"#, multi),
            (r#"{"NS":[]}"#, NS_EMPTY),
            (
                r#"{"NULL":false}"#,
                "One or more parameter values were invalid: Null attribute value types must have the value of true",
            ),
            (r#"{"NS":[],"X":"1"}"#, NS_EMPTY),
            (r#"{"L":[{"NS":[]}]}"#, NS_EMPTY),
            (r#"{"L":[{"NS":[]},{}]}"#, NS_EMPTY),
            (r#"{"L":[{},{"NS":[]}]}"#, empty),
            (r#"{"L":[{"X":"1"},{"NS":[]}]}"#, empty),
        ];
        for (value, expected) in cases {
            let json = format!(r#"{{"key":{{"pk":{value}}}}}"#);
            assert_eq!(start_key_err(&json), expected, "pk = {value}");
        }
    }

    /// A member that is not a type descriptor is ignored beside one that is.
    #[test]
    fn start_key_ignores_a_member_that_is_not_a_descriptor() {
        for (value, expected) in [
            (r#"{"S":"a","X":"1"}"#, AttributeValue::S("a".to_owned())),
            (
                r#"{"X":{"deep":1},"S":"a"}"#,
                AttributeValue::S("a".to_owned()),
            ),
            (r#"{"NS":null,"S":"a"}"#, AttributeValue::S("a".to_owned())),
            (
                r#"{"L":[{"S":"a","X":"1"}]}"#,
                AttributeValue::L(vec![AttributeValue::S("a".to_owned())]),
            ),
        ] {
            let json = format!(r#"{{"key":{{"pk":{value}}}}}"#);
            let parsed: TestStartKey = serde_json::from_str(&json).unwrap();
            assert_eq!(parsed.key.unwrap()["pk"], expected, "pk = {value}");
        }
    }

    #[test]
    fn start_key_set_member_text_is_not_mistaken_for_a_descriptor() {
        // A recognized descriptor (SS) whose data contains "descriptor" must
        // keep its own error, not the prefixed empty one.
        let msg = start_key_err(
            r#"{"key":{"pk":{"SS":["unknown AttributeValue type descriptor","unknown AttributeValue type descriptor"]}}}"#,
        );
        assert!(msg.contains("contains duplicates"), "{msg}");
        assert!(!msg.contains("provided starting key"), "{msg}");
    }

    #[test]
    fn start_key_valid_value_deserializes() {
        let parsed: TestStartKey =
            serde_json::from_str(r#"{"key":{"pk":{"S":"p0"},"sk":{"S":"x"}}}"#).unwrap();
        assert_eq!(parsed.key.unwrap().len(), 2);
    }

    #[test]
    fn start_key_absent_is_none() {
        let parsed: TestStartKey = serde_json::from_str("{}").unwrap();
        assert!(parsed.key.is_none());
    }

    #[test]
    fn names_missing_hash_rejected() {
        assert!(names_err(r#"{"names":{"a":"real"}}"#).contains("Syntax error; key"));
    }

    #[test]
    fn names_with_hash_accepted() {
        let json = "{\"names\":{\"#a\":\"real\"}}";
        let parsed: TestNames = serde_json::from_str(json).unwrap();
        assert!(parsed.names.unwrap().contains_key("#a"));
    }

    #[test]
    fn names_empty_rejected() {
        assert!(names_err(r#"{"names":{}}"#).contains("must not be empty"));
    }

    #[test]
    fn names_prefix_only_key_rejected() {
        assert!(names_err(r##"{"names":{"#":"foo"}}"##).contains(
            r##"ExpressionAttributeNames contains invalid key: Syntax error; key: "#""##
        ));
    }

    #[test]
    fn names_invalid_char_key_rejected() {
        assert!(names_err(r##"{"names":{"#a-b":"foo"}}"##).contains(
            r##"ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b""##
        ));
    }

    #[test]
    fn names_key_too_long_reports_size() {
        let key = format!("#{}", "a".repeat(255)); // 256 bytes including '#'
        let json = format!(r#"{{"names":{{"{key}":"foo"}}}}"#);
        let msg = names_err(&json);
        assert!(
            msg.contains("contains a key that is too long; size of key: 256"),
            "{msg}"
        );
    }

    #[test]
    fn names_length_checked_before_syntax() {
        let key = format!("#{}-x", "a".repeat(255)); // too long AND invalid char
        let json = format!(r#"{{"names":{{"{key}":"foo"}}}}"#);
        let msg = names_err(&json);
        assert!(msg.contains("too long; size of key: 258"), "{msg}");
    }

    #[test]
    fn names_empty_value_rejected() {
        assert!(names_err(r##"{"names":{"#a":""}}"##).contains(
            "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a"
        ));
    }

    #[test]
    fn names_valid_ident_with_digits_and_underscore_accepted() {
        let parsed: TestNames = serde_json::from_str("{\"names\":{\"#a_1\":\"foo\"}}").unwrap();
        assert!(parsed.names.unwrap().contains_key("#a_1"));
    }

    #[test]
    fn values_missing_colon_rejected() {
        assert!(values_err(r#"{"values":{"v":{"S":"x"}}}"#).contains("Syntax error; key"));
    }

    #[test]
    fn values_with_colon_accepted() {
        let parsed: TestValues = serde_json::from_str(r#"{"values":{":v":{"S":"x"}}}"#).unwrap();
        assert!(parsed.values.is_some());
    }

    #[test]
    fn values_prefix_only_key_rejected() {
        assert!(
            values_err(r#"{"values":{":":{"S":"x"}}}"#).contains(
                r#"ExpressionAttributeValues contains invalid key: Syntax error; key: ":""#
            )
        );
    }

    #[test]
    fn values_key_too_long_reports_size() {
        // Measured 2026-10-25 (us-east-1), PutItem, Scan and Query: the Values
        // message carries the size suffix like the Names one.
        let key = format!(":{}", "a".repeat(255)); // 256 bytes including ':'
        let json = format!(r#"{{"values":{{"{key}":{{"S":"x"}}}}}}"#);
        let msg = values_err(&json);
        assert!(
            msg.contains(
                "ExpressionAttributeValues contains invalid key: The expression \
                 attribute map contains a key that is too long; size of key: 256"
            ),
            "{msg}"
        );
    }

    #[test]
    fn values_empty_attribute_value_rejected() {
        let msg = values_err(r#"{"values":{":v":{}}}"#);
        assert!(
            msg.contains(
                "ExpressionAttributeValues contains invalid value: Supplied \
                 AttributeValue is empty, must contain exactly one of the \
                 supported datatypes for key :v"
            ),
            "{msg}"
        );
    }

    #[test]
    fn values_empty_string_accepted() {
        let parsed: TestValues = serde_json::from_str(r#"{"values":{":v":{"S":""}}}"#).unwrap();
        assert!(parsed.values.is_some());
    }

    #[test]
    fn names_key_length_is_bytes_not_chars() {
        // 128 two-byte chars after '#' = 257 bytes (129 chars): too long, size in bytes.
        let key = format!("#{}", "\u{00e9}".repeat(128));
        assert_eq!(key.chars().count(), 129);
        assert_eq!(key.len(), 257);
        let json = format!(r#"{{"names":{{"{key}":"foo"}}}}"#);
        let msg = names_err(&json);
        assert!(
            msg.contains("contains a key that is too long; size of key: 257"),
            "{msg}"
        );
    }

    #[test]
    fn names_non_string_value_is_type_error_not_empty() {
        // Non-string value: type error (SerializationException), not "Empty attribute name".
        let msg = names_err(r##"{"names":{"#a":5}}"##);
        assert!(!msg.contains("Empty attribute name"), "{msg}");
        assert!(
            msg.contains("invalid type") || msg.contains("expected a string"),
            "{msg}"
        );
    }

    /// Two faults in one map, the members of `first` written ahead of those
    /// of `second` and after them, and the refusal `ExtendDB` gives for the
    /// member the service named in both orders (measured 2026-11-12,
    /// 2026-11-19 and 2026-12-13). The map's own order is name order when
    /// this crate's tests build alone, as in `cargo test -p extenddb-core`,
    /// and the order written in a build with serde_json's `preserve_order`
    /// feature, such as `cargo test --workspace`.
    #[test]
    fn two_faults_in_one_map_are_refused_as_the_service_refuses_them() {
        let empty_value = |key: &str| {
            format!(
                "ExpressionAttributeValues contains invalid value: Supplied AttributeValue \
                 is empty, must contain exactly one of the supported datatypes for key {key}"
            )
        };
        let empty_name = |key: &str| {
            format!(
                "ExpressionAttributeNames contains invalid value: Empty attribute name for key {key}"
            )
        };
        let values_key =
            r#"ExpressionAttributeValues contains invalid key: Syntax error; key: "b""#;
        let s_number = "S value must be a string".to_owned();
        let name_number = "invalid type: integer `5`, expected a string".to_owned();
        let rows = [
            // Two empty values: the one in the lower bucket (see
            // `crate::map_order`). In 4 buckets `:b` is in 0, `:c` in 1 and
            // `:a` in 3. In 8, `:c` is in 1, `:f` in 4, `:p` in 6 and `:a`
            // and `:q` in 7.
            ("values", r#"":c":{}"#, r#"":b":{}"#, empty_value(":b")),
            ("values", r#"":a":{}"#, r#"":c":{}"#, empty_value(":c")),
            (
                "values",
                r#"":a":{}"#,
                r#"":f":{},":p":{"S":"p"},":q":{"S":"q"}"#,
                empty_value(":f"),
            ),
            // A value of the wrong JSON type, wherever it stands.
            ("values", r#"":b":{}"#, r#"":a":{"S":5}"#, s_number.clone()),
            (
                "values",
                r#""b":{"S":"p"}"#,
                r#"":c":{"S":5}"#,
                s_number.clone(),
            ),
            ("names", r##""#c":"""##, r##""#b":5"##, name_number.clone()),
            ("names", r#""b":"x""#, r##""#c":5"##, name_number),
            // A malformed key ahead of an empty value, but an empty name
            // ahead of a malformed key.
            ("values", r#""b":{}"#, r#"":c":{}"#, values_key.to_owned()),
            (
                "values",
                r#""b":{"S":"p"}"#,
                r#"":c":{}"#,
                values_key.to_owned(),
            ),
            // The empty value in an `M`, beside a `B` with its padding
            // (2026-12-13).
            (
                "values",
                r#""b":{"S":"p"}"#,
                r#"":c":{"M":{"x":{},"y":{"B":"YQ=="}}}"#,
                values_key.to_owned(),
            ),
            ("names", r#""b":"x""#, r##""#c":"""##, empty_name("#c")),
            // A value refused for its content is met in its bucket.
            (
                "values",
                r#"":b":{"NULL":false}"#,
                r#"":a":{}"#,
                "One or more parameter values were invalid: Null attribute value types \
                 must have the value of true"
                    .to_owned(),
            ),
            // A `BS` whose members decode alike once a missing padding is
            // read, ahead of a malformed key (2026-12-13). The service also
            // quotes the members (#1312).
            (
                "values",
                r#""b":{"S":"p"}"#,
                r#"":c":{"BS":["YQ","YQ=="]}"#,
                "One or more parameter values were invalid: Input collection [YQ==, YQ==]of \
                 type BS contains duplicates."
                    .to_owned(),
            ),
            // A value of the wrong JSON type ahead of a `BS` whose members
            // are alike (2026-12-13).
            (
                "values",
                r#"":a":{"BS":["YQ==","YQ=="]}"#,
                r#"":b":{"S":5}"#,
                s_number,
            ),
            // A JSON null is not a value of the wrong type.
            ("values", r#"":b":{}"#, r#"":a":null"#, empty_value(":b")),
            ("names", r##""#c":"""##, r##""#b":null"##, empty_name("#c")),
        ];
        for (map, first, second, refusal) in rows {
            for members in [format!("{first},{second}"), format!("{second},{first}")] {
                let json = format!("{{\"{map}\":{{{members}}}}}");
                let msg = if map == "names" {
                    names_err(&json)
                } else {
                    values_err(&json)
                };
                // serde_json ends the message with the position of the fault.
                let msg = msg
                    .rsplit_once(" at line ")
                    .map_or(msg.as_str(), |(m, _)| m);
                assert_eq!(msg, refusal, "{json}");
            }
        }
    }

    /// A `B` value or a `BS` member that does not decode gets the text of
    /// the base64 decoders, which is the service's (measured 2026-11-20 and
    /// 2026-11-25, `tests/test_binary_base64.py`), in
    /// `ExpressionAttributeValues` and in a PartiQL parameter.
    #[test]
    fn a_value_that_does_not_decode_as_base64_gets_the_service_text() {
        let length_2 = "Base64 encoded length is expected a multiple of 4 bytes but found: 2";
        let msg = values_err(r#"{"values":{":v":{"B":"!!"}}}"#);
        let msg = msg
            .rsplit_once(" at line ")
            .map_or(msg.as_str(), |(m, _)| m);
        assert_eq!(msg, length_2);
        let parameters = [serde_json::json!({"BS": ["YQ==", "!!"]})];
        assert_eq!(check_parameter_types(&parameters), Err(length_2.to_owned()));
    }
}

#[cfg(test)]
#[path = "serde_helpers_null_tests.rs"]
mod null_tests;
