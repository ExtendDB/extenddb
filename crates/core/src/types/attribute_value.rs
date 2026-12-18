// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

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
            Self::BS(v) => {
                let encoded: Vec<String> = v.iter().map(|b| BASE64.encode(b)).collect();
                map.serialize_entry("BS", &encoded)?;
            }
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

/// Decode the text of a `B` value or a `BS` member of a PartiQL parameter,
/// which must carry its `=` padding (measured 2026-11-21).
pub fn decode_padded_base64(text: &str) -> Result<Vec<u8>, String> {
    decode_with(&BASE64, text)
}

fn decode_with(engine: &GeneralPurpose, text: &str) -> Result<Vec<u8>, String> {
    let [too_short, length, last_character] = BASE64_TEXTS;
    engine.decode(text).map_err(|_| match text.len() {
        1 => too_short.to_owned(),
        2 if text == "==" => String::new(),
        n if n % 4 != 0 => format!("{length}{n}"),
        _ if text
            .trim_end_matches('=')
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/') =>
        {
            last_character.to_owned()
        }
        _ => String::new(),
    })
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
            Ok(AttributeValue::B(decode_base64(b64)?))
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
    let set: BTreeSet<String> = arr
        .iter()
        .map(|v| {
            v.as_str()
                .map(std::borrow::ToOwned::to_owned)
                .ok_or_else(|| NULL_SET_MEMBER.to_owned())
        })
        .collect::<Result<_, _>>()?;
    let values: Vec<String> = arr
        .iter()
        .filter_map(|v| v.as_str().map(std::borrow::ToOwned::to_owned))
        .collect();
    if values.len() != set.len() {
        let repr = values.join(", ");
        return Err(format!(
            "One or more parameter values were invalid: Input collection [{repr}] contains duplicates."
        ));
    }
    Ok(AttributeValue::SS(set))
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
    // A number that cannot be normalized keeps its spelling in the set, so
    // that the operation's number check refuses it. A zero of 19 or more
    // characters is one of these. `PutItem`, `UpdateItem` and
    // `TransactWriteItems` refuse it as out of range, also beside a `0`
    // (measured 2026-12-08: `["0", "00000000000000E-131"]` is a `Number
    // underflow`). `BatchWriteItem` and a PartiQL parameter read it as `0` and
    // refuse the set as a duplicate; they check that themselves (see
    // `batch_write_item` and `has_equal_parameter_numbers`).
    let set: BTreeSet<String> = arr
        .iter()
        .map(|v| {
            let s = v.as_str().ok_or_else(|| EMPTY_ATTRIBUTE_VALUE.to_owned())?;
            Ok(crate::validation::number::validate_and_normalize_number(s)
                .unwrap_or_else(|_| s.to_owned()))
        })
        .collect::<Result<_, String>>()?;
    if set.len() != arr.len() {
        let values: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
        let repr = values.join(", ");
        return Err(format!(
            "One or more parameter values were invalid: Input collection [{repr}] contains duplicates."
        ));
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
    let set: BTreeSet<Vec<u8>> = arr
        .iter()
        .map(|v| {
            let b64 = v.as_str().ok_or_else(|| EMPTY_ATTRIBUTE_VALUE.to_owned())?;
            decode_base64(b64)
        })
        .collect::<Result<_, _>>()?;
    if set.len() != arr.len() {
        let values: Vec<&str> = arr.iter().filter_map(|v| v.as_str()).collect();
        let repr = values.join(", ");
        // The binary form names the set type, with the service's
        // own missing space before 'of' ("...]of type BS...") --
        // invariant across regions; the S and N set forms do not
        // name a type.
        return Err(format!(
            "One or more parameter values were invalid: Input collection [{repr}]of type BS contains duplicates."
        ));
    }
    Ok(AttributeValue::BS(set))
}

#[cfg(test)]
mod tests {
    use super::*;

    // A zero of 19 or more characters is not read as `0` here: `PutItem`,
    // `UpdateItem` and `TransactWriteItems` refuse it as out of range, also
    // beside a `0` (measured 2026-12-08). The set keeps the spelling, for the
    // operation's number check; `BatchWriteItem` and a PartiQL parameter
    // refuse the set as a duplicate themselves.
    #[test]
    fn a_number_set_keeps_a_long_zero_beside_a_zero() {
        let long = "00000000000000E-131";
        let other = "0".repeat(19);
        for set in [
            serde_json::json!(["0", long]),
            serde_json::json!([long, "0"]),
            serde_json::json!([long, other]),
            serde_json::json!([long]),
            serde_json::json!([long, "1"]),
            serde_json::json!(["0", "1"]),
        ] {
            let len = set.as_array().unwrap().len();
            let value =
                serde_json::from_value::<AttributeValue>(serde_json::json!({ "NS": set })).unwrap();
            let AttributeValue::NS(members) = value else {
                panic!("{set}");
            };
            assert_eq!(members.len(), len, "{set}");
        }
        let err =
            serde_json::from_value::<AttributeValue>(serde_json::json!({ "NS": ["0", "0E0"] }))
                .unwrap_err();
        assert!(err.to_string().contains("contains duplicates"), "{err}");
    }

    #[test]
    fn string_roundtrip() {
        let val = AttributeValue::S("hello".into());
        let json = serde_json::to_string(&val).unwrap();
        assert_eq!(json, r#"{"S":"hello"}"#);
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn number_roundtrip() {
        let val = AttributeValue::N("42".into());
        let json = serde_json::to_string(&val).unwrap();
        assert_eq!(json, r#"{"N":"42"}"#);
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn binary_roundtrip() {
        let val = AttributeValue::B(vec![1, 2, 3]);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn bool_true_roundtrip() {
        let val = AttributeValue::Bool(true);
        let json = serde_json::to_string(&val).unwrap();
        assert_eq!(json, r#"{"BOOL":true}"#);
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn bool_false_roundtrip() {
        let val = AttributeValue::Bool(false);
        let json = serde_json::to_string(&val).unwrap();
        assert_eq!(json, r#"{"BOOL":false}"#);
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn null_roundtrip() {
        let val = AttributeValue::Null;
        let json = serde_json::to_string(&val).unwrap();
        assert_eq!(json, r#"{"NULL":true}"#);
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn list_roundtrip() {
        let val = AttributeValue::L(vec![
            AttributeValue::S("a".into()),
            AttributeValue::N("1".into()),
        ]);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn map_roundtrip() {
        let mut m = BTreeMap::new();
        m.insert("key".into(), AttributeValue::S("value".into()));
        let val = AttributeValue::M(m);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn string_set_roundtrip() {
        let mut set = BTreeSet::new();
        set.insert("a".into());
        set.insert("b".into());
        let val = AttributeValue::SS(set);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn number_set_roundtrip() {
        let mut set = BTreeSet::new();
        set.insert("1".into());
        set.insert("2".into());
        let val = AttributeValue::NS(set);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    /// In the error answer and the answer of an item API, an `NS` is listed in
    /// numeric order, whatever order it was read in, as the service lists the
    /// members of a set that an item API returns (measured 2026-12-15).
    /// Members whose nearest binary64 values are equal keep their exact
    /// order. A member that is not a number goes first. Elsewhere, and after
    /// such an answer, the members keep their text order.
    #[test]
    fn a_number_set_is_written_in_numeric_order() {
        let low = "-12345678901234567890123456789012345679";
        let high = "-12345678901234567890123456789012345678";
        let below = "9999999999999999999999999999999999999.9";
        let above = "10000000000000000000000000000000000001";
        let tenth = "-0.1000000000000000055511151231257827";
        for (read, written) in [
            (
                serde_json::json!(["10", "9", "-1", "1.5", "0", "1e2", "0.001", "-0.5"]),
                serde_json::json!(["-1", "-0.5", "0", "0.001", "1.5", "9", "10", "100"]),
            ),
            (
                serde_json::json!([
                    high, low, above, below, "-0.1", tenth, "-0", "2.5E-3", "-7E1"
                ]),
                serde_json::json!([low, high, "-70", tenth, "-0.1", "0", "0.0025", below, above]),
            ),
            (
                serde_json::json!(["1", "abc", "-1"]),
                serde_json::json!(["abc", "-1", "1"]),
            ),
        ] {
            let value: AttributeValue =
                serde_json::from_value(serde_json::json!({ "NS": read })).unwrap();
            let json = in_answer_order("PutItem", || serde_json::to_value(&value)).unwrap();
            assert_eq!(json, serde_json::json!({ "NS": written }), "{read}");
            let AttributeValue::NS(set) = &value else {
                unreachable!()
            };
            let text_order = serde_json::json!({ "NS": set.iter().collect::<Vec<_>>() });
            let json = serde_json::to_value(&value).unwrap();
            assert_eq!(json, text_order, "{read}");
            let json = in_answer_order("ExecuteStatement", || serde_json::to_value(&value));
            assert_eq!(json.unwrap(), text_order, "{read}");
            // An attribute named `NS` holding an `NS`, and a map whose member
            // `NS` holds an `SS`.
            let strings = serde_json::json!({ "M": { "NS": { "SS": ["10", "9"] } } });
            let mut answer =
                serde_json::json!({ "Responses": { "tbl": [{ "NS": text_order, "m": strings }] } });
            order_answer("BatchGetItem", &mut answer);
            let item = &answer["Responses"]["tbl"][0];
            assert_eq!(item["NS"], serde_json::json!({ "NS": written }), "{read}");
            assert_eq!(item["m"], strings, "{read}");
            let mut answer = serde_json::json!({ "Items": [{ "a": { "L": [text_order] } }] });
            order_answer("ExecuteStatement", &mut answer);
            assert_eq!(answer["Items"][0]["a"]["L"][0], text_order, "{read}");
            let mut answer =
                serde_json::json!({ "SearchResults": [{ "Item": { "a": text_order } }] });
            order_answer("SearchVectors", &mut answer);
            assert_eq!(
                answer["SearchResults"][0]["Item"]["a"]["NS"], written,
                "{read}"
            );
        }
    }

    #[test]
    fn binary_set_roundtrip() {
        let mut set = BTreeSet::new();
        set.insert(vec![1, 2]);
        set.insert(vec![3, 4]);
        let val = AttributeValue::BS(set);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn empty_string_set_rejected() {
        let json = r#"{"SS":[]}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(err.to_string().contains("may not be empty"));
    }

    #[test]
    fn empty_number_set_rejected() {
        let json = r#"{"NS":[]}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(err.to_string().contains("may not be empty"));
    }

    #[test]
    fn empty_binary_set_rejected() {
        let json = r#"{"BS":[]}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(err.to_string().contains("should not be empty"));
    }

    #[test]
    fn null_false_rejected() {
        let json = r#"{"NULL":false}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(
            err.to_string()
                .contains("Null attribute value types must have the value of true")
        );
    }

    #[test]
    fn multiple_type_descriptors_rejected() {
        let json = r#"{"S":"hello","N":"42"}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(err.to_string().contains("more than one datatypes"));
    }

    #[test]
    fn empty_map_rejected() {
        let json = r#"{}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(err.to_string().contains("empty"));
    }

    #[test]
    fn unknown_type_descriptor_rejected() {
        let json = r#"{"X":"hello"}"#;
        let err = serde_json::from_str::<AttributeValue>(json).unwrap_err();
        assert!(err.to_string().contains("unknown"));
    }

    #[test]
    fn invalid_number_accepted_at_deserialization() {
        // Invalid numbers are accepted by the deserializer (stored raw)
        // and rejected later by the validation layer as ValidationException.
        let json = r#"{"N":"abc"}"#;
        let val: AttributeValue = serde_json::from_str(json).unwrap();
        assert_eq!(val, AttributeValue::N("abc".to_owned()));

        let json = r#"{"N":"1E999"}"#;
        let val: AttributeValue = serde_json::from_str(json).unwrap();
        assert_eq!(val, AttributeValue::N("1E999".to_owned()));
    }

    #[test]
    fn invalid_number_in_ns_accepted() {
        let json = r#"{"NS":["1","abc"]}"#;
        let val: AttributeValue = serde_json::from_str(json).unwrap();
        match val {
            AttributeValue::NS(set) => assert!(set.contains("abc")),
            _ => panic!("expected NS"),
        }
    }

    #[test]
    fn nested_map_roundtrip() {
        let mut inner = BTreeMap::new();
        inner.insert("nested".into(), AttributeValue::N("99".into()));
        let mut outer = BTreeMap::new();
        outer.insert("inner".into(), AttributeValue::M(inner));
        let val = AttributeValue::M(outer);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn empty_list_roundtrip() {
        let val = AttributeValue::L(vec![]);
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    #[test]
    fn empty_map_value_roundtrip() {
        let val = AttributeValue::M(BTreeMap::new());
        let json = serde_json::to_string(&val).unwrap();
        let parsed: AttributeValue = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, val);
    }

    // ─── Empty AttributeValue map and multiple-keys (DDB error parity) ─────
    //
    // The AWS Java SDK omits null-valued fields from JSON, so calls like
    // `attrVal.setBOOL(null)` serialize to a literal `{}` AttributeValue.
    // Real DynamoDB rejects these with a `ValidationException` whose
    // message starts with "Supplied AttributeValue is empty". Match that
    // wording so the engine-level error classifier promotes it to
    // `ValidationException` instead of `SerializationException`.

    #[test]
    fn empty_map_rejected_with_ddb_message() {
        let err = serde_json::from_str::<AttributeValue>("{}").unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Supplied AttributeValue is empty"),
            "expected DDB EMPTY_ATTRIBUTE_VALUE wording, got: {msg}"
        );
        assert!(
            msg.contains("must contain exactly one of the supported datatypes"),
            "expected DDB suffix, got: {msg}"
        );
    }

    #[test]
    fn multi_key_rejected_with_ddb_message() {
        let err = serde_json::from_str::<AttributeValue>(r#"{"S":"a","N":"1"}"#).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Supplied AttributeValue has more than one datatypes set"),
            "expected DDB MULTI_ATTRIBUTE_VALUE wording, got: {msg}"
        );
        assert!(
            msg.contains("must contain exactly one of the supported datatypes"),
            "expected DDB suffix, got: {msg}"
        );
    }

    #[test]
    fn ss_with_null_element_rejected_with_ddb_message() {
        // Real DynamoDB returns INVALID_PARAMETER_VALUE with a SS-specific
        // suffix (note the "An string set" wording is preserved from the
        // upstream service — it's grammatically awkward but verbatim).
        let err = serde_json::from_str::<AttributeValue>(r#"{"SS":["a",null]}"#).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("One or more parameter values were invalid"),
            "expected INVALID_PARAMETER_VALUE wording, got: {msg}"
        );
        assert!(
            msg.contains("An string set may not have a null string as a member"),
            "expected SS-specific suffix, got: {msg}"
        );
    }

    #[test]
    fn ns_with_null_element_rejected_with_ddb_message() {
        let err = serde_json::from_str::<AttributeValue>(r#"{"NS":["1",null]}"#).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Supplied AttributeValue is empty"),
            "expected DDB EMPTY_ATTRIBUTE_VALUE wording for null NS element, got: {msg}"
        );
    }

    #[test]
    fn bs_with_null_element_rejected_with_ddb_message() {
        let err = serde_json::from_str::<AttributeValue>(r#"{"BS":["QQ==",null]}"#).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Supplied AttributeValue is empty"),
            "expected DDB EMPTY_ATTRIBUTE_VALUE wording for null BS element, got: {msg}"
        );
    }

    #[test]
    fn empty_map_inside_list_rejected_with_ddb_message() {
        // Common path: PutItem with a List whose element is `attrVal.setBOOL(null)`.
        let err = serde_json::from_str::<AttributeValue>(r#"{"L":[{}]}"#).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Supplied AttributeValue is empty"),
            "expected DDB EMPTY_ATTRIBUTE_VALUE wording for empty inside L, got: {msg}"
        );
    }

    /// The text of an error inside an `L` or `M` is what
    /// `serde_json::from_value` gave when each level re-deserialized a clone
    /// of its subtree; the levels now consume the value instead, and these
    /// strings (the API's error text) did not change. Checked from text and
    /// from a `serde_json::Value`, the engine's path.
    #[test]
    fn nested_error_text_is_unchanged() {
        const EXPECTING: &str =
            "expected a DynamoDB AttributeValue map with exactly one type descriptor";
        let cases = [
            (
                r#"{"L":["x"]}"#,
                format!("invalid type: string \"x\", {EXPECTING}"),
                " at line 1 column 11",
            ),
            (
                r#"{"L":[{"L":[{"Q":1}]}]}"#,
                "unknown AttributeValue type descriptor: Q".to_owned(),
                " at line 1 column 23",
            ),
            (
                r#"{"M":{"k":{"S":1}}}"#,
                "S value must be a string".to_owned(),
                " at line 1 column 19",
            ),
            (
                r#"{"M":{"k":{"S":"a","N":"1"}}}"#,
                MULTI_ATTRIBUTE_VALUE.to_owned(),
                " at line 1 column 29",
            ),
            (
                r#"{"L":[{"L":[{}]}]}"#,
                EMPTY_ATTRIBUTE_VALUE.to_owned(),
                " at line 1 column 18",
            ),
            (
                r#"{"M":{"a":{"L":[null]}}}"#,
                format!("invalid type: null, {EXPECTING}"),
                " at line 1 column 24",
            ),
        ];
        for (json, message, position) in cases {
            let from_text = serde_json::from_str::<AttributeValue>(json).unwrap_err();
            assert_eq!(
                from_text.to_string(),
                format!("{message}{position}"),
                "{json}"
            );
            let value: serde_json::Value = serde_json::from_str(json).unwrap();
            let from_value = serde_json::from_value::<AttributeValue>(value).unwrap_err();
            assert_eq!(from_value.to_string(), message, "{json}");
        }
        // A message ending in ` at line 0 column 0` loses one such suffix
        // per nesting level, as `serde_json::Error::custom` parses it out at
        // each level; a nonzero position is kept. The texts are those the
        // per-level `from_value` deserializer produced.
        let at0 = " at line 0 column 0";
        let unknown = "unknown AttributeValue type descriptor: X";
        let cases = [
            (
                format!(r#"{{"M":{{"k":{{"X{at0}{at0}":1}}}}}}"#),
                unknown.to_owned(),
                " at line 1 column 57",
            ),
            (
                format!(r#"{{"L":[{{"X{at0}{at0}":1}}]}}"#),
                unknown.to_owned(),
                " at line 1 column 53",
            ),
            (
                format!(r#"{{"L":[{{"M":{{"k":{{"X{at0}{at0}{at0}":1}}}}}}]}}"#),
                unknown.to_owned(),
                " at line 1 column 84",
            ),
            (
                format!(r#"{{"M":{{"k":{{"X{at0}":1}}}}}}"#),
                unknown.to_owned(),
                " at line 1 column 38",
            ),
            (
                format!(r#"{{"X{at0}{at0}":1}}"#),
                format!("{unknown}{at0}"),
                " at line 1 column 45",
            ),
            // One suffix more than the levels strip: the nested level and
            // the outer one take one each, and the third stays in the text.
            (
                format!(r#"{{"L":[{{"X{at0}{at0}{at0}":1}}]}}"#),
                format!("{unknown}{at0}"),
                " at line 1 column 72",
            ),
            (
                r#"{"M":{"k":{"X at line 3 column 4":1}}}"#.to_owned(),
                format!("{unknown} at line 3 column 4"),
                "",
            ),
        ];
        for (json, message, position) in cases {
            let from_text = serde_json::from_str::<AttributeValue>(&json).unwrap_err();
            assert_eq!(
                from_text.to_string(),
                format!("{message}{position}"),
                "{json}"
            );
            let value: serde_json::Value = serde_json::from_str(&json).unwrap();
            let from_value = serde_json::from_value::<AttributeValue>(value).unwrap_err();
            assert_eq!(from_value.to_string(), message, "{json}");
        }
    }

    #[test]
    fn empty_map_inside_map_rejected_with_ddb_message() {
        // Common path: PutItem with a Map whose value is `attrVal.setM(null)`.
        let err = serde_json::from_str::<AttributeValue>(r#"{"M":{"k":{}}}"#).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("Supplied AttributeValue is empty"),
            "expected DDB EMPTY_ATTRIBUTE_VALUE wording for empty inside M, got: {msg}"
        );
    }

    /// The service's answer to each `B` value (measured 2026-11-20,
    /// 2026-11-21 for the values with their padding left out or cut short,
    /// and 2026-11-25 for `//==` and `++==`): the decoded bytes, or the text
    /// of the refusal, empty for no message. A `BS` member, and a value
    /// inside an `M` or an `L`, get the same text.
    #[test]
    fn a_value_that_is_not_base64_gets_the_service_text() {
        let short = || Err("Buffer is too short for base64 encoding".to_owned());
        let length = |n: usize| {
            Err(format!(
                "Base64 encoded length is expected a multiple of 4 bytes but found: {n}"
            ))
        };
        let last = || Err("Invalid last non-pad Base64 character dectected".to_owned());
        let none = || Err(String::new());
        let rows: [(&str, Result<&str, String>); 56] = [
            ("YWJj", Ok("abc")),
            ("YQ==", Ok("a")),
            ("YWE=", Ok("aa")),
            ("AA==", Ok("\0")),
            ("AAA=", Ok("\0\0")),
            ("YQ", Ok("a")),
            ("YQ=", Ok("a")),
            ("YWJjZA", Ok("abcd")),
            ("YWJjZA=", Ok("abcd")),
            ("YWI", Ok("ab")),
            ("a", short()),
            ("Y", short()),
            ("!", short()),
            ("=", short()),
            ("!!", length(2)),
            ("YR", length(2)),
            ("Y=", length(2)),
            ("!=", length(2)),
            ("\u{e9}", length(2)),
            ("===", length(3)),
            ("A==", length(3)),
            ("YR=", length(3)),
            ("YWJ", length(3)),
            ("YQ==\n", length(5)),
            ("Y Q==", length(5)),
            ("abcde", length(5)),
            ("YWJjZ", length(5)),
            ("YQ===", length(5)),
            ("=====", length(5)),
            ("YQ==YQ", length(6)),
            ("======", length(6)),
            ("Y===", last()),
            ("YR==", last()),
            ("YWF=", last()),
            ("YWJjYR==", last()),
            ("YWJj====", last()),
            ("====", last()),
            ("A===", last()),
            ("AB==", last()),
            ("AAB=", last()),
            ("//==", last()),
            ("++==", last()),
            ("==", none()),
            ("!!!!", none()),
            ("!!==", none()),
            ("YQ!=", none()),
            ("YQ=A", none()),
            ("YWJ!", none()),
            ("YW!j", none()),
            ("!WJj", none()),
            ("-_-_", none()),
            ("YQ==YQ==", none()),
            ("YWJjYWJj!!!!", none()),
            ("\u{e9}\u{e9}", none()),
            ("\u{1f600}", none()),
            ("YQ\u{e9}", none()),
        ];
        for (text, want) in rows {
            let want = want.map(|bytes| bytes.as_bytes().to_vec());
            assert_eq!(decode_base64(text), want, "{text:?}");
            for json in [
                serde_json::json!({"B": text}),
                serde_json::json!({"BS": [text]}),
                serde_json::json!({"M": {"x": {"B": text}}}),
                serde_json::json!({"L": [{"B": text}]}),
            ] {
                let got = serde_json::from_value::<AttributeValue>(json.clone());
                assert_eq!(
                    got.err().map(|e| e.to_string()),
                    want.clone().err(),
                    "{json}"
                );
            }
        }
        let set = serde_json::json!({"BS": ["YQ==", "!!!!"]});
        let got = serde_json::from_value::<AttributeValue>(set);
        assert_eq!(got.err().map(|e| e.to_string()), Some(String::new()));
    }
}
