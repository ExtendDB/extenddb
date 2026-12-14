// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Custom serde deserializers for `DynamoDB` input validation.
//!
//! Validate `ExpressionAttributeNames` / `ExpressionAttributeValues` map entries
//! at deserialization time, before expression parsing, matching Amazon
//! `DynamoDB`'s order: non-empty map, well-formed placeholder keys
//! (`<prefix>[A-Za-z0-9_]+`, <=255 bytes incl. prefix), non-empty mapped value.

use std::collections::HashMap;

use serde::de::{self, Deserialize, Deserializer};
use serde_json::Value;

use crate::error::INVALID_START_KEY;
use crate::types::{AttributeValue, EMPTY_ATTRIBUTE_VALUE, Item, MULTI_ATTRIBUTE_VALUE};

/// Maximum placeholder key length in bytes, including the `#` / `:` prefix.
const MAX_PLACEHOLDER_KEY_BYTES: usize = 255;

/// A placeholder identifier (the text after the `#` / `:`) is one or more of
/// `[A-Za-z0-9_]`.
pub(crate) fn is_placeholder_ident(rest: &str) -> bool {
    !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Validate one placeholder key. Length is checked before syntax.
///
/// `include_size_in_too_long`: the Names too-long message appends
/// `; size of key: N`, the Values one does not (Amazon `DynamoDB` quirk).
pub(crate) fn validate_placeholder_key(
    key: &str,
    prefix: char,
    field_name: &str,
    include_size_in_too_long: bool,
) -> Result<(), String> {
    if key.len() > MAX_PLACEHOLDER_KEY_BYTES {
        let mut msg = format!(
            "{field_name} contains invalid key: The expression attribute map \
             contains a key that is too long;"
        );
        if include_size_in_too_long {
            use std::fmt::Write as _;
            let _ = write!(msg, " size of key: {}", key.len());
        }
        return Err(msg);
    }
    if !key.strip_prefix(prefix).is_some_and(is_placeholder_ident) {
        return Err(format!(
            "{field_name} contains invalid key: Syntax error; key: \"{key}\""
        ));
    }
    Ok(())
}

/// Deserialize a placeholder map, sharing the structure check (non-empty map,
/// well-formed keys). The caller supplies the per-type value check and
/// conversion. Values arrive as raw `serde_json::Value` so a value error can
/// name its key (serde errors do not carry the failing key).
fn deserialize_placeholder_map<'de, D, T>(
    deserializer: D,
    prefix: char,
    field_name: &str,
    include_size_in_too_long: bool,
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
    let mut out = HashMap::with_capacity(raw.len());
    for (key, value) in raw {
        validate_placeholder_key(&key, prefix, field_name, include_size_in_too_long)
            .map_err(de::Error::custom)?;
        check_value(&key, &value).map_err(de::Error::custom)?;
        let converted = convert(value).map_err(de::Error::custom)?;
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
        true,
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
        false,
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
    let mut out = Item::new();
    for (name, value) in raw {
        let av = start_key_value(value).map_err(de::Error::custom)?;
        out.insert(name, av);
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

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
    fn values_key_too_long_omits_size() {
        let key = format!(":{}", "a".repeat(255)); // 256 bytes including ':'
        let json = format!(r#"{{"values":{{"{key}":{{"S":"x"}}}}}}"#);
        let msg = values_err(&json);
        assert!(msg.contains("contains a key that is too long;"), "{msg}");
        // Quirk: the values variant omits "; size of key: N".
        assert!(!msg.contains("size of key"), "{msg}");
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
}
