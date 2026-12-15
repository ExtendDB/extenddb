// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! JSON read into a [`Value`] with every object key an ordinary member.
//!
//! `serde_json`'s `raw_value` feature is on in every build of the server,
//! because `axum`, `sqlx` and the server crate name it, and features are
//! unified across the build. With it, `Value`'s own `Deserialize` reads an
//! object whose first key is `$serde_json::private::RawValue` as the JSON text
//! its value holds: `{"$serde_json::private::RawValue":"{\"Limit\":0}"}` is
//! read as `{"Limit":0}`, and a value that is not a string is a fault. This
//! holds for `serde_json::from_slice::<Value>`, for `serde_json::from_value`
//! into any type that holds a `Value` or a `Map`, and for a `Value` read from
//! a PostgreSQL `jsonb` column.
//!
//! Amazon DynamoDB reads the key as an ordinary member (measured 2026-12-13,
//! us-east-1, signed, twice each): `{"$serde_json::private::RawValue":"x"}`
//! and `{"$serde_json::private::RawValue":"{\"Limit\":0}"}` are a ListTables
//! that lists every table, an item attribute or a map member of that name is
//! stored and returned, and `{"Limit":{"$serde_json::private::RawValue":"0"}}`
//! is the `SerializationException` of a map where a number is expected.
//!
//! [`PlainValue`] reads a value as `Value` does in every other respect (the
//! same visitor calls, the same number rules, a later duplicate key replacing
//! the earlier one in place), and reads every key, the first included, as a
//! string. Anything that reads request or item JSON into a `Value` reads it
//! through this module.

use std::fmt;

use serde::de::{Deserialize, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

/// A [`Value`] read with every object key an ordinary member.
#[derive(Debug, Clone, PartialEq)]
pub struct PlainValue(pub Value);

impl PlainValue {
    /// The value read.
    #[must_use]
    pub fn into_inner(self) -> Value {
        self.0
    }
}

impl<'de> Deserialize<'de> for PlainValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(PlainVisitor).map(PlainValue)
    }
}

/// A seed that reads one [`Value`] as [`PlainValue`] does.
#[derive(Clone, Copy, Debug, Default)]
pub struct PlainSeed;

impl<'de> DeserializeSeed<'de> for PlainSeed {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(PlainVisitor)
    }
}

/// The visitor of `serde_json`'s `Value`, without its rule for the first key.
struct PlainVisitor;

impl<'de> Visitor<'de> for PlainVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_i128<E: serde::de::Error>(self, value: i128) -> Result<Value, E> {
        Number::deserialize(serde::de::value::I128Deserializer::new(value)).map(Value::Number)
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_u128<E: serde::de::Error>(self, value: u128) -> Result<Value, E> {
        Number::deserialize(serde::de::value::U128Deserializer::new(value)).map(Value::Number)
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(Number::from_f64(value).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        PlainSeed.deserialize(deserializer)
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut elements = Vec::new();
        while let Some(element) = seq.next_element_seed(PlainSeed)? {
            elements.push(element);
        }
        Ok(Value::Array(elements))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut members = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value_seed(PlainSeed)?;
            members.insert(key, value);
        }
        Ok(Value::Object(members))
    }
}

/// `serde_json::from_slice::<Value>`, with every key an ordinary member.
///
/// # Errors
///
/// The error `serde_json::from_slice::<Value>` gives for the same bytes.
pub fn from_slice(bytes: &[u8]) -> serde_json::Result<Value> {
    serde_json::from_slice::<PlainValue>(bytes).map(PlainValue::into_inner)
}

/// `serde_json::from_str::<Value>`, with every key an ordinary member.
///
/// # Errors
///
/// The error `serde_json::from_str::<Value>` gives for the same text.
pub fn from_str(text: &str) -> serde_json::Result<Value> {
    serde_json::from_str::<PlainValue>(text).map(PlainValue::into_inner)
}

/// Read a [`Value`] with every key an ordinary member, for
/// `#[serde(deserialize_with = "...")]`.
///
/// # Errors
///
/// The deserializer's error.
pub fn value<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Value, D::Error> {
    PlainSeed.deserialize(deserializer)
}

/// Read an optional [`Value`] as `Option<Value>` does, with every key an
/// ordinary member, for `#[serde(default, deserialize_with = "...")]`.
///
/// # Errors
///
/// The deserializer's error.
pub fn option<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Option::<PlainValue>::deserialize(deserializer).map(|v| v.map(PlainValue::into_inner))
}

/// Read an optional JSON object as `Option<Map<String, Value>>` does, with
/// every key an ordinary member.
///
/// # Errors
///
/// The deserializer's error, and the type error `Map`'s own `Deserialize`
/// gives for a value that is not an object.
pub fn option_object<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Map<String, Value>>, D::Error> {
    Option::<PlainObject>::deserialize(deserializer).map(|v| v.map(|o| o.0))
}

/// Read an optional list of JSON objects as `Option<Vec<Map<String, Value>>>`
/// does, with every key an ordinary member.
///
/// # Errors
///
/// The deserializer's error, and the type errors `Vec` and `Map` give for a
/// value that is not a list or a member that is not an object.
pub fn option_objects<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<Map<String, Value>>>, D::Error> {
    Option::<Vec<PlainObject>>::deserialize(deserializer)
        .map(|v| v.map(|list| list.into_iter().map(|o| o.0).collect()))
}

/// A JSON object read as `Map<String, Value>` does, with every key an
/// ordinary member.
struct PlainObject(Map<String, Value>);

impl<'de> Deserialize<'de> for PlainObject {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(ObjectVisitor).map(PlainObject)
    }
}

/// The visitor of `serde_json`'s `Map`, reading each value as [`PlainValue`].
struct ObjectVisitor;

impl<'de> Visitor<'de> for ObjectVisitor {
    type Value = Map<String, Value>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a map")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Map::new())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut members = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value_seed(PlainSeed)?;
            members.insert(key, value);
        }
        Ok(members)
    }
}

#[cfg(test)]
#[path = "plain_json_tests.rs"]
mod tests;
