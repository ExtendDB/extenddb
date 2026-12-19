// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The parse of a request body that also finds a member name repeated in an
//! attribute value or in a map of the item operations.
//!
//! `serde_json` keeps the last of two members with one name, so a parsed body
//! no longer shows the repeat. The service refuses one with HTTP 400
//! `SerializationException` `Duplicate key found in payload` (measured
//! 2026-12-17, us-east-1, each body sent twice) in these places:
//!
//! - an attribute value that names a type descriptor twice, `{"S":"a","S":"b"}`,
//!   at any depth inside `L` and `M`;
//! - a map of attribute values: `Item`, `Key`, `ExclusiveStartKey`,
//!   `ExpressionAttributeValues`, the `Item` or `Key` of a batch write or
//!   transaction item;
//! - the maps `ExpressionAttributeNames`, `Expected`, `AttributeUpdates`,
//!   `KeyConditions`, `QueryFilter`, `ScanFilter` and `RequestItems`;
//! - an `M` value inside the `Parameters` of `ExecuteStatement`,
//!   `BatchExecuteStatement` and `ExecuteTransaction`.
//!
//! It accepts the repeat, and keeps the last value, in these places: an `M`
//! value anywhere else (`PutItem` stores `{"M":{"k":{"S":"second"}}}` for
//! `{"M":{"k":{"S":"first"},"k":{"S":"second"}}}`), each element of the
//! `Keys` of `BatchGetItem` (`{"pk":{"S":"zz"},"pk":{"S":"a01"},...}` reads
//! the item of `a01`), a member it does not know (a top-level `Foo`, an
//! attribute value's `Zz`) and anything inside one. Those stay as
//! `serde_json` reads them. A repeated member of a request structure, such as
//! two `TableName` members, is not checked here.
//!
//! Known difference: the service refuses an `M` repeat, and a repeat in a
//! `Keys` element, also when an attribute value anywhere in the body is
//! malformed: an empty value `{}`, a value with two types or with an unknown
//! member, or a `null`, whether it is the repeated value, another value of
//! the map, a sibling attribute or an unused `ExpressionAttributeValues`
//! entry. A malformed number does not do it. Here such a body answers as
//! before the check: the last value is kept, and the body answers the error
//! the malformed value answered before, or runs when the malformed value was
//! the one dropped.
//!
//! The service checks the repeat after authentication (unsigned, each body
//! above is a `MissingAuthenticationTokenException`) and ahead of the
//! request's `ValidationException`s, wherever each fault is in the body: a
//! table name that is too long or missing, an empty attribute value, a number
//! that does not parse, an expression with a syntax error. A JSON syntax fault
//! anywhere in the body answers first. A member of the wrong JSON type written
//! before the repeat also answers first on the service (`NUMBER_VALUE cannot
//! be converted to String`). Here the repeat answers first, because the
//! member types are read after the parse.
//!
//! The check runs while the body is parsed into the same [`Value`] that
//! `Value::deserialize` builds: a repeat is the `Some` that `Map::insert`
//! returns, so it adds no pass over the body and no copy of it.

use std::cell::Cell;

use serde::Deserialize;
use serde::de::{DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};

use extenddb_core::error::DynamoDbError;

use crate::request_parse::{
    MAX_REQUEST_JSON_DEPTH, parse_request_value, read_json, serialization_refusal,
};

/// Parse the body of an `operation` request whose
/// [`crate::request_parse::nesting_depth`] is `depth`, as
/// [`crate::request_parse::parse_request_value`] does, and refuse it with the
/// service's `SerializationException` when a member name repeats where the
/// operation's [`Shape`] refuses it. A body that does not parse answers the
/// parse's refusal, whatever it repeats.
pub(crate) fn parse_checked(
    operation: &str,
    body: &[u8],
    depth: usize,
) -> Result<Value, DynamoDbError> {
    let shape = request_shape(operation);
    if matches!(shape, Shape::Any) {
        return parse_request_value(body, depth);
    }
    if depth > MAX_REQUEST_JSON_DEPTH {
        return Err(serialization_refusal());
    }
    let (value, repeated) = read_json(body, |body| {
        let repeated = Cell::new(false);
        let mut de = serde_json::Deserializer::from_slice(body);
        de.disable_recursion_limit();
        let value = Checked {
            shape,
            repeated: &repeated,
        }
        .deserialize(&mut de)?;
        de.end()?;
        Ok((value, repeated.get()))
    })?;
    if repeated {
        return Err(DynamoDbError::SerializationException(
            DUPLICATE_KEY_MESSAGE.to_owned(),
        ));
    }
    Ok(value)
}

/// The message of the service's refusal of a repeated member name.
pub(crate) const DUPLICATE_KEY_MESSAGE: &str = "Duplicate key found in payload";

/// Where a JSON value sits in a request, for the repeat check.
enum Shape {
    /// Not checked: read as `Value::deserialize` reads it.
    Any,
    /// A structure: the members listed are checked with their shape, and any
    /// other member is not checked. A repeated member name of the structure
    /// itself is not checked.
    Struct(&'static [(&'static str, Shape)]),
    /// A map whose values all have one shape. A repeated key is refused.
    Map(&'static Shape),
    /// A map whose values all have one shape, where the last of two values
    /// with one key is kept, as `serde_json` keeps it.
    LastWinsMap(&'static Shape),
    /// A list whose elements all have one shape.
    List(&'static Shape),
    /// An attribute value. A repeated type descriptor is refused. A repeated
    /// key of its `M` map is refused only when `strict` (the parameters of a
    /// PartiQL statement).
    AttributeValue { strict: bool },
}

const AV: Shape = Shape::AttributeValue { strict: false };
const PARAMETER: Shape = Shape::AttributeValue { strict: true };
const ITEM: Shape = Shape::Map(&AV);
const NAMES: Shape = Shape::Map(&Shape::Any);
const AV_LIST: Shape = Shape::List(&AV);
const EXPECTED: Shape = Shape::Map(&Shape::Struct(&[
    ("Value", AV),
    ("AttributeValueList", AV_LIST),
]));
const CONDITIONS: Shape = Shape::Map(&Shape::Struct(&[("AttributeValueList", AV_LIST)]));
const UPDATES: Shape = Shape::Map(&Shape::Struct(&[("Value", AV)]));
const PARAMETERS: Shape = Shape::List(&PARAMETER);
const KEY_AND_EXPRESSIONS: Shape = Shape::Struct(&[
    ("Key", ITEM),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);
const ITEM_AND_EXPRESSIONS: Shape = Shape::Struct(&[
    ("Item", ITEM),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);

const PUT_ITEM: Shape = Shape::Struct(&[
    ("Item", ITEM),
    ("Expected", EXPECTED),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);
const GET_ITEM: Shape = Shape::Struct(&[("Key", ITEM), ("ExpressionAttributeNames", NAMES)]);
const UPDATE_ITEM: Shape = Shape::Struct(&[
    ("Key", ITEM),
    ("AttributeUpdates", UPDATES),
    ("Expected", EXPECTED),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);
const DELETE_ITEM: Shape = Shape::Struct(&[
    ("Key", ITEM),
    ("Expected", EXPECTED),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);
const QUERY: Shape = Shape::Struct(&[
    ("KeyConditions", CONDITIONS),
    ("QueryFilter", CONDITIONS),
    ("ExclusiveStartKey", ITEM),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);
const SCAN: Shape = Shape::Struct(&[
    ("ScanFilter", CONDITIONS),
    ("ExclusiveStartKey", ITEM),
    ("ExpressionAttributeNames", NAMES),
    ("ExpressionAttributeValues", ITEM),
]);
const BATCH_GET_ITEM: Shape = Shape::Struct(&[(
    "RequestItems",
    Shape::Map(&Shape::Struct(&[
        ("Keys", Shape::List(&AV_MAP)),
        ("ExpressionAttributeNames", NAMES),
    ])),
)]);
const BATCH_WRITE_ITEM: Shape = Shape::Struct(&[(
    "RequestItems",
    Shape::Map(&Shape::List(&Shape::Struct(&[
        ("PutRequest", Shape::Struct(&[("Item", ITEM)])),
        ("DeleteRequest", Shape::Struct(&[("Key", ITEM)])),
    ]))),
)]);
const TRANSACT_WRITE_ITEMS: Shape = Shape::Struct(&[(
    "TransactItems",
    Shape::List(&Shape::Struct(&[
        ("ConditionCheck", KEY_AND_EXPRESSIONS),
        ("Put", ITEM_AND_EXPRESSIONS),
        ("Delete", KEY_AND_EXPRESSIONS),
        ("Update", KEY_AND_EXPRESSIONS),
    ])),
)]);
const TRANSACT_GET_ITEMS: Shape = Shape::Struct(&[(
    "TransactItems",
    Shape::List(&Shape::Struct(&[(
        "Get",
        Shape::Struct(&[("Key", ITEM), ("ExpressionAttributeNames", NAMES)]),
    )])),
)]);
const EXECUTE_STATEMENT: Shape = Shape::Struct(&[("Parameters", PARAMETERS)]);
const BATCH_EXECUTE_STATEMENT: Shape = Shape::Struct(&[(
    "Statements",
    Shape::List(&Shape::Struct(&[("Parameters", PARAMETERS)])),
)]);
const EXECUTE_TRANSACTION: Shape = Shape::Struct(&[(
    "TransactStatements",
    Shape::List(&Shape::Struct(&[("Parameters", PARAMETERS)])),
)]);

/// The shape of the body of `operation`: [`Shape::Any`] for an operation
/// that takes no attribute value.
fn request_shape(operation: &str) -> &'static Shape {
    match operation {
        "PutItem" => &PUT_ITEM,
        "GetItem" => &GET_ITEM,
        "UpdateItem" => &UPDATE_ITEM,
        "DeleteItem" => &DELETE_ITEM,
        "Query" => &QUERY,
        "Scan" => &SCAN,
        "BatchGetItem" => &BATCH_GET_ITEM,
        "BatchWriteItem" => &BATCH_WRITE_ITEM,
        "TransactWriteItems" => &TRANSACT_WRITE_ITEMS,
        "TransactGetItems" => &TRANSACT_GET_ITEMS,
        "ExecuteStatement" => &EXECUTE_STATEMENT,
        "BatchExecuteStatement" => &BATCH_EXECUTE_STATEMENT,
        "ExecuteTransaction" => &EXECUTE_TRANSACTION,
        _ => &Shape::Any,
    }
}

impl Shape {
    /// The shape of the value of member `key` of a value of this shape.
    fn member(&'static self, key: &str) -> &'static Shape {
        match self {
            Shape::Any | Shape::List(_) => &Shape::Any,
            Shape::Struct(members) => members
                .iter()
                .find(|(name, _)| *name == key)
                .map_or(&Shape::Any, |(_, shape)| shape),
            Shape::Map(value) | Shape::LastWinsMap(value) => value,
            Shape::AttributeValue { strict } => match (key, strict) {
                ("M", false) => &AV_MAP,
                ("M", true) => &PARAMETER_MAP,
                ("L", false) => &AV_LIST,
                ("L", true) => &PARAMETERS,
                _ => &Shape::Any,
            },
        }
    }

    /// Whether a second member named `key` in a value of this shape is
    /// refused.
    fn refuses_repeated(&self, key: &str) -> bool {
        match self {
            Shape::Map(_) => true,
            Shape::AttributeValue { .. } => matches!(
                key,
                "S" | "N" | "B" | "SS" | "NS" | "BS" | "M" | "L" | "NULL" | "BOOL"
            ),
            Shape::Any | Shape::Struct(_) | Shape::List(_) | Shape::LastWinsMap(_) => false,
        }
    }
}

/// The `M` map of an attribute value outside PartiQL parameters, and a
/// `Keys` element of `BatchGetItem`: the service keeps the last of two keys
/// with one name, as `serde_json` does. Its values are checked.
const AV_MAP: Shape = Shape::LastWinsMap(&AV);
/// The `M` map of an attribute value inside PartiQL parameters.
const PARAMETER_MAP: Shape = Shape::Map(&PARAMETER);

/// Read one JSON value of `shape` into the [`Value`] `Value::deserialize`
/// builds, and set `repeated` when a member name the shape refuses repeats.
struct Checked<'a> {
    shape: &'static Shape,
    repeated: &'a Cell<bool>,
}

impl<'de> DeserializeSeed<'de> for Checked<'_> {
    type Value = Value;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        if matches!(self.shape, Shape::Any) {
            return Value::deserialize(deserializer);
        }
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Checked<'_> {
    type Value = Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(Value::Number(v.into()))
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(Number::from_f64(v).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Value, E> {
        Ok(Value::String(v))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let element = match self.shape {
            Shape::List(element) => element,
            _ => &Shape::Any,
        };
        let mut values = Vec::new();
        while let Some(value) = seq.next_element_seed(Checked {
            shape: element,
            repeated: self.repeated,
        })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let Some(first) = map.next_key::<String>()? else {
            return Ok(Value::Object(Map::new()));
        };
        // `Value::deserialize` reads an object whose first key is serde_json's
        // raw value key as the JSON text of its string value (see
        // `request_parse::RAW_VALUE_KEY`), with a fresh deserializer and its
        // default recursion limit. This reads that text the same way, with
        // this value's shape, so a repeat inside it is checked too. The
        // `arbitrary_precision` feature, which no crate of the workspace turns
        // on, would add a number key here that `Value::deserialize` reads as a
        // number. This visitor has no branch for it; the tree equality tests
        // of `request_duplicates_tests` fail if a dependency turns it on.
        if first == crate::request_parse::RAW_VALUE_KEY {
            let text: String = map.next_value()?;
            let read = || {
                let mut de = serde_json::Deserializer::from_str(&text);
                let value = Checked {
                    shape: self.shape,
                    repeated: self.repeated,
                }
                .deserialize(&mut de)?;
                de.end()?;
                Ok::<Value, serde_json::Error>(value)
            };
            return read().map_err(serde::de::Error::custom);
        }
        let mut values = Map::new();
        let mut key = first;
        loop {
            let value = map.next_value_seed(Checked {
                shape: self.shape.member(&key),
                repeated: self.repeated,
            })?;
            let refuses = self.shape.refuses_repeated(&key);
            if values.insert(key, value).is_some() && refuses {
                self.repeated.set(true);
            }
            match map.next_key::<String>()? {
                Some(next) => key = next,
                None => return Ok(Value::Object(values)),
            }
        }
    }
}
