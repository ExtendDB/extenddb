// SPDX-License-Identifier: Apache-2.0

//! `ExpressionAttributeValues` entries the service cannot read as one type: a
//! null, no type descriptor it knows, more than one, one it does not know
//! beside one it does, or one with a null payload, in the value or in any
//! value an `L` or `M` holds. A `Query` or `Scan` with such an entry takes its
//! own order of checks (see [`unreadable_value_checks`]), and the shape fault check reads
//! the entry with those parts replaced (see [`readable_for_shape_check`]). A
//! null name in `ExpressionAttributeNames` takes the same order: the service
//! reads it as an empty name and reports it last (see [`empty_name_fault`]).

use std::borrow::Cow;
use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionKind;
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::{AttributeValue, QueryInput, saturated_int32};
use serde_json::{Map, Value};

use super::{
    RETURN_CONSUMED_CAPACITY, SELECT, TYPE_DESCRIPTORS, first_fault, sorted_entries,
    validate_name_keys, validate_names,
};

/// Whether the service cannot read `value` as exactly one AttributeValue type:
/// a null, no type descriptor it knows, more than one, one it does not know
/// beside one it does, or one with a null payload, in the value or in any
/// value an `L` or `M` holds (measured 2026-11-19: `{"S": null}` beside a
/// `Limit` of 0 answers `Value '0' at 'limit'`, as `{"X": "1"}` does). A value
/// of another JSON type is a shape fault instead.
pub(crate) fn unreadable(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Object(map) => {
            let mut known = map
                .iter()
                .filter(|(key, _)| TYPE_DESCRIPTORS.contains(&key.as_str()));
            match (known.next(), known.next()) {
                (Some((key, inner)), None) => {
                    map.len() > 1
                        || inner.is_null()
                        || match (key.as_str(), inner) {
                            ("L", Value::Array(items)) => items.iter().any(unreadable),
                            ("M", Value::Object(members)) => members.values().any(unreadable),
                            _ => false,
                        }
                }
                _ => true,
            }
        }
        _ => false,
    }
}

/// `body` for the shape fault check. When its `ExpressionAttributeValues`
/// holds a value the service cannot read as one type, each part the service
/// cannot read is replaced (see [`make_readable`]) and the rest of the value
/// stays, so the deserializer still reports a JSON-type fault in it. Measured
/// 2026-11-11: `{"L": [null, "x"]}`, `{"L": [{"X": "1"}, {"N": 5}]}` and
/// `{"L": [null, {"B": "!!"}]}`, and `{"S": 5, "X": "1"}` and `{"S": 5, "N":
/// "1"}` beside a `Limit` of 0, all answer `SerializationException`.
pub(crate) fn readable_for_shape_check(body: &Value) -> Cow<'_, Value> {
    match body
        .get("ExpressionAttributeValues")
        .and_then(Value::as_object)
    {
        Some(values) if values.values().any(unreadable) => {
            let mut body = body.clone();
            if let Some(Value::Object(values)) = body.get_mut("ExpressionAttributeValues") {
                values.values_mut().for_each(make_readable);
            }
            Cow::Owned(body)
        }
        _ => Cow::Borrowed(body),
    }
}

/// Replace each part of `value` the service cannot read as one type, in the
/// value and in the values an `L` or `M` holds. A null, or an object with no
/// type descriptor the service knows, becomes `{"NULL": true}`. An unknown
/// descriptor beside a known one, and a known one with a null payload, are
/// dropped. An object with several known descriptors becomes an `L` of one
/// value per descriptor, so the deserializer still reads each payload
/// (measured 2026-11-11: `{"L": [{"S": "a", "N": "1"}, "x"]}` and `{"S": "a",
/// "N": 1}` answer `SerializationException`). A
/// value of another JSON type is left for the deserializer to report.
pub(crate) fn make_readable(value: &mut Value) {
    let replacement = match value {
        Value::Null => Some(null_value()),
        Value::Object(map) => {
            map.retain(|key, payload| {
                TYPE_DESCRIPTORS.contains(&key.as_str()) && !payload.is_null()
            });
            if map.len() > 1 {
                let mut parts: Vec<Value> = std::mem::take(map)
                    .into_iter()
                    .map(|entry| Value::Object(Map::from_iter([entry])))
                    .collect();
                parts.iter_mut().for_each(make_readable);
                Some(Value::Object(Map::from_iter([(
                    "L".to_owned(),
                    Value::Array(parts),
                )])))
            } else if let Some((key, payload)) = map.iter_mut().next() {
                match (key.as_str(), payload) {
                    ("L", Value::Array(items)) => items.iter_mut().for_each(make_readable),
                    ("M", Value::Object(members)) => members.values_mut().for_each(make_readable),
                    _ => {}
                }
                None
            } else {
                Some(null_value())
            }
        }
        _ => None,
    };
    if let Some(replacement) = replacement {
        *value = replacement;
    }
}

/// `{"NULL": true}`, a value the deserializer reads.
pub(crate) fn null_value() -> Value {
    Value::Object(Map::from_iter([("NULL".to_owned(), Value::Bool(true))]))
}

/// The members of `ConditionalOperator`, in the order the service lists them
/// here, alone or beside other clauses (measured 2026-12-30, each request
/// twice).
const CONDITIONAL_OPERATOR: &[&str] = &["OR", "AND"];

/// The checks for a request whose `ExpressionAttributeValues` holds a value
/// the service cannot read as one type. Measured 2026-11-11, the service then
/// answers in this order:
///
/// 1. an invalid `Select`, an invalid `ReturnConsumedCapacity`, an invalid
///    `ConditionalOperator` and a `Limit` below 1, reported together in that
///    order (a value outside 32 bits is named saturated, as `Value
///    '2147483647'`), with the `Limit` text naming the value: `2 validation errors
///    detected: Value 'bad' at 'returnConsumedCapacity' failed to satisfy
///    constraint: ...; Value '0' at 'limit' failed to satisfy constraint:
///    Member must have value greater than or equal to 1`. The set of the
///    `ConditionalOperator` clause is `[OR, AND]` here. On `Scan` a
///    `TotalSegments` out of range comes after `Select` and ahead of
///    `ReturnConsumedCapacity`, and a `Segment` out of range comes after the
///    `ConditionalOperator` (measured 2026-12-24 on both,
///    each request twice);
/// 2. the checks `validate_parameter_mix` makes with the operation's members:
///    the length of the table name of a table ARN, then names without an
///    expression (see [`names_without_expression`]), then the expression and
///    non-expression parameter mix, then values without an expression (see
///    [`values_without_expression`]), then a fault in `ExclusiveStartKey`,
///    then the `Segment` and `TotalSegments` pairing
///    (`validate_segment_pairing`);
/// 3. the `ExpressionAttributeNames` key checks: an invalid key, a key over
///    255 bytes and an empty map (measured 2026-11-19: an invalid names key
///    beside `{"X": "1"}`, `{}` or `{"N": "1", "S": "x"}` answers the names
///    text, in either member order, and beside such a value a `Limit` of 0,
///    an invalid `Select` or `ReturnConsumedCapacity` and a mix are reported
///    ahead of it); see [`validate_name_keys`]; then an empty
///    `ExpressionAttributeValues` map;
/// 4. the first fault inside a value, in document order for `L` items and in
///    the map's iteration order for `M` members (see [`first_fault`]), as
///    `ExpressionAttributeValues contains invalid value: <reason> for key
///    <placeholder>`: a null (`The supplied Item contains a null
///    AttributeValue`, with `: <member> is null` when it is the value of an
///    `M` member), no type descriptor, more than one, an `N` that is not a
///    number, or an empty set or a set with a duplicate member beside a second
///    type descriptor (measured 2026-11-24; see `set_fault`). Such an `N` is
///    echoed as written, and an empty one has no colon after the message. No
///    `M` with more than one member was measured;
/// 5. an empty name in `ExpressionAttributeNames`, or a null one, which the
///    service reads as an empty name (measured 2026-11-19 in either member
///    order; see [`empty_name_fault`]). `{"#a": ""}` beside `{"X": "1"}`,
///    `{}`, `{"N": "1", "S": "x"}`, a null or `{"S": null}` answers that
///    value's text.
///    Beside `{"S": "a", "X": "1"}`, which has no fault of its own, it answers
///    the empty name text. `{"#a": "", "b": "c"}` beside `{"X": "1"}` answers
///    the invalid key text for `b`.
///
/// When several values have a fault, the service names a value it cannot read
/// as one type ahead of a number fault in another value. `:u` with `{"N":
/// "bob"}` beside `:z` with `{"X": "1"}` names `:z` in 28 of 28 requests, and
/// twelve other shapes of `:z` beside that `:u` name `:z` too. Five shapes of
/// `:a` beside that `:u` name `:a`. So the values the service cannot read are
/// visited first, in the order of [`hash_map_order`], then the others in
/// placeholder order. `:a` with `{"X": "1"}` beside `:b` with a null names
/// `:b`, and so does `:a` with a null beside `:b` with `{"X": "1"}`. Measured
/// 2026-12-18 on `Scan` and `Query`, each body twice: with `{}` in one value
/// and `{"X": "1"}` in the other, `:a` beside `:b` names `:b` and `:a` beside
/// `:z` names `:z`, and with `{}` in `:a`, `:b` and `:c` the service names
/// `:b`. Beside a null name, the others are visited in the order of
/// [`hash_map_order`] too (`:a` with `{"N": "bob"}` beside `:b` with a
/// duplicate `NS` names `:b`, as four other bodies with the set fault in `:a`
/// do). One measured request names another value than this order does: `:a`
/// and `:b` with numbers that are not numbers beside `:z` with `{"X": "1"}`
/// name `:b`, where this order names `:z`.
///
/// The `Scan` request-time checks call this too, ahead of their range checks,
/// which it makes itself (see `scan`).
/// Measured on `Scan` 2026-11-23, each request twice: an invalid `Select` and
/// `ReturnConsumedCapacity` beside `{}` answer both clauses in one message,
/// and a null, `{"L": [null]}` or `{"S": null}` beside an invalid `Select`
/// answers the `Select` text. `:a` with `{}` beside `:n` with `{"N": "bob"}`
/// names `:n` there, where this order names `:a`.
pub(crate) fn unreadable_value_checks(
    body: &Value,
    values: &Map<String, Value>,
    validate_parameter_mix: fn(&Value) -> Result<(), DynamoDbError>,
    validate_segment_pairing: fn(&Value) -> Result<(), DynamoDbError>,
    scan: bool,
) -> Result<(), DynamoDbError> {
    let range = |field: &str, api_name: &str, low: i64, high: i64| {
        // The service drops a fraction and saturates a number outside 32 bits.
        let value = i64::from(saturated_int32(body.get(field)?.as_number()?));
        let bound = if value < low {
            format!("greater than or equal to {low}")
        } else if value > high {
            format!("less than or equal to {high}")
        } else {
            return None;
        };
        Some(format!(
            "Value '{value}' at '{api_name}' failed to satisfy constraint: Member must have \
             value {bound}"
        ))
    };
    // `Segment` and `TotalSegments` belong to `Scan` only; `Query` ignores them.
    let segments =
        |field, api_name, low, high| scan.then(|| range(field, api_name, low, high)).flatten();
    let violations: Vec<String> = [
        enum_violation(body, "Select", "select", SELECT),
        segments("TotalSegments", "totalSegments", 1, 1_000_000),
        enum_violation(
            body,
            "ReturnConsumedCapacity",
            "returnConsumedCapacity",
            RETURN_CONSUMED_CAPACITY,
        ),
        enum_violation(
            body,
            "ConditionalOperator",
            "conditionalOperator",
            CONDITIONAL_OPERATOR,
        ),
        segments("Segment", "segment", 0, 999_999),
        range("Limit", "limit", 1, i64::MAX),
    ]
    .into_iter()
    .flatten()
    .collect();
    if !violations.is_empty() {
        let count = violations.len();
        return Err(DynamoDbError::ValidationException(format!(
            "{count} validation error{} detected: {}",
            if count == 1 { "" } else { "s" },
            violations.join("; ")
        )));
    }

    validate_parameter_mix(body)?;
    // A fault in `ExclusiveStartKey` comes next, then the `Segment` pairing,
    // ahead of the names keys, an empty values map and the values (measured
    // 2026-12-25, each body twice: `{"pk": {}}` beside `{"#a": null}` answers
    // the start key text beside an invalid names key, a number that is not a
    // number, an empty values map and a `Segment` with no `TotalSegments`, and
    // beside `{"S": "a", "X": "1"}` and that `Segment`; the pairing text
    // answers beside the first three).
    let null_name = has_null_name(body);
    let start_key = start_key_fault(body);
    if let Some(fault @ DynamoDbError::ValidationException(_)) = start_key {
        return Err(fault);
    }
    validate_segment_pairing(body)?;
    validate_name_keys(body)?;
    if body
        .get("ExpressionAttributeValues")
        .and_then(Value::as_object)
        .is_some_and(Map::is_empty)
    {
        return Err(DynamoDbError::ValidationException(
            "ExpressionAttributeValues must not be empty".to_owned(),
        ));
    }

    // The values the service cannot read first, in the order it walks the map
    // (see [`hash_map_order`]). Beside a null name, the values it can read
    // follow in that order too; without one, in placeholder order. Measured
    // 2026-12-09 by a reviewer of #1617: `{"#a": null}` with `:a` `{"N":
    // "bob"}` beside `:b` `{"NS": ["1", "1"]}` names `:b`, in both value
    // orders, as do four other bodies with the set fault in `:a` and bob in
    // `:b`.
    let (unreadable_entries, readable_entries): (Vec<_>, Vec<_>) = hash_map_order(values)
        .into_iter()
        .partition(|(_, value)| unreadable(value));
    let readable_entries = if null_name {
        readable_entries
    } else {
        sorted_entries(values)
            .into_iter()
            .filter(|(_, value)| !unreadable(value))
            .collect()
    };
    if let Some((key, fault)) = unreadable_entries
        .into_iter()
        .chain(readable_entries)
        .find_map(|(key, value)| Some((key, first_fault(value, None, true)?)))
    {
        return Err(DynamoDbError::ValidationException(format!(
            "ExpressionAttributeValues contains invalid value: {} for key {key}",
            fault.reason()
        )));
    }
    if !null_name {
        return validate_names(body);
    }
    // An empty string as a name keeps the empty name text, as on `main`. A
    // start key fault that is not a `ValidationException` (a wrong JSON type)
    // is left to the handler's deserializer, which answers its
    // `SerializationException` (an unknown descriptor such as `{"pk": {"X":
    // "1"}}` is a `ValidationException` and answers above).
    match start_key {
        Some(_) => Ok(()),
        None => empty_name_fault(body),
    }
}

/// `value` read as the 32-bit integer the service reads a `Limit`, `Segment`
/// or `TotalSegments` as: a number past that range is echoed as its bound, and
/// one written with a fraction is truncated (measured 2026-12-25 and
/// 2026-12-30, each body twice beside `{"#a": null}`: `Segment` 99999999999
/// and 18446744073709551615 answer `Value '2147483647'`, `Limit` -3000000000
/// and -9223372036854775809 answer `Value '-2147483648'`, `Limit` 0.0 answers
/// `Value '0'` and -1.5 answers `Value '-1'`). `None` for a value that is not
/// a number.
pub(crate) fn int32_value(value: &Value) -> Option<i64> {
    let number = value.as_number()?;
    let wide = number
        .as_i64()
        .or_else(|| number.as_f64().map(|float| float as i64))?;
    Some(wide.clamp(i64::from(i32::MIN), i64::from(i32::MAX)))
}

/// The deserializer's fault for the `ExclusiveStartKey` of
/// `body` read on its own (an AttributeValue with no type descriptor, for
/// one), under a table name that is not the body's, so a fault of the table
/// name does not answer here.
fn start_key_fault(body: &Value) -> Option<DynamoDbError> {
    let start_key = body.get("ExclusiveStartKey")?;
    let one = Value::Object(Map::from_iter([
        ("TableName".to_owned(), Value::from("table")),
        ("ExclusiveStartKey".to_owned(), start_key.clone()),
    ]));
    serde_json::from_value::<QueryInput>(one)
        .map_err(crate::deserialize_error)
        .err()
}

/// Whether `ExpressionAttributeNames` holds a null name.
pub(crate) fn has_null_name(body: &Value) -> bool {
    empty_names(body).any(|(_, name)| name.is_null())
}

/// The placeholders of `ExpressionAttributeNames` whose name is empty or a
/// JSON null, which the service reads as an empty name.
fn empty_names(body: &Value) -> impl Iterator<Item = (&String, &Value)> {
    body.get("ExpressionAttributeNames")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, name)| name.is_null() || name.as_str() == Some(""))
}

/// The empty name refusal, naming one placeholder: the first empty or null
/// name in the order the service walks the map ([`hash_map_order`]: the
/// buckets of a Java `HashMap` sized from the map, and the names of one bucket
/// in the order written until the bucket becomes a red-black tree, which lists
/// its root first). Measured on DynamoDB, each body in both member
/// orders (2026-12-07 to 2026-12-09, by the reviewers of #1617):
///
/// - `{"#a": null, "#b": null}`, `{"#a": null, "#b": ""}`, `{"#a": "", "#b":
///   null}`, `{"#z": null, "#a": null}` and `{"#b": "", "#a": null}` name
///   `#a`, and `{"#c": null, "#b": ""}` names `#c`;
/// - `{"#a": null, "#e": null}` answers `#a`. The review says the answer
///   depends on the member order for `#a` and `#e`, which share a bucket;
/// - a map of 7 names with `#a` and `#z` null answers `#z`;
/// - `{"#b": null, "#d": null}` answers `#d` in both member orders, as
///   [`hash_map_order`] gives.
///
/// The `MongoDB` build keeps the order written (`serde_json/preserve_order`);
/// a build without it holds the names sorted, so the answer for `#e` written
/// ahead of `#a` differs there. The order is a fit to these bodies, not a
/// known rule of the service.
fn empty_name_fault(body: &Value) -> Result<(), DynamoDbError> {
    let Some(names) = body
        .get("ExpressionAttributeNames")
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    let Some(key) = hash_map_order(names)
        .into_iter()
        .find(|(_, name)| name.is_null() || name.as_str() == Some(""))
        .map(|(key, _)| key)
    else {
        return Ok(());
    };
    // The text is the deserializer's own (`serde_helpers.rs`), read for the
    // name as an empty string under a table name that is not the body's.
    let one = Value::Object(Map::from_iter([
        ("TableName".to_owned(), Value::from("table")),
        (
            "ExpressionAttributeNames".to_owned(),
            Value::Object(Map::from_iter([(key.clone(), Value::from(""))])),
        ),
    ]));
    match serde_json::from_value::<QueryInput>(one).map_err(crate::deserialize_error) {
        Err(fault) => Err(fault),
        Ok(_) => Ok(()),
    }
}

/// The enum violation clause for `field` when the body holds a string that is
/// not one of `valid`.
fn enum_violation(body: &Value, field: &str, api_name: &str, valid: &[&str]) -> Option<String> {
    let value = body.get(field)?.as_str()?;
    (!valid.contains(&value)).then(|| {
        format!(
            "Value '{value}' at '{api_name}' failed to satisfy constraint: Member must satisfy \
             enum value set: [{}]",
            valid.join(", ")
        )
    })
}

/// Refuse an `ExpressionAttributeNames` map in a request that carries none of
/// `expressions`, with the text the handler gives. Beside a null name or a
/// value the service cannot read, the service makes this check after the
/// table ARN and ahead of the mix and every later check (measured 2026-12-25,
/// each body twice: on `Scan` without an expression and on `Query` with
/// `KeyConditions`, `{"#a": null}` beside `{"N": "bob"}`, an invalid key,
/// `{"S": "a", "X": "1"}` or values with no expression answers this text, and
/// beside a short table ARN or an invalid `Select` that fault's text).
pub(crate) fn names_without_expression(
    body: &Value,
    expressions: &[&str],
) -> Result<(), DynamoDbError> {
    let Some(names) = body
        .get("ExpressionAttributeNames")
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    // An empty object counts as a map: `validate_expression_param_usage`
    // refuses only a non-empty one, so an empty one stands in as one entry.
    let names: HashMap<String, String> = if names.is_empty() {
        HashMap::from([(String::new(), String::new())])
    } else {
        names
            .keys()
            .map(|key| (key.clone(), String::new()))
            .collect()
    };
    let used = expressions
        .iter()
        .any(|member| super::present(body, member));
    extenddb_core::expression::validate_expression_param_usage(Some(&names), used, None, true, &[])
}

/// Refuse an `ExpressionAttributeValues` map, empty or not, in a request that
/// carries none of `expressions`, with the handler's text naming each of
/// `expressions` as null. Beside a null name or a value the service cannot
/// read, the service makes this check after the mix and ahead of the start
/// key, the `Segment` pairing, the names keys and the values (measured
/// 2026-12-25, each body twice: a `ProjectionExpression` with values answers
/// `ExpressionAttributeValues can only be specified when using expressions:
/// FilterExpression is null` on `Scan`, and `...: FilterExpression and
/// KeyConditionExpression are null` on `Query` with `KeyConditions`; beside
/// `AttributesToGet` the mix text answers).
pub(crate) fn values_without_expression(
    body: &Value,
    expressions: &[ExpressionKind],
) -> Result<(), DynamoDbError> {
    let Some(values) = body
        .get("ExpressionAttributeValues")
        .and_then(Value::as_object)
    else {
        return Ok(());
    };
    // An empty object counts as a map; see `names_without_expression`.
    let values: HashMap<String, AttributeValue> = if values.is_empty() {
        HashMap::from([(String::new(), AttributeValue::Null)])
    } else {
        values
            .keys()
            .map(|key| (key.clone(), AttributeValue::Null))
            .collect()
    };
    let used = expressions
        .iter()
        .any(|kind| super::present(body, kind.as_str()));
    extenddb_core::expression::validate_expression_param_usage(
        None,
        true,
        Some(&values),
        used,
        expressions,
    )
}
