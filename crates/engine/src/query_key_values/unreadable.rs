// SPDX-License-Identifier: Apache-2.0

//! `ExpressionAttributeValues` entries the service cannot read as one type: a
//! null, no type descriptor it knows, more than one, one it does not know
//! beside one it does, or one with a null payload, in the value or in any
//! value an `L` or `M` holds. A `Query` with such an entry takes its own order
//! of checks (see [`unreadable_value_checks`]), and the shape fault check reads
//! the entry with those parts replaced (see [`readable_for_shape_check`]). A
//! null name in `ExpressionAttributeNames` takes the same order: the service
//! reads it as an empty name and reports it last (see [`empty_name_fault`]).

use std::borrow::Cow;
use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionKind;
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::{AttributeValue, QueryInput};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::{
    RETURN_CONSUMED_CAPACITY, SELECT, TYPE_DESCRIPTORS, first_fault, present, sorted_entries,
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
pub(crate) fn readable_for_shape_check<'a>(body: &'a Value, members: &Members) -> Cow<'a, Value> {
    let in_values = body
        .get("ExpressionAttributeValues")
        .and_then(Value::as_object)
        .is_some_and(|values| values.values().any(unreadable));
    if !in_values && !unreadable_elsewhere(body, members) {
        return Cow::Borrowed(body);
    }
    let mut body = body.clone();
    if let Some(Value::Object(values)) = body.get_mut("ExpressionAttributeValues") {
        values.values_mut().for_each(make_readable);
    }
    if let Some(Value::Object(key)) = body.get_mut("ExclusiveStartKey") {
        key.values_mut().for_each(make_readable);
    }
    for field in members.conditions {
        if let Some(Value::Object(conditions)) = body.get_mut(*field) {
            conditions
                .values_mut()
                .filter_map(|condition| condition.get_mut("AttributeValueList"))
                .filter_map(Value::as_array_mut)
                .flatten()
                .for_each(make_readable);
        }
    }
    Cow::Owned(body)
}

/// What an operation reads: the expressions that can carry a `:value`, and the
/// legacy members with an `AttributeValueList` it has.
pub(crate) struct Members {
    pub(crate) value_expressions: &'static [ExpressionKind],
    pub(crate) conditions: &'static [&'static str],
}

/// The members of `Scan`.
pub(crate) const SCAN: Members = Members {
    value_expressions: &[ExpressionKind::Filter],
    conditions: &["ScanFilter"],
};

/// The members of `Query`.
pub(crate) const QUERY: Members = Members {
    value_expressions: &[ExpressionKind::Filter, ExpressionKind::KeyCondition],
    conditions: &["QueryFilter", "KeyConditions"],
};

/// The values of `ExclusiveStartKey` and of the `AttributeValueList` of each
/// legacy condition of `members`.
fn values_elsewhere<'a>(body: &'a Value, members: &Members) -> impl Iterator<Item = &'a Value> {
    let key = body
        .get("ExclusiveStartKey")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(Map::values);
    let lists = members
        .conditions
        .iter()
        .filter_map(|field| body.get(*field).and_then(Value::as_object))
        .flat_map(Map::values)
        .filter_map(|condition| condition.get("AttributeValueList")?.as_array())
        .flatten();
    key.chain(lists)
}

/// Whether `ExclusiveStartKey` or the `AttributeValueList` of a legacy filter
/// or key condition holds a value the service cannot read as one type (see
/// [`unreadable`]).
fn unreadable_elsewhere(body: &Value, members: &Members) -> bool {
    values_elsewhere(body, members).any(unreadable)
}

/// Whether a value in `ExclusiveStartKey` or a legacy list that the service
/// reads as one type is refused by the `AttributeValue` deserializer, as a
/// `NULL` of false, an empty set or a set with a duplicate member is.
fn refused_elsewhere(body: &Value, members: &Members) -> bool {
    values_elsewhere(body, members).any(|value| {
        !unreadable(value)
            && matches!(
                AttributeValue::deserialize(value).map_err(crate::deserialize_error),
                Err(DynamoDbError::ValidationException(_))
            )
    })
}

/// Whether a member that the service checks ahead of the maps no expression
/// reads is invalid: a `TableName` under 3 characters, an empty
/// `AttributesToGet`, a `ConditionalOperator` outside `[AND, OR]` or a
/// `ComparisonOperator` of a legacy condition outside the operators (measured
/// 2026-12-24, each request twice: these answer their own text where a value
/// the service cannot read and an unused map answer the usage text). Such a
/// request keeps its older answer.
fn constraint_fault_first(body: &Value, members: &Members) -> bool {
    let short_table = body
        .get("TableName")
        .and_then(Value::as_str)
        .is_some_and(|name| name.chars().count() < 3);
    let empty_list = body
        .get("AttributesToGet")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    let bad_conditional = body
        .get("ConditionalOperator")
        .and_then(Value::as_str)
        .is_some_and(|operator| !matches!(operator, "AND" | "OR"));
    let bad_comparison = members
        .conditions
        .iter()
        .filter_map(|field| body.get(*field).and_then(Value::as_object))
        .flat_map(Map::values)
        .filter_map(|condition| condition.get("ComparisonOperator")?.as_str())
        .any(|operator| !crate::older_form::COMPARISON_OPERATORS.contains(&operator));
    short_table || empty_list || bad_conditional || bad_comparison
}

/// Whether the request takes the order of [`unreadable_value_checks`]: a value
/// in `ExpressionAttributeValues` that the service cannot read as one type, or
/// a value elsewhere (see [`unreadable_elsewhere`] and [`refused_elsewhere`])
/// beside a map that no expression reads (see [`unused_maps_fault`]), and no
/// member that the service checks first (see [`constraint_fault_first`]).
pub(crate) fn takes_unreadable_order(body: &Value, members: &Members) -> bool {
    body.get("ExpressionAttributeValues")
        .and_then(Value::as_object)
        .is_some_and(|values| values.values().any(unreadable))
        || ((unreadable_elsewhere(body, members) || refused_elsewhere(body, members))
            && !constraint_fault_first(body, members)
            && unused_maps_fault(body, members).is_some())
}

/// The refusal of a map no expression reads, as the service answers it when
/// the request holds a value it cannot read as one type (measured 2026-12-24,
/// each request twice): `ExpressionAttributeNames` without an expression that
/// can carry a `#name`, else `ExpressionAttributeValues` without one that can
/// carry a `:value`, with the suffix `: <expression> is null` or `: <a> and
/// <b> are null` that the service gives when it cannot read a value. A value
/// that the deserializer refuses for its content (see [`refused_elsewhere`])
/// gets no suffix. An empty map counts as a map. An expression written as an
/// empty string counts as present, so the empty expression refusal and the
/// fault of the value keep their answers.
fn unused_maps_fault(body: &Value, members: &Members) -> Option<DynamoDbError> {
    let reads_value = members
        .value_expressions
        .iter()
        .any(|kind| present(body, kind.as_str()));
    let reads_name = reads_value || present(body, ExpressionKind::Projection.as_str());
    let names = present(body, "ExpressionAttributeNames")
        .then(|| HashMap::from([(String::new(), String::new())]));
    let values = present(body, "ExpressionAttributeValues")
        .then(|| HashMap::from([(String::new(), AttributeValue::Null)]));
    let unreadable_anywhere = unreadable_elsewhere(body, members)
        || body
            .get("ExpressionAttributeValues")
            .and_then(Value::as_object)
            .is_some_and(|values| values.values().any(unreadable));
    extenddb_core::expression::validate_expression_param_usage(
        names.as_ref(),
        reads_name,
        values.as_ref(),
        reads_value,
        if unreadable_anywhere {
            members.value_expressions
        } else {
            &[]
        },
    )
    .err()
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
fn make_readable(value: &mut Value) {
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
fn null_value() -> Value {
    Value::Object(Map::from_iter([("NULL".to_owned(), Value::Bool(true))]))
}

/// The checks for a request whose `ExpressionAttributeValues` holds a value
/// the service cannot read as one type. Measured 2026-11-11, the service then
/// answers in this order:
///
/// 1. an invalid `Select`, an invalid `ReturnConsumedCapacity` and a `Limit`
///    below 1, reported together in that order, with the `Limit` text naming
///    the value: `2 validation errors detected: Value 'bad' at
///    'returnConsumedCapacity' failed to satisfy constraint: ...; Value '0' at
///    'limit' failed to satisfy constraint: Member must have value greater
///    than or equal to 1`;
/// 2. the expression and non-expression parameter mix, which
///    `validate_parameter_mix` checks with the operation's members;
/// 3. the maps no expression reads (see [`unused_maps_fault`]; a `TableName`
///    under 3 characters, an empty `AttributesToGet` and an invalid
///    `ConditionalOperator` or `ComparisonOperator` come ahead of it on the
///    service, and this order does not report them: see
///    [`constraint_fault_first`]), then the
///    `ExpressionAttributeNames` key checks: an invalid key, a key over
///    255 bytes and an empty map (measured 2026-11-19: an invalid names key
///    beside `{"X": "1"}`, `{}` or `{"N": "1", "S": "x"}` answers the names
///    text, in either member order, and beside such a value a `Limit` of 0,
///    an invalid `Select` or `ReturnConsumedCapacity` and a mix are reported
///    ahead of it); see [`validate_name_keys`];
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
/// The `Scan` request-time checks call this too, after their range checks.
/// Measured on `Scan` 2026-11-23, each request twice: an invalid `Select` and
/// `ReturnConsumedCapacity` beside `{}` answer both clauses in one message,
/// and a null, `{"L": [null]}` or `{"S": null}` beside an invalid `Select`
/// answers the `Select` text. `:a` with `{}` beside `:n` with `{"N": "bob"}`
/// names `:n` there, where this order names `:a`.
pub(crate) fn unreadable_value_checks(
    body: &Value,
    values: &Map<String, Value>,
    members: &Members,
    validate_parameter_mix: fn(&Value) -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    let mut violations: Vec<String> = [
        enum_violation(body, "Select", "select", SELECT),
        enum_violation(
            body,
            "ReturnConsumedCapacity",
            "returnConsumedCapacity",
            RETURN_CONSUMED_CAPACITY,
        ),
    ]
    .into_iter()
    .flatten()
    .collect();
    if let Some(limit) = body.get("Limit").and_then(Value::as_i64)
        && limit < 1
    {
        violations.push(format!(
            "Value '{limit}' at 'limit' failed to satisfy constraint: Member must have value \
             greater than or equal to 1"
        ));
    }
    if !violations.is_empty() {
        let count = violations.len();
        return Err(DynamoDbError::ValidationException(format!(
            "{count} validation error{} detected: {}",
            if count == 1 { "" } else { "s" },
            violations.join("; ")
        )));
    }

    validate_parameter_mix(body)?;
    // A map no expression reads is refused ahead of the key checks and the
    // value's own fault (measured 2026-12-24: a bad key in
    // `ExpressionAttributeNames` beside `{"X": "1"}` and no expression
    // answers the names usage text, and with a `FilterExpression` the key
    // text). It applies to a value the service cannot read in this request.
    if (values.values().any(unreadable)
        || unreadable_elsewhere(body, members)
        || refused_elsewhere(body, members))
        && !constraint_fault_first(body, members)
        && let Some(fault) = unused_maps_fault(body, members)
    {
        return Err(fault);
    }
    validate_name_keys(body)?;

    // The values the service cannot read first, in the order it walks the map
    // (see [`hash_map_order`]). Beside a null name, the values it can read
    // follow in that order too; without one, in placeholder order. Measured
    // 2026-12-09 by a reviewer of #1617: `{"#a": null}` with `:a` `{"N":
    // "bob"}` beside `:b` `{"NS": ["1", "1"]}` names `:b`, in both value
    // orders, as do four other bodies with the set fault in `:a` and bob in
    // `:b`.
    let null_name = has_null_name(body);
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
    // Beside a null name, a fault in `ExclusiveStartKey` is reported ahead of
    // the empty name, as `main` did (measured 2026-12-08 on DynamoDB by the
    // reviewers of #1617: `{"pk": {}}` beside `{"#a": null}`). An empty string
    // as a name keeps the empty name text, as on `main`. A start key with an
    // unknown type descriptor is left to the handler's deserializer, which
    // answers its `SerializationException` as it did on `main` (not measured
    // on DynamoDB).
    match start_key_fault(body) {
        Some(fault @ DynamoDbError::ValidationException(_)) => Err(fault),
        Some(_) => Ok(()),
        None => empty_name_fault(body),
    }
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
pub(super) fn has_null_name(body: &Value) -> bool {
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
