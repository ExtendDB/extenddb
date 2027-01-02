// SPDX-License-Identifier: Apache-2.0

//! AttributeValues the service cannot read as one type: a null, no type
//! descriptor it knows, more than one, one it does not know beside one it
//! does, or one with a null payload, in the value or in any value an `L` or `M`
//! holds. A `Scan` or `Query` with such a value in `ExpressionAttributeValues`,
//! or in `ExclusiveStartKey` or a legacy `AttributeValueList` beside a map no
//! expression reads, takes its own order of checks (see
//! [`unreadable_value_checks`]), and the shape fault check reads the request
//! with those parts replaced (see [`readable_for_shape_check`]). A null name in
//! `ExpressionAttributeNames` takes the same order on `Query`: the service
//! reads it as an empty name and reports it last (see [`empty_name_fault`]).

use std::borrow::Cow;
use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionKind;
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::{AttributeValue, QueryInput, saturated_int32};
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
/// stays, so the deserializer still reports a JSON-type fault in it. The
/// values of `ExclusiveStartKey` and of the legacy lists of `members` are
/// replaced too when the request takes the order of
/// [`unreadable_value_checks`] for them (see [`elsewhere_order`]); otherwise a
/// missing `ComparisonOperator` or `TableName` would read as a shape fault
/// where `main` answered a `ValidationException`. Measured
/// 2026-11-11: `{"L": [null, "x"]}`, `{"L": [{"X": "1"}, {"N": 5}]}` and
/// `{"L": [null, {"B": "!!"}]}`, and `{"S": 5, "X": "1"}` and `{"S": 5, "N":
/// "1"}` beside a `Limit` of 0, all answer `SerializationException`.
pub(crate) fn readable_for_shape_check<'a>(body: &'a Value, members: &Members) -> Cow<'a, Value> {
    let in_values = unreadable_in_values(body);
    let elsewhere =
        unreadable_elsewhere(body, members) && !constraint_fault_first(body, members, false);
    if !in_values && !elsewhere {
        return Cow::Borrowed(body);
    }
    let mut body = body.clone();
    if let Some(Value::Object(values)) = body.get_mut("ExpressionAttributeValues") {
        values.values_mut().for_each(make_readable);
    }
    if !elsewhere {
        return Cow::Owned(body);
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
/// reads is invalid: a missing `TableName` or one outside 3 to 255
/// characters, an empty `AttributesToGet`, a `ConditionalOperator` outside
/// `[AND, OR]`, or a legacy condition with no `ComparisonOperator` or one
/// outside the operators (measured 2026-12-24 and 2026-12-31, each request
/// twice: these answer their own text where a value the service cannot read
/// and an unused map answer the usage text). Such a request keeps its older
/// answer.
///
/// A table ARN counts only for a table name over 255 characters: one under 3
/// goes on to the later checks, which answer `Table name of ARN must have
/// length greater than or equal to 3` (measured 2026-12-31, each request
/// twice, beside a null or `{"NULL": false}` start key or list value). With
/// `refused`, for a value the deserializer refuses (see
/// [`refused_elsewhere`]), the two operator enums do not count: beside a start
/// key `{"NULL": false}`, a `ConditionalOperator` `XOR` or a
/// `ComparisonOperator` `FOO` answers the usage text (measured 2026-12-31,
/// each request twice).
fn constraint_fault_first(body: &Value, members: &Members, refused: bool) -> bool {
    let bad_table = body.get("TableName").is_none_or(|name| {
        name.as_str().is_some_and(|name| {
            // A table ARN is bounded by its table name, not by its whole text.
            let table = extenddb_core::arn::fields(name)
                .and_then(|arn| arn.resource.strip_prefix("table/"))
                .filter(|table| !table.contains('/'));
            match table {
                Some(table) => table.len() > 255,
                None => !(3..=255).contains(&name.chars().count()),
            }
        })
    });
    let empty_list = body
        .get("AttributesToGet")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    let bad_conditional = !refused
        && body
            .get("ConditionalOperator")
            .and_then(Value::as_str)
            .is_some_and(|operator| !matches!(operator, "AND" | "OR"));
    let bad_comparison = members
        .conditions
        .iter()
        .filter_map(|field| body.get(*field).and_then(Value::as_object))
        .flat_map(Map::values)
        .filter_map(Value::as_object)
        .any(|condition| match condition.get("ComparisonOperator") {
            None | Some(Value::Null) => true,
            Some(operator) => {
                !refused
                    && operator.as_str().is_some_and(|operator| {
                        !crate::older_form::COMPARISON_OPERATORS.contains(&operator)
                    })
            }
        });
    bad_table || empty_list || bad_conditional || bad_comparison
}

/// Whether `ExpressionAttributeValues` holds a value the service cannot read
/// as one type.
fn unreadable_in_values(body: &Value) -> bool {
    body.get("ExpressionAttributeValues")
        .and_then(Value::as_object)
        .is_some_and(|values| values.values().any(unreadable))
}

/// Whether a value the service cannot read as one type in `ExclusiveStartKey`
/// or a legacy list sends the request to the order of
/// [`unreadable_value_checks`]: beside a map no expression reads (see
/// [`unused_maps_fault`]) and no member that the service checks first (see
/// [`constraint_fault_first`]). The maps are looked at first, so a request
/// without one does not read every value.
fn elsewhere_order(body: &Value, members: &Members) -> bool {
    unused_maps_fault(body, members).is_some()
        && unreadable_elsewhere(body, members)
        && !constraint_fault_first(body, members, false)
}

/// Whether the request takes the order of [`unreadable_value_checks`]: a value
/// in `ExpressionAttributeValues` that the service cannot read as one type, or
/// one elsewhere (see [`elsewhere_order`]).
pub(crate) fn takes_unreadable_order(body: &Value, members: &Members) -> bool {
    unreadable_in_values(body) || elsewhere_order(body, members)
}

/// The refusal of a map no expression reads beside a value in
/// `ExclusiveStartKey` or a legacy list that the deserializer refuses for its
/// content (see [`refused_elsewhere`]). Such a request keeps the operation's
/// usual order, and the service answers this ahead of `Select` and after the
/// names and values checks (measured 2026-12-31, each request twice, with a
/// start key `pk` of `{"NULL": false}` on `Scan` and `Query`: an empty
/// `ExpressionAttributeValues` or `ExpressionAttributeNames` answers `... must
/// not be empty`, a names key `a` the invalid key text, a `Limit` of 0 the
/// `Limit` text and an invalid `ReturnConsumedCapacity` its own text, while
/// `{":v": {"S": "p0"}}` beside an invalid `Select` answers the usage text).
/// An empty `ExpressionAttributeValues` that no expression reads answers
/// `ExpressionAttributeValues must not be empty` here, ahead of the value.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the usage text.
pub(crate) fn refused_value_usage_check(
    body: &Value,
    members: &Members,
) -> Result<(), DynamoDbError> {
    let values = body.get("ExpressionAttributeValues");
    if (!present(body, "ExpressionAttributeNames") && values.is_none_or(Value::is_null))
        || !refused_elsewhere(body, members)
        || constraint_fault_first(body, members, true)
    {
        return Ok(());
    }
    if let Some(fault) = unused_maps_fault(body, members) {
        // A value in the values that the deserializer refuses is named ahead of
        // the usage text, as on `Scan` (measured 2026-12-31, each request twice).
        if let Some(values) = values.and_then(Value::as_object) {
            crate::scan_request::validate_sets(values)?;
        }
        return Err(fault);
    }
    // An empty values map no expression reads answers its own text ahead of
    // the value (measured 2026-12-31, each request twice).
    let reads_value = members
        .value_expressions
        .iter()
        .any(|kind| present(body, kind.as_str()));
    match values.and_then(Value::as_object) {
        Some(values) if values.is_empty() && !reads_value => {
            Err(DynamoDbError::ValidationException(
                "ExpressionAttributeValues must not be empty".to_owned(),
            ))
        }
        _ => Ok(()),
    }
}

/// The refusal of a map no expression reads, as the service answers it when
/// the request holds a value it cannot read as one type (measured 2026-12-24,
/// each request twice): `ExpressionAttributeNames` without an expression that
/// can carry a `#name`, else `ExpressionAttributeValues` without one that can
/// carry a `:value`, with the suffix `: <expression> is null` or `: <a> and
/// <b> are null` that the service gives when it cannot read a value. A value
/// that the deserializer refuses for its content (see [`refused_elsewhere`])
/// gets no suffix, and beside it an empty map is left to its own text. Beside
/// a value the service cannot read, an empty map counts as a map. An
/// expression written as an empty string counts as present, so the empty
/// expression refusal and the fault of the value keep their answers.
fn unused_maps_fault(body: &Value, members: &Members) -> Option<DynamoDbError> {
    let has_names = present(body, "ExpressionAttributeNames");
    let has_values = present(body, "ExpressionAttributeValues");
    if !has_names && !has_values {
        return None;
    }
    let reads_value = members
        .value_expressions
        .iter()
        .any(|kind| present(body, kind.as_str()));
    let reads_name = reads_value || present(body, ExpressionKind::Projection.as_str());
    let unreadable_anywhere = unreadable_in_values(body) || unreadable_elsewhere(body, members);
    let counts = |field: &str, present: bool| {
        present
            && (unreadable_anywhere
                || body
                    .get(field)
                    .and_then(Value::as_object)
                    .is_none_or(|map| !map.is_empty()))
    };
    let names = counts("ExpressionAttributeNames", has_names)
        .then(|| HashMap::from([(String::new(), String::new())]));
    let values = counts("ExpressionAttributeValues", has_values)
        .then(|| HashMap::from([(String::new(), AttributeValue::Null)]));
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
/// the service cannot read as one type, or that takes this order for such a
/// value in `ExclusiveStartKey` or a legacy list (see [`elsewhere_order`]).
/// Measured 2026-11-11, the service then answers in this order:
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
    members: &Members,
    validate_parameter_mix: fn(&Value) -> Result<(), DynamoDbError>,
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
    // A map no expression reads is refused ahead of the key checks and the
    // value's own fault (measured 2026-12-24: a bad key in
    // `ExpressionAttributeNames` beside `{"X": "1"}` and no expression
    // answers the names usage text, and with a `FilterExpression` the key
    // text). It applies to a value the service cannot read in this request.
    if let Some(fault) = unused_maps_fault(body, members)
        && (values.values().any(unreadable)
            || unreadable_elsewhere(body, members)
            || refused_elsewhere(body, members))
        && !constraint_fault_first(body, members, false)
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
