// SPDX-License-Identifier: Apache-2.0

//! Checks on the values a `Query` carries, as the service applies them before
//! any row is read.
//!
//! Measured on 2026-10-24 (tables with S/S, S/N and B/B keys, a GSI and an
//! LSI), on 2026-11-11 and on 2026-11-22:
//!
//! 1. an `N` value in `ExpressionAttributeValues`, or in the values of a
//!    `QueryFilter` or `KeyConditions` condition, that is not a number answers
//!    `The parameter cannot be converted to a numeric value: <value>` (or the
//!    overflow, underflow and 38-digit messages). Every value in the map is
//!    checked, whether the key condition, the filter or nothing reads it. The
//!    check runs at request time, before the table is looked up, in the order
//!    [`validate_query_request_body`] gives;
//! 2. a key condition value whose type is not the key attribute's
//!    `AttributeDefinitions` type answers `One or more parameter values were
//!    invalid: Condition parameter type does not match schema type`, on the
//!    partition and the sort key, on a table, a GSI and an LSI, for `=`, the
//!    ordering operators, `BETWEEN` and `begins_with`. The check runs after the
//!    key schema, filter, projection, unused value and `Select` checks and
//!    before the `ExclusiveStartKey` check; see
//!    [`validate_key_condition_types`].
//!
//! Without these checks a backend compares the value's inner text with the
//! stored key and ignores the type tag, so `{"N": "bob"}` on an S key reads the
//! `bob` partition, while authorization binds no `dynamodb:LeadingKeys` value
//! to a number it cannot parse.

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    Expr, ExpressionMaps, KeyCondition, PathElement, SortKeyCondition,
};
use extenddb_core::serde_helpers::BOOLEAN_TEXTS;
use extenddb_core::types::{AttributeDefinition, QueryInput, read_request};
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

mod condition_values;
pub(crate) mod unreadable;
mod value_fault;

use condition_values::validate_condition_value_numbers;
use unreadable::has_null_name;
pub(crate) use unreadable::{
    QUERY_CONDITIONS, QUERY_VALUE_EXPRESSIONS, SCAN_CONDITIONS, SCAN_VALUE_EXPRESSIONS,
    has_unreadable, older_form_checks, readable_for_shape_check,
};
use value_fault::first_fault;
pub(crate) use value_fault::{deserializer_fault, is_set_fault};

/// The service's text for a key condition value of the wrong type.
pub const KEY_CONDITION_TYPE_MISMATCH: &str = "One or more parameter values were invalid: Condition parameter type does not match schema type";

/// The service's text for a `Limit` below 1 on `Query`, in the newer form
/// that `int32_member::newer_form` builds.
pub const LIMIT_BELOW_ONE: &str = "1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1";

/// The members of the two enums the request-time checks read.
pub(crate) const RETURN_CONSUMED_CAPACITY: &[&str] = &["INDEXES", "TOTAL", "NONE"];
pub(crate) const SELECT: &[&str] = &[
    "SPECIFIC_ATTRIBUTES",
    "COUNT",
    "ALL_ATTRIBUTES",
    "ALL_PROJECTED_ATTRIBUTES",
];

/// The `Query` checks that run on the request body alone, before the body is
/// deserialized and before the table is looked up, in the service's order:
/// the `Limit` range (at least 1, the newer form `1 validation error
/// detected: Value at 'Limit' failed to satisfy constraint: Member must have
/// value greater than or equal to 1`), the `ReturnConsumedCapacity` enum, the
/// expression and non-expression parameter mix, the `ExpressionAttributeNames`
/// map (see `validate_names`), every number in `ExpressionAttributeValues`,
/// then the
/// numbers of the `QueryFilter` and then the `KeyConditions` values, unless
/// the request fails a check that the service makes ahead of them (see
/// `validate_condition_value_numbers`). The `Select` enum comes after them
/// and after the `FilterExpression` and `KeyConditionExpression` checks of
/// `handle_query`; see [`validate_query_select`] (measured 2026-10-24 and
/// 2026-11-11: a `Limit` of 0 is
/// reported ahead of an invalid enum value of either field and of a parameter
/// mix, an invalid `ReturnConsumedCapacity` ahead of a mix with
/// `AttributesToGet`, `QueryFilter`, `ConditionalOperator` or `KeyConditions`
/// and ahead of an `N` value that is not a number, a mix ahead of that value,
/// and that value ahead of an invalid `Select`. Measured 2026-11-19 in either
/// member order: an invalid names map is reported after a `Limit` of 0, an
/// invalid `ReturnConsumedCapacity` and a mix, and ahead of an `N` value that
/// is not a number, a set with a duplicate member and an invalid `Select`).
///
/// A request that holds a value the service cannot read as one type (in
/// `ExpressionAttributeValues`, `ExclusiveStartKey` or a `KeyConditions` or
/// `QueryFilter` list; see `has_unreadable`), whose `ExpressionAttributeNames`
/// holds a null name, or whose `Limit` is a float or an integer outside
/// int32, takes the service's older validation path, with the `Limit` fault
/// in its older form, `Value '-2147483648' at 'limit' ...`, the value echoed
/// as the service reads it (see `int32_member::ranges`); see
/// `older_form_checks`. Measured 2026-11-23 (us-east-1, each request twice):
/// `Limit: -2147483649` beside a readable value answers `Value '-2147483648'
/// at 'limit'`, and `Limit: 0.0` answers `Value '0' at 'limit'`.
///
/// The checks read the raw body, so a field that does not deserialize (an
/// invalid `Select`, for one) does not stop the ones before it. When a check
/// fails, each member of the body is deserialized on its own as part of a
/// [`QueryInput`] (see `shape_fault_first`), and a `SerializationException`
/// from that (a member of the wrong JSON type, in any member order) is the
/// answer instead, as the service reports a shape fault ahead of every
/// validation (measured 2026-10-25: a `Limit` of 0 with a
/// string `ExpressionAttributeValues`, a string `ExpressionAttributeNames` with
/// an `N` value that is not a number, and a `Limit` of 0 with `Select: 5` all
/// answer `SerializationException`). A `ValidationException` the deserializer
/// raises (an empty set, a duplicate, an invalid `AttributeValue`) does not
/// preempt the check. In a value the service cannot read as one type, only the
/// parts it cannot read are replaced for that deserialization, so a JSON-type
/// fault in the rest of the value is still a shape fault; see
/// `readable_for_shape_check`. A body that passes every check is not
/// deserialized here.
///
/// The server runs the same function ahead of the IAM decision, so a principal
/// whose `dynamodb:LeadingKeys` fence cannot bind a number that does not parse
/// gets the request's `ValidationException` rather than
/// `AccessDeniedException`. That call goes through this function too, so it
/// answers the shape fault first as well. It comes after the server's
/// cross-account refusal, so a `Query` that names a table ARN in another
/// account answers `AccessDeniedException` without these checks, where the
/// service makes them first for a body it can read (measured 2026-11-12: with
/// such an ARN, `{"N": "bob"}` answers the numeric message and a `Limit` of 0
/// the `Limit` text).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text, or
/// `DynamoDbError::SerializationException` for a body of the wrong shape.
pub fn validate_query_request_body(body: &Value) -> Result<(), DynamoDbError> {
    shape_fault_ahead_of(body, query_request_checks(body))
}

/// The `Select` enum check, with the shape fault rule of
/// [`validate_query_request_body`]. `handle_query` runs it after that
/// function's checks and after the `FilterExpression` and
/// `KeyConditionExpression` checks, ahead of the table (measured 2026-11-11:
/// an undefined filter name and a second key condition on one key attribute
/// are reported ahead of an invalid `Select`). A body the service cannot read
/// as one type reports `Select` with `ReturnConsumedCapacity` and `Limit`
/// instead; see `older_form_checks`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text, or
/// `DynamoDbError::SerializationException` for a body of the wrong shape.
pub fn validate_query_select(body: &Value) -> Result<(), DynamoDbError> {
    shape_fault_ahead_of(
        body,
        crate::validate_enum_fields(
            body,
            &[crate::EnumField {
                json_name: "Select",
                valid: SELECT,
                clause: crate::EnumClause::Named("select"),
            }],
        ),
    )
}

/// `checked`, with a failed check replaced by the shape fault `body` holds, if
/// any; see [`shape_fault_first`].
pub(crate) fn shape_fault_ahead_of(
    body: &Value,
    checked: Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    checked.map_err(|check| {
        shape_fault_first::<QueryInput>(&readable_for_shape_check(body, QUERY_CONDITIONS), check)
    })
}

/// When a request-time check has failed with `check`, the deserializer's
/// `SerializationException` for a member of `body` if there is one, else
/// `check`. The service reports a member of the wrong JSON type ahead of the
/// checks whatever the member order (measured 2026-11-23, each body twice:
/// `Select: 5` beside `{"X": "1"}` or an empty `NS`, and `{"S": 5}` after an
/// empty `NS` in another value, each with a `Limit` of 0, answer
/// `SerializationException: NUMBER_VALUE cannot be converted to String` on
/// `Query`, and the first of them on `Scan` too). So each member is
/// deserialized on its own as a `T`, beside the body's `TableName` (the one
/// member `T` must have), and each `ExpressionAttributeValues` entry on its
/// own. The answer is the first shape fault in the map's iteration order (see
/// [`first_fault`]). Inside one member or entry, the deserializer stops at the
/// first fault. The members are read in one [`read_request`], as the handler
/// reads the body (measured 2026-12-16: `Limit` 0 beside `:a` `{"B": "Y=Q="}`
/// and `:b` `{"B": "AA"}` answers the length text of `AA`).
///
/// These are not shape faults here:
///
/// - an enum value that is a string but not a member, which deserializes to a
///   `ValidationException`. One of another JSON type is a shape fault
///   (measured 2026-10-25: `Select: 5` with a `Limit` of 0 answers
///   `SerializationException: NUMBER_VALUE cannot be converted to String`);
/// - an AttributeValue with an unknown type descriptor, a value the service
///   cannot read as one type: `Limit: 0` beside `{"X": "1"}` answers the
///   `Limit` `ValidationException` (measured 2026-10-25 and 2026-11-23);
/// - a member the service reads from a JSON type that `T` refuses: a string
///   in `ConsistentRead` or `ScanIndexForward` that the service reads as a
///   boolean (see [`BOOLEAN_TEXTS`]), and any number in `Limit`, `Segment` or
///   `TotalSegments`. Measured 2026-11-23, beside `Select: "NOPE"`:
///   `ConsistentRead: "true"` or `"T"`, `ScanIndexForward: "true"` or `"0"`,
///   and `Limit: 1.5` answer the `Select` text on `Query`, and
///   `ConsistentRead: "true"`, `Segment: 1.5` with `TotalSegments: 2`, and
///   `TotalSegments: 2.5` with `Segment: 0` answer it on `Scan`.
///   `ConsistentRead: "yes"` with a table that does not exist answers
///   `ResourceNotFoundException`. `ConsistentRead: "on"` answers
///   `SerializationException: Unexpected token received from parser`, and
///   `ConsistentRead: 1` `SerializationException: NUMBER_VALUE cannot be
///   converted to Boolean`. The handler's own deserialization still refuses
///   every string in `ConsistentRead` and `ScanIndexForward`;
/// - a null member, which the service reads as an absent one (see
///   [`present`]), and a null name in `ExpressionAttributeNames`, which it
///   reads as an empty name and reports after these checks. Measured
///   2026-11-24, each body twice: `ScanIndexForward: null` beside `Select:
///   "NOPE"` answers the `Select` text, and alone, with a table that does not
///   exist, `ResourceNotFoundException`; `ExpressionAttributeNames: {"#a":
///   null}` beside `Select: "NOPE"` or `ReturnConsumedCapacity: "NOPE"`
///   answers that enum's text, beside `{"N": "bob"}` the numeric text in the
///   `ExpressionAttributeValues contains invalid value` form, and alone
///   `ExpressionAttributeNames contains invalid value: Empty attribute name
///   for key #a`. The handler's own deserialization still refuses both.
///
/// `Limit`, `Segment` and `TotalSegments` of another JSON type are shape
/// faults with the texts of `int32_member::read` (`STRING_VALUE cannot be
/// converted to Integer`, measured 2026-11-23 on `Query` and `Scan`), which
/// the handlers read them with.
pub(crate) fn shape_fault_first<T: DeserializeOwned>(
    body: &Value,
    check: DynamoDbError,
) -> DynamoDbError {
    read_request(|| first_shape_fault::<T>(body)).unwrap_or(check)
}

/// The first shape fault of `body`; see [`shape_fault_first`].
fn first_shape_fault<T: DeserializeOwned>(body: &Value) -> Option<DynamoDbError> {
    let read = |name: &str, value: Value| {
        let mut one: Map<String, Value> = body
            .get("TableName")
            .map(|table_name| ("TableName".to_owned(), table_name.clone()))
            .into_iter()
            .collect();
        one.insert(name.to_owned(), value);
        shape_fault::<T>(Value::Object(one))
    };
    body.as_object()
        .into_iter()
        .flatten()
        .filter(|(name, _)| present(body, name))
        .find_map(|(name, value)| match (name.as_str(), value) {
            ("ConsistentRead" | "ScanIndexForward", Value::String(text))
                if reads_as_boolean(text) =>
            {
                None
            }
            ("Limit" | "Segment" | "TotalSegments", member) => {
                crate::int32_member::read(Some(member)).err()
            }
            ("ExpressionAttributeNames", Value::Object(names)) => read(
                name,
                Value::Object(
                    names
                        .iter()
                        .filter(|(_, alias)| !alias.is_null())
                        .map(|(key, alias)| (key.clone(), alias.clone()))
                        .collect(),
                ),
            ),
            ("ExpressionAttributeValues", Value::Object(entries)) => {
                entries.iter().find_map(|(key, entry)| {
                    read(
                        name,
                        Value::Object(Map::from_iter([(key.clone(), entry.clone())])),
                    )
                })
            }
            _ => read(name, value.clone()),
        })
}

/// The boolean the service reads `text` as (see [`BOOLEAN_TEXTS`]), or
/// its refusal of a string it does not read as one.
pub(crate) fn boolean_text(text: &str) -> Result<bool, DynamoDbError> {
    let at = BOOLEAN_TEXTS
        .iter()
        .position(|word| word.eq_ignore_ascii_case(text))
        .ok_or_else(|| {
            DynamoDbError::SerializationException(
                "Unexpected token received from parser".to_owned(),
            )
        })?;
    Ok(at < 5)
}

/// Whether the service reads the string `text` as a boolean (see
/// [`boolean_text`]).
pub fn reads_as_boolean(text: &str) -> bool {
    boolean_text(text).is_ok()
}

/// The deserializer's `SerializationException` for `body` as a `T`, unless it
/// is the one for an AttributeValue with an unknown type descriptor.
fn shape_fault<T: DeserializeOwned>(body: Value) -> Option<DynamoDbError> {
    match serde_json::from_value::<T>(body).map_err(crate::deserialize_error) {
        Err(DynamoDbError::SerializationException(msg))
            if msg.contains(UNKNOWN_TYPE_DESCRIPTOR) =>
        {
            None
        }
        Err(shape @ DynamoDbError::SerializationException(_)) => Some(shape),
        _ => None,
    }
}

/// The deserializer's text for an AttributeValue whose type descriptor is not
/// one of the service's.
const UNKNOWN_TYPE_DESCRIPTOR: &str = "unknown AttributeValue type descriptor";

/// The `Query` checks in the service's order; see
/// [`validate_query_request_body`].
fn query_request_checks(body: &Value) -> Result<(), DynamoDbError> {
    let ranges = crate::int32_member::ranges(body, &crate::int32_member::QUERY_RANGES);
    let values = body
        .get("ExpressionAttributeValues")
        .and_then(Value::as_object);
    if ranges.older_form || has_null_name(body) || has_unreadable(body, QUERY_CONDITIONS) {
        older_form_checks(
            body,
            values,
            &ranges.faults,
            validate_no_parameter_mix,
            QUERY_VALUE_EXPRESSIONS,
        )?;
        // The numbers of the `QueryFilter` and `KeyConditions` values come
        // after these on the older path too (measured 2027-01-02, us-east-1,
        // each body twice, a table that does not exist: a `QueryFilter` `a`
        // with `{"N": "bob"}` beside a `b` with `{"S": "x", "N": "1"}`
        // answers the bare numeric text alone and beside `Limit: 1.5`, and
        // beside `Limit: 0` the older `limit` clause).
        return crate::expression_helpers::empty::filter_ahead_of(
            body,
            validate_condition_value_numbers(body),
        );
    }
    if !ranges.faults.is_empty() {
        return Err(crate::int32_member::newer_form(&ranges.faults));
    }
    if let Some(name) = body.get("TableName").and_then(Value::as_str) {
        extenddb_core::validation::table_name_length::validate_table_arn_length(name)?;
    }

    // Query stops at the first invalid enum: ReturnConsumedCapacity ahead of
    // the parameter mix, Select after the numbers and the expression checks
    // (measured 2026-08-24 and 2026-11-11; see `validate_query_select`).
    crate::validate_enum_fields(
        body,
        &[crate::EnumField {
            json_name: "ReturnConsumedCapacity",
            valid: RETURN_CONSUMED_CAPACITY,
            clause: crate::EnumClause::Named("returnConsumedCapacity"),
        }],
    )?;

    validate_no_parameter_mix(body)?;
    validate_names(body)?;

    if let Some(values) = values {
        validate_expression_attribute_value_numbers(values)?;
    }
    crate::expression_helpers::empty::filter_ahead_of(body, validate_condition_value_numbers(body))
}

/// The expression and non-expression parameter mix check.
fn validate_no_parameter_mix(body: &Value) -> Result<(), DynamoDbError> {
    let kce_present = present(body, "KeyConditionExpression");
    // KeyConditions combines with FilterExpression and ProjectionExpression, so
    // it joins the mix check only when KeyConditionExpression is also present.
    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("AttributesToGet", non_empty(body, "AttributesToGet")),
            ("QueryFilter", non_empty(body, "QueryFilter")),
            ("ConditionalOperator", present(body, "ConditionalOperator")),
            (
                "KeyConditions",
                non_empty(body, "KeyConditions") && kce_present,
            ),
        ],
        &[
            (
                "ProjectionExpression",
                present(body, "ProjectionExpression"),
            ),
            ("FilterExpression", present(body, "FilterExpression")),
            ("KeyConditionExpression", kce_present),
        ],
    )
}

/// The checks the `ExpressionAttributeNames` deserializer makes, on the raw
/// body: an empty map, a key that is not `#` and a name, a key over 255 bytes,
/// and an empty name, with the deserializer's text. A map or name of another
/// JSON type is a shape fault, which this leaves to the shape fault check, and
/// a null name is left to the handler's deserializer (see
/// [`shape_fault_first`]).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the deserializer's text.
pub(crate) fn validate_names(body: &Value) -> Result<(), DynamoDbError> {
    let Some(names) = body.get("ExpressionAttributeNames") else {
        return Ok(());
    };
    match extenddb_core::serde_helpers::deserialize_expression_names(names)
        .map_err(crate::deserialize_error)
    {
        Err(fault @ DynamoDbError::ValidationException(_)) => Err(fault),
        _ => Ok(()),
    }
}

/// The key checks of [`validate_names`] alone: an empty map, a key that is not
/// `#` and a name, and a key over 255 bytes. Each name is replaced with a
/// name that is not empty, so an empty name passes here. Beside a value the
/// service cannot read as one type, the service makes the key checks ahead of
/// the values and reports an empty name after them; see
/// `older_form_checks`.
fn validate_name_keys(body: &Value) -> Result<(), DynamoDbError> {
    match body.get("ExpressionAttributeNames") {
        Some(Value::Object(names)) => {
            let keys: Map<String, Value> = names
                .keys()
                .map(|key| (key.clone(), Value::from("a")))
                .collect();
            validate_names(&serde_json::json!({ "ExpressionAttributeNames": keys }))
        }
        _ => validate_names(body),
    }
}

/// Whether `field` is in the body with a value other than `null`, as a typed
/// `Option` field would deserialize to `Some`.
pub(crate) fn present(body: &Value, field: &str) -> bool {
    body.get(field).is_some_and(|v| !v.is_null())
}

/// Whether `field` is a non-empty JSON object or array in the body.
pub(crate) fn non_empty(body: &Value, field: &str) -> bool {
    match body.get(field) {
        Some(Value::Object(map)) => !map.is_empty(),
        Some(Value::Array(items)) => !items.is_empty(),
        _ => false,
    }
}

/// The entries of `values` by placeholder, so the reported value is
/// deterministic when several are invalid.
pub(crate) fn sorted_entries(values: &Map<String, Value>) -> Vec<(&String, &Value)> {
    let mut entries: Vec<(&String, &Value)> = values.iter().collect();
    entries.sort_by_key(|(key, _)| *key);
    entries
}

/// Refuse the first `N` value in `ExpressionAttributeValues` (including `NS`
/// members and values nested in `L` and `M`) that is not a number, with the
/// bare numeric message. On `Query` the service adds the
/// `ExpressionAttributeValues contains invalid value` wrapper only for a value
/// it cannot read as one type or beside a `Limit` above 2147483647 (measured
/// 2026-11-12). The placeholders are visited in sorted
/// order and each value on its own, so a value of the wrong JSON shape does
/// not stop the check of another (the service picks among several invalid
/// values by an order of its own: measured 2026-11-11, `:a` and `:b` with
/// numbers that are not numbers named either over ten requests). An empty `N`
/// answers the message with the colon and nothing after it, as the service
/// does on `Query`.
///
/// A Unicode decimal digit in the Basic Multilingual Plane counts as the
/// digit it stands for, as the service reads it (measured 2026-10-25: a
/// fullwidth or Arabic-Indic digit is accepted, thirty nine Devanagari ones
/// answer the 38 digit message); see [`crate::decimal_digits`]. The message
/// echoes the value with each such digit folded to ASCII.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub(crate) fn validate_expression_attribute_value_numbers(
    values: &Map<String, Value>,
) -> Result<(), DynamoDbError> {
    refuse_first_fault(sorted_entries(values).into_iter().map(|(_, value)| value))
}

/// Refuse the first fault [`first_fault`] finds in `values`, with its
/// request-time text.
fn refuse_first_fault<'a>(
    mut values: impl Iterator<Item = &'a Value>,
) -> Result<(), DynamoDbError> {
    match values.find_map(|value| first_fault(value, None, false)) {
        Some(fault) => Err(DynamoDbError::ValidationException(
            fault.request_time_text(),
        )),
        None => Ok(()),
    }
}

/// Refuse a key condition value whose type is not the key's
/// `AttributeDefinitions` type.
///
/// Every value the condition compares is checked: the partition key value(s),
/// the sort key value (or both `BETWEEN` bounds, or the `begins_with` prefix)
/// and the extra equality conditions of a multi-attribute key schema. Each one
/// goes through the check the key schema classifier applies to a clause
/// (`check_key_value_type` in `query.rs`). A path that does not resolve to an
/// attribute name, a value that is not a placeholder, and a key attribute with
/// no definition are left to the checks that already refuse them. When any
/// compared placeholder is undefined the whole check is skipped: the service
/// reports the undefined placeholder first, and the storage layer does so
/// here.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with
/// [`KEY_CONDITION_TYPE_MISMATCH`].
pub fn validate_key_condition_types(
    key_condition: &KeyCondition,
    maps: &ExpressionMaps,
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let mut pairs: Vec<(&[PathElement], &Expr)> =
        vec![(&key_condition.pk_path, &key_condition.pk_value)];
    for (path, value) in &key_condition.extra_pk_conditions {
        pairs.push((path, value));
    }
    match &key_condition.sk_condition {
        Some(SortKeyCondition::Compare { path, value, .. }) => pairs.push((path, value)),
        Some(SortKeyCondition::Between { path, low, high }) => {
            pairs.push((path, low));
            pairs.push((path, high));
        }
        Some(SortKeyCondition::BeginsWith { path, prefix }) => pairs.push((path, prefix)),
        None => {}
    }
    for (path, value) in &key_condition.extra_sk_conditions {
        pairs.push((path, value));
    }

    let any_undefined = pairs.iter().any(
        |(_, value)| matches!(value, Expr::Placeholder(name) if !maps.values.contains_key(name)),
    );
    if any_undefined {
        return Ok(());
    }

    for (path, value) in pairs {
        crate::query::check_key_value_type(path, value, attribute_definitions, maps)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod request_order_tests;

#[cfg(test)]
mod unreadable_tests;

#[cfg(test)]
mod names_tests;
