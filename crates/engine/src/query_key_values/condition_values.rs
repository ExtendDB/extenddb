// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The number and depth checks of the `QueryFilter` and `KeyConditions` values.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{AttributeValue, Condition, ConditionalOperator};
use serde::Deserialize;
use serde_json::{Map, Value};

use super::unreadable::unreadable;
use super::{non_empty, present, refuse_first_fault, sorted_entries};
use crate::legacy_filter::desugar_filter;

/// Refuse the first `AttributeValueList` value of the `QueryFilter`, then of
/// the `KeyConditions` conditions, that has a number fault, with the texts of
/// `validate_expression_attribute_value_numbers` (rows K1 to K16, measured
/// 2026-11-22). The conditions are visited in attribute name order and each
/// list in the order of its values. With faults in two conditions of one
/// field, the service does not always name the same one (rows P26 and P27,
/// each sent four times). Each `QueryFilter` value is also refused when it is
/// nested past the depth limit, after its own numbers and ahead of the next
/// value (see [`refuse_too_deep`]).
///
/// The service makes these checks ahead of the values (rows P1 to P25,
/// measured 2026-12-03, and P28 to P30, measured 2026-12-07, each request
/// twice). The handler makes them after the table lookup, or its deserializer
/// before it, so this check leaves a request that fails one to it:
///
/// - ahead of all the values: `ExpressionAttributeNames` or
///   `ExpressionAttributeValues` with no expression that can use them, an
///   empty `ExpressionAttributeValues` map, and a `ConditionalOperator`
///   outside its enum or without two or more `QueryFilter` conditions;
/// - ahead of the `KeyConditions` values: the operator and the number of
///   values of each `QueryFilter` condition, after the numbers of that
///   condition (see `desugar_filter`).
///
/// Every `ExpressionAttributeValues` map that the deserializer refuses is left
/// to it too, as the empty map is: a map with a key that is not `:` and a
/// name, a key over 255 bytes, or a value that is not a valid `AttributeValue`,
/// such as `{"NULL": false}` or an empty set. The request gets the answer it
/// got before this check. The service's order for such a map is not measured.
///
/// A `QueryFilter` value that the service cannot read as one type stops the
/// check, so the deserializer reports it after the `Select` check. A
/// `KeyConditions` value of that kind is left to the deserializer. The
/// handler's key type and value count checks come after this check.
pub(super) fn validate_condition_value_numbers(body: &Value) -> Result<(), DynamoDbError> {
    if fails_check_ahead_of_values(body) {
        return Ok(());
    }
    values(body, "QueryFilter")
        .take_while(|value| !unreadable(value))
        .try_for_each(|value| {
            refuse_first_fault(std::iter::once(value))?;
            refuse_too_deep(value)
        })?;
    if values(body, "QueryFilter").any(unreadable) || refuses_a_filter_condition(body) {
        return Ok(());
    }
    refuse_first_fault(values(body, "KeyConditions").filter(|value| !unreadable(value)))
}

/// The `AttributeValueList` values of the conditions in `field`, in attribute
/// name order and then in list order.
fn values<'a>(body: &'a Value, field: &str) -> impl Iterator<Item = &'a Value> {
    body.get(field)
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(sorted_entries)
        .filter_map(|(_, condition)| condition.get("AttributeValueList")?.as_array())
        .flatten()
}

/// Whether the request fails a check that the service makes ahead of all the
/// condition values, or holds an `ExpressionAttributeValues` map that the
/// deserializer refuses; see [`validate_condition_value_numbers`]. The names
/// and values rules are those of the handler's `validate_expression_param_usage`
/// call.
fn fails_check_ahead_of_values(body: &Value) -> bool {
    let expression = |field: &str| {
        body.get(field)
            .and_then(Value::as_str)
            .is_some_and(|text| !text.is_empty())
    };
    let values_used = expression("KeyConditionExpression") || expression("FilterExpression");
    let names_used = values_used || expression("ProjectionExpression");
    let filter_conditions = body
        .get("QueryFilter")
        .and_then(Value::as_object)
        .map_or(0, Map::len);
    (non_empty(body, "ExpressionAttributeNames") && !names_used)
        || body
            .get("ExpressionAttributeValues")
            .and_then(Value::as_object)
            .is_some_and(|values| refuses_expression_values(values) || !values_used)
        || extenddb_core::validation::validate_conditional_operator_usage(
            present(body, "ConditionalOperator"),
            filter_conditions,
        )
        .is_err()
        || body
            .get("ConditionalOperator")
            .filter(|operator| !operator.is_null())
            .is_some_and(|operator| ConditionalOperator::deserialize(operator).is_err())
}

/// Whether `deserialize_expression_values`, the handler's deserializer of the
/// `ExpressionAttributeValues` map, refuses `values`: an empty map, a key that
/// is not `:` and a name, a key over 255 bytes, or a value that is not a valid
/// `AttributeValue`.
fn refuses_expression_values(values: &Map<String, Value>) -> bool {
    extenddb_core::serde_helpers::deserialize_expression_values(&Value::Object(values.clone()))
        .is_err()
}

/// Refuse a `QueryFilter` value nested past the depth `desugar_filter`
/// allows, after the value's own numbers and ahead of the next value. The
/// service makes this check ahead of the IAM decision (measured 2026-12-10
/// with a caller no policy allows). A value that does not deserialize is left
/// to the deserializer.
fn refuse_too_deep(value: &Value) -> Result<(), DynamoDbError> {
    AttributeValue::deserialize(value).map_or(Ok(()), |value| {
        extenddb_core::validation::validate_expression_value_nesting_depth(&value)
    })
}

/// Whether `desugar_filter` refuses a `QueryFilter` condition, for its
/// operator, its number of values or the depth of a value.
fn refuses_a_filter_condition(body: &Value) -> bool {
    body.get("QueryFilter")
        .and_then(|filter| HashMap::<String, Condition>::deserialize(filter).ok())
        .is_some_and(|filter| {
            !filter.is_empty() && desugar_filter(&filter, ConditionalOperator::default()).is_err()
        })
}
