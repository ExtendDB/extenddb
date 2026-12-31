// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The value check of the legacy `ConditionalOperator` on `Query` and `Scan`.
//!
//! The service checks how the operator is used before its value: a request
//! with no filter, an empty one or a filter of one entry answers the usage
//! text, whatever the value. The value comes next, ahead of `Select`,
//! `IndexName`, `ExclusiveStartKey`, the `Segment` pairing, the legacy filter
//! and key conditions and the table lookup. A `ConditionalOperator`, or any
//! other member, that is not null and of the wrong JSON type answers
//! `SerializationException` ahead of all of these (measured 2026-12-24,
//! us-east-1, each request twice).

use std::collections::HashMap;

use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, ConditionalOperator};

use crate::query_key_values::{
    null_or_missing, present, readable_for_shape_check, wrong_type_fault_first,
};

/// The refusal of a `ConditionalOperator` string outside `[AND, OR]`. A value
/// of another JSON type is left to the read of the body.
pub(crate) fn conditional_operator_value(body: &Value) -> Result<(), DynamoDbError> {
    match body.get("ConditionalOperator") {
        Some(value @ Value::String(_)) => ConditionalOperator::deserialize(value)
            .map(drop)
            .map_err(crate::deserialize_error),
        _ => Ok(()),
    }
}

/// Takes a `ConditionalOperator` string outside `[AND, OR]` out of `body`, so
/// the rest of the body can be read, and returns the body as sent, for the
/// caller to report the operator after its usage check.
pub(crate) fn take_invalid_conditional_operator(body: &mut Value) -> Option<Value> {
    conditional_operator_value(body).err()?;
    let sent = body.clone();
    if let Some(fields) = body.as_object_mut() {
        // `shift_remove` keeps the order of the other members.
        fields.shift_remove("ConditionalOperator");
    }
    Some(sent)
}

/// The checks the service makes on a body with a `ConditionalOperator` ahead
/// of `Select`, in its order: the size of the values, an unused names or
/// values map, the operator's usage, then its value. `filter` is the
/// operation's `QueryFilter` or `ScanFilter`. Beside a `ConditionalOperator`
/// the parameter mix refuses every expression, so a names or values map is
/// unused.
pub(crate) fn conditional_operator_checks(
    body: &Value,
    filter: &str,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let names = body
        .get("ExpressionAttributeNames")
        .and_then(|names| HashMap::<String, String>::deserialize(names).ok());
    let values = body
        .get("ExpressionAttributeValues")
        .and_then(|values| HashMap::<String, AttributeValue>::deserialize(values).ok());
    extenddb_core::expression::check_expression_values_size(values.as_ref(), limits)?;
    extenddb_core::expression::validate_expression_param_usage(
        names.as_ref(),
        false,
        values.as_ref(),
        false,
        &[],
    )?;
    extenddb_core::validation::validate_conditional_operator_usage(
        present(body, "ConditionalOperator"),
        body.get(filter)
            .and_then(Value::as_object)
            .map_or(0, Map::len),
    )?;
    conditional_operator_value(body)
}

/// Whether `fault`, from the read of a body, is an empty set or a set with a
/// duplicate member. The service checks sets after the operator (measured
/// 2026-12-31, us-east-1, each request twice: `XOR` with one entry holding
/// such a set answers the usage text, and beside an unused values map the
/// unused text).
pub(crate) fn is_set_fault(fault: &DynamoDbError) -> bool {
    matches!(fault, DynamoDbError::ValidationException(text)
        if text.contains("contains duplicates")
            || (text.contains(" set ") && text.contains("may not be empty")))
}

/// The answer to a body whose read failed with `read`, when the body as sent,
/// `sent`, holds a `ConditionalOperator` string outside `[AND, OR]`. A
/// member of the wrong JSON type, wherever it sits, comes first. After an
/// empty or duplicate set the checks of [`conditional_operator_checks`]
/// come next. A null or missing member, such as a null filter entry or no
/// `TableName`, and a value the read refuses as a `ValidationException` (an
/// empty `AttributeValue`, one with two types) come after the operator's
/// value (measured 2026-12-24 and 2026-12-31, us-east-1, each request twice:
/// beside `XOR` and one or two filter entries, the service answers the `XOR`
/// clause for each of these, and `SerializationException` when a later
/// member, such as `"ConsistentRead": "x"`, is of the wrong JSON type). The
/// null payload of an `AttributeValue`, such as `{"S": null}`, is not
/// covered: the read gives it the text of a payload of the wrong JSON type,
/// so it answers `SerializationException` first (#2773).
pub(crate) fn read_fault_or_deferred<T: DeserializeOwned>(
    read: DynamoDbError,
    sent: Option<Value>,
    filter: &str,
    limits: &LimitsConfig,
) -> DynamoDbError {
    let Some(sent) = sent else {
        return read;
    };
    let deferred = match &read {
        DynamoDbError::SerializationException(text) if !null_or_missing(text) => return read,
        fault if is_set_fault(fault) => conditional_operator_checks(&sent, filter, limits),
        _ => conditional_operator_value(&sent),
    };
    match deferred {
        Err(fault) => wrong_type_fault_first::<T>(&readable_for_shape_check(&sent), fault),
        Ok(()) => read,
    }
}
