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

use serde::Deserialize;
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::ConditionalOperator;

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

/// Takes a `ConditionalOperator` string outside `[AND, OR]` out of `body` and
/// returns its refusal, for the caller to report after the usage check.
/// Whether the body had an operator is read before, with `present`.
pub(crate) fn take_invalid_conditional_operator(body: &mut Value) -> Result<(), DynamoDbError> {
    let check = conditional_operator_value(body);
    if check.is_err()
        && let Some(fields) = body.as_object_mut()
    {
        fields.remove("ConditionalOperator");
    }
    check
}

/// The answer to a body whose read failed with `read`, when a check the
/// caller took out of the body failed with `deferred`. A value of the wrong
/// JSON type comes first. A null or missing member, such as a null filter
/// entry or no `TableName`, and a value the read refuses as a
/// `ValidationException` (an empty `AttributeValue`, one with two types, a
/// duplicate set member) come after the deferred fault (measured 2026-12-24,
/// us-east-1, each request twice: beside `XOR` and two filter entries, the
/// service answers the `XOR` clause for each of these). The null payload of
/// an `AttributeValue`, such as `{"S": null}`, is not covered: the read gives
/// it the text of a payload of the wrong JSON type, so it answers
/// `SerializationException` first (#2773).
pub(crate) fn read_fault_or_deferred(
    read: DynamoDbError,
    deferred: Result<(), DynamoDbError>,
) -> DynamoDbError {
    match (read, deferred) {
        (DynamoDbError::SerializationException(text), Err(fault))
            if text.contains("invalid type: null") || text.contains("missing field") =>
        {
            fault
        }
        (shape @ DynamoDbError::SerializationException(_), _) => shape,
        (_, Err(fault)) => fault,
        (read, Ok(())) => read,
    }
}
