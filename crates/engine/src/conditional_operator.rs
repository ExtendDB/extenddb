// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The value check of the legacy `ConditionalOperator` on `Query` and `Scan`.
//!
//! The service checks how the operator is used before its value: a request
//! with no filter, an empty one or a filter of one entry answers the usage
//! text, whatever the value. The value comes next, ahead of `Select`,
//! `IndexName`, `ExclusiveStartKey`, the `Segment` pairing, the legacy filter
//! and key conditions and the table lookup. A `ConditionalOperator` of another
//! JSON type, and every other member of the wrong JSON type, answers
//! `SerializationException` ahead of all of these (measured 2026-12-24,
//! us-east-1, each request twice).

use serde::Deserialize;
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::ConditionalOperator;

/// Takes a `ConditionalOperator` string outside `[AND, OR]` out of `body` and
/// returns its refusal, for the caller to report after the usage check.
/// Whether the body had an operator is read before, with `present`.
pub(crate) fn take_invalid_conditional_operator(body: &mut Value) -> Result<(), DynamoDbError> {
    let check = match body.get("ConditionalOperator") {
        Some(value @ Value::String(_)) => ConditionalOperator::deserialize(value)
            .map(drop)
            .map_err(crate::deserialize_error),
        _ => Ok(()),
    };
    if check.is_err()
        && let Some(fields) = body.as_object_mut()
    {
        fields.remove("ConditionalOperator");
    }
    check
}
