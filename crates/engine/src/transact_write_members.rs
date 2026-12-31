// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The first `TransactWriteItems` checks, which the service makes on the
//! request body and lists in one message, ahead of every other validation
//! that it words in the newer `Value at '<member>'` form. Beside a missing
//! required member or a deeply nested item the service uses its older form
//! instead (#2815), which these checks do not give.
//!
//! Measured 2026-12-24 (us-east-1, each body twice, a table that does not
//! exist): the service lists, in this order, the `ClientRequestToken` length,
//! the `TransactItems` count and then, per action in list order, each
//! `TableName` that is empty or over the member's bound of 1024 code points,
//! a table ARN counted like a bare name (measured again 2026-12-24 with ARNs
//! of 1025 and 1146 characters, alone and beside the token, the count and an
//! empty name), the members of one
//! action in the order `ConditionCheck`, `Delete`, `Put`, `Update`. At most
//! ten clauses are listed. These come ahead of an invalid
//! `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics`, an action with
//! two operations and a name outside the pattern. A name of 1 to 2
//! characters is not listed here.
//!
//! A member the service knows that holds another JSON type answers
//! `SerializationException` ahead of these, as the service does: see
//! [`shape`]. A missing member, a null action and an unknown member or type
//! descriptor do not. The walk and the clause list read the body by
//! reference, and the list stops at ten clauses, so a refused body costs no
//! more memory than main's count refusal.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::validation::table_name_length::{MEMBER_MAX, MEMBER_TOO_LONG, MEMBER_TOO_SHORT};
use serde_json::Value;

use crate::request_limits::{
    MAX_CLIENT_REQUEST_TOKEN, MAX_PARTS, length_constraint, transact_count_constraint,
    validation_refusal,
};

/// The action members, in the order the service lists their names.
const MEMBERS: [&str; 4] = ["ConditionCheck", "Delete", "Put", "Update"];

/// The checks of the module comment on the raw `body`.
///
/// # Errors
///
/// `ValidationException` listing each fault, or the `SerializationException`
/// of [`shape::shape_fault`] when there is a fault.
pub fn check_transact_write_members(
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let mut parts = Vec::new();
    let clause = |location: &str, constraint: &str| {
        format!("Value at '{location}' failed to satisfy constraint: {constraint}")
    };
    if let Some(token) = body.get("ClientRequestToken").and_then(Value::as_str)
        && let Some(constraint) = length_constraint(token, MAX_CLIENT_REQUEST_TOKEN)
    {
        parts.push(clause("ClientRequestToken", &constraint));
    }
    let items = body.get("TransactItems").and_then(Value::as_array);
    if let Some(constraint) = items.and_then(|items| transact_count_constraint(items.len())) {
        parts.push(clause("TransactItems", constraint));
    }
    'actions: for (i, item) in items.into_iter().flatten().enumerate() {
        for member in MEMBERS {
            if parts.len() == MAX_PARTS {
                break 'actions;
            }
            let Some(name) = item
                .get(member)
                .and_then(|op| op.get("TableName"))
                .and_then(Value::as_str)
            else {
                continue;
            };
            let constraint = if name.is_empty() {
                MEMBER_TOO_SHORT
            } else if name.chars().count() > MEMBER_MAX.max(limits.max_table_name_length) {
                MEMBER_TOO_LONG
            } else {
                continue;
            };
            parts.push(clause(
                &format!("TransactItems.{i}.member.{member}.TableName"),
                constraint,
            ));
        }
    }
    if parts.is_empty() {
        return Ok(());
    }
    Err(shape::shape_fault(body).map_or_else(
        || validation_refusal(parts),
        DynamoDbError::SerializationException,
    ))
}

/// The `SerializationException` for a `TransactWriteItems` or
/// `TransactGetItems` body that holds a member of another JSON type, ahead of
/// every other check, or `None`. The service answers it ahead of the count,
/// the token and every table name or ARN. Other operations give `None`.
#[must_use]
pub fn transact_type_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    let text = match operation {
        "TransactWriteItems" => shape::shape_fault(body),
        "TransactGetItems" => shape::get_shape_fault(body),
        _ => None,
    };
    text.map(DynamoDbError::SerializationException)
}

mod shape;

#[cfg(test)]
#[path = "transact_write_members/tests.rs"]
mod tests;
