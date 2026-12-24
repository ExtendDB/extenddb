// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The legacy `AttributeUpdates` of an `UpdateItem`, as an update expression.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::AttributeValue;

/// Desugared legacy `AttributeUpdates`: (expression, values, names).
type DesugarResult = (
    Option<String>,
    HashMap<String, AttributeValue>,
    HashMap<String, String>,
);

/// Desugar legacy `AttributeUpdates` into an `UpdateExpression` string and
/// corresponding `ExpressionAttributeValues` and `ExpressionAttributeNames`.
///
/// The legacy API uses `AttributeValueUpdate` objects with `Action` (PUT, DELETE, ADD)
/// and an optional `Value`. This converts them to the modern expression syntax:
/// - `PUT` → `SET #attr = :val`
/// - `DELETE` with value (set type) → `DELETE #attr :val`
/// - `DELETE` without value → `REMOVE #attr`
/// - `ADD` → `ADD #attr :val`
pub(super) fn desugar_attribute_updates(
    updates: &HashMap<String, extenddb_core::types::AttributeValueUpdate>,
) -> Result<DesugarResult, DynamoDbError> {
    if updates.is_empty() {
        return Ok((None, HashMap::new(), HashMap::new()));
    }

    let mut set_clauses = Vec::new();
    let mut remove_clauses = Vec::new();
    let mut add_clauses = Vec::new();
    let mut delete_clauses = Vec::new();
    let mut expr_values = HashMap::new();
    let mut expr_names = HashMap::new();

    for (idx, (attr_name, update)) in updates.iter().enumerate() {
        let action = update.action.to_uppercase();
        let val_placeholder = format!(":_au{idx}");
        // Use name placeholders to avoid reserved-word collisions.
        let name_placeholder = format!("#_an{idx}");
        expr_names.insert(name_placeholder.clone(), attr_name.clone());

        match action.as_str() {
            "PUT" => {
                let value = update.value.clone().ok_or_else(|| {
                    DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Value must be specified for PUT action on attribute {attr_name}"
                    ))
                })?;
                set_clauses.push(format!("{name_placeholder} = {val_placeholder}"));
                expr_values.insert(val_placeholder, value);
            }
            "DELETE" => {
                if let Some(value) = &update.value {
                    // DELETE with value removes elements from a set.
                    delete_clauses.push(format!("{name_placeholder} {val_placeholder}"));
                    expr_values.insert(val_placeholder, value.clone());
                } else {
                    // DELETE without value removes the attribute entirely.
                    remove_clauses.push(name_placeholder);
                }
            }
            "ADD" => {
                let value = update.value.clone().ok_or_else(|| {
                    DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Value must be specified for ADD action on attribute {attr_name}"
                    ))
                })?;
                add_clauses.push(format!("{name_placeholder} {val_placeholder}"));
                expr_values.insert(val_placeholder, value);
            }
            other => {
                return Err(DynamoDbError::ValidationException(format!(
                    "1 validation error detected: Value '{other}' at 'attributeUpdates.{attr_name}.member.action' \
                     failed to satisfy constraint: {}",
                    crate::enum_constraint(crate::older_form::UPDATE_ACTIONS)
                )));
            }
        }
    }

    let mut parts = Vec::new();
    if !set_clauses.is_empty() {
        parts.push(format!("SET {}", set_clauses.join(", ")));
    }
    if !remove_clauses.is_empty() {
        parts.push(format!("REMOVE {}", remove_clauses.join(", ")));
    }
    if !add_clauses.is_empty() {
        parts.push(format!("ADD {}", add_clauses.join(", ")));
    }
    if !delete_clauses.is_empty() {
        parts.push(format!("DELETE {}", delete_clauses.join(", ")));
    }

    let expr = parts.join(" ");
    Ok((Some(expr), expr_values, expr_names))
}
