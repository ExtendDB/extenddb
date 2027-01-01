// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks of a request whose `ExpressionAttributeNames` holds a null
//! name, made in the service's order (see
//! `extenddb_core::serde_helpers::refuse_deferred_names`).

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;

/// Whether a member of a transaction body's `TransactItems` holds a null
/// name. The service then checks every member's names map at the member's
/// expressions (see `read_deferring_names`; measured 2026-12-29, each body
/// twice: a null name in the first `ConditionCheck` and `""` in the second
/// answers the first member's name).
pub(crate) fn transact_has_null_name(body: &serde_json::Value) -> bool {
    body.get("TransactItems")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_object)
        .flat_map(serde_json::Map::values)
        .any(crate::query_key_values::has_null_name)
}

/// The raw `ExpressionAttributeValues` of a single-item write body whose
/// `ExpressionAttributeNames` holds a null name, for
/// [`refuse_null_name_faults`].
pub(crate) fn null_name_values(body: &serde_json::Value) -> Option<serde_json::Value> {
    crate::query_key_values::has_null_name(body)
        .then(|| body.get("ExpressionAttributeValues").cloned())
        .flatten()
}

/// The checks a single-item write makes beside a null name, ahead of its
/// value checks: the "only with expressions" and key checks (see
/// `refuse_deferred_name_keys`), then the first fault of the values, which
/// the service then reports in the `ExpressionAttributeValues contains
/// invalid value` form (measured 2026-12-29, each body twice: UpdateItem
/// with `{"#a": null}` and `{":v": {"N": "bob"}}` answers `... The parameter
/// cannot be converted to a numeric value: bob for key :v`).
pub(crate) fn refuse_null_name_faults(
    names: Option<&HashMap<String, String>>,
    has_expression: bool,
    null_name_values: Option<&serde_json::Value>,
) -> Result<(), DynamoDbError> {
    extenddb_core::serde_helpers::refuse_deferred_name_keys(names, has_expression)?;
    match null_name_values {
        Some(serde_json::Value::Object(values)) => {
            crate::query_key_values::refuse_value_fault(values, true)
        }
        _ => Ok(()),
    }
}
