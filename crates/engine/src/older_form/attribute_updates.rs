// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `AttributeUpdates` nesting check of the older form.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::UpdateItemInput;
use serde_json::Value;

/// In the older form an `UpdateItem` `AttributeUpdates` value of 32 maps
/// answers the nesting text ahead of the action's type check, after an
/// `Action` outside its value set. Measured 2026-12-30, us-east-1, each
/// request twice on an existing and a missing table: an `ADD` or `DELETE` of
/// 32 maps or lists beside an `Expected` value of 62 maps answers the nesting
/// text, and beside one of 61 maps the type text. A body that does not
/// deserialize is left to the deserializer.
///
/// # Errors
///
/// `ValidationException` with the text of the first check that fails.
pub fn check_older_form_attribute_updates(
    operation: &str,
    body: &Value,
) -> Result<(), DynamoDbError> {
    if operation != "UpdateItem" || body.get("AttributeUpdates").is_none() {
        return Ok(());
    }
    let Ok(input) = serde_json::from_value::<UpdateItemInput>(body.clone()) else {
        return Ok(());
    };
    if let Some(updates) = &input.attribute_updates {
        crate::attribute_updates::validate_actions(updates)?;
    }
    extenddb_core::validation::number::operations::attribute_updates_nesting(&input)
}
