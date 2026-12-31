// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `AttributeUpdates` nesting check of the older form.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::UpdateItemInput;
use extenddb_core::validation::number::operations::{attribute_updates_nesting, update_item_key};
use extenddb_core::validation::{AttributeNameRequestForm, validate_attribute_name_sizes};
use serde_json::Value;

/// In the older form an `UpdateItem` `AttributeUpdates` value of 32 maps
/// answers the nesting text ahead of the action's type check. Measured
/// 2026-12-30, us-east-1, each request twice on an existing and a missing
/// table: an `ADD` or `DELETE` of 32 maps or lists beside an `Expected` value
/// of 62 maps answers the nesting text, and beside one of 61 maps the type
/// text. The key checks come first: measured 2026-12-31, the same way, a key
/// with an empty name, a number of `abc` or a name of 65,536 bytes answers
/// its own text, which the engine sends. A body that does not deserialize is
/// left to the deserializer.
///
/// # Errors
///
/// `ValidationException` with the nesting text.
pub fn check_older_form_attribute_updates(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if operation != "UpdateItem" || body.get("AttributeUpdates").is_none() {
        return Ok(());
    }
    let Ok(input) = serde_json::from_value::<UpdateItemInput>(body.clone()) else {
        return Ok(());
    };
    if validate_attribute_name_sizes(&input.key, limits, AttributeNameRequestForm::SingleItem)
        .and_then(|()| update_item_key(&input))
        .is_err()
    {
        return Ok(());
    }
    attribute_updates_nesting(&input)
}

#[cfg(test)]
mod tests {
    use super::check_older_form_attribute_updates;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::{Value, json};

    fn maps(n: usize) -> Value {
        (0..n).fold(json!({"S": "s"}), |v, _| json!({"M": {"a": v}}))
    }

    #[test]
    fn a_key_fault_is_left_to_the_engine() {
        let updates = json!({"a": {"Action": "ADD", "Value": maps(32)}});
        let checked = |key: Value| {
            let body = json!({"TableName": "t", "Key": key, "AttributeUpdates": updates});
            check_older_form_attribute_updates("UpdateItem", &body, &LimitsConfig::default())
        };
        assert!(checked(json!({"pk": {"S": "a"}})).is_err());
        assert!(checked(json!({"": {"S": "e"}})).is_ok());
        assert!(checked(json!({"pk": {"N": "abc"}})).is_ok());
        let long = "a".repeat(65_536);
        assert!(checked(json!({"pk": {"S": "a"}, long: {"S": "x"}})).is_ok());
    }
}
