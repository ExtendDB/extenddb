// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The key and item nesting check of the older form.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::partiql::params::NESTING_MESSAGE;
use extenddb_core::types::{AttributeValue, Item};
use extenddb_core::validation::{
    AttributeNameRequestForm, validate_attribute_name_sizes, validate_item_nesting_depth,
};
use serde_json::Value;

/// In the older form the service reads the `Key` (`Item` for `PutItem`) one
/// attribute at a time, in the order of the body: an empty name answers its
/// text, then a value nested past the limit the nesting text, then a name
/// over the size limit its text. A number it cannot read comes after all of
/// them. Measured 2026-12-31, us-east-1, each request twice on an existing
/// and a missing table, beside nothing else or an `Expected` value of 62
/// maps: `{<65,536 bytes>: <33, 63 or 64 maps>}`, `{"pk": S, <65,536 bytes>:
/// <63 maps>}`, `{"x": <33 or 63 maps>, <65,536 bytes>: S}` and `{"pk":
/// {"N": "abc"}, "x": <63 maps>}` answer the nesting text, and `{<65,536
/// bytes>: S, "x": <63 maps>}` the name size text. This check answers the
/// nesting text when it comes first and leaves the other texts to the engine.
///
/// # Errors
///
/// `ValidationException` with the nesting text.
pub fn check_older_form_key(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let member = if operation == "PutItem" {
        "Item"
    } else {
        "Key"
    };
    let Some(attributes) = body.get(member).and_then(Value::as_object) else {
        return Ok(());
    };
    for (name, value) in attributes {
        let Ok(value) = serde_json::from_value::<AttributeValue>(value.clone()) else {
            return Ok(());
        };
        let one = Item::from([(name.clone(), value)]);
        if name.is_empty() {
            return Ok(());
        }
        if validate_item_nesting_depth(&one).is_err() {
            return Err(DynamoDbError::ValidationException(
                NESTING_MESSAGE.to_owned(),
            ));
        }
        if validate_attribute_name_sizes(&one, limits, AttributeNameRequestForm::SingleItem)
            .is_err()
        {
            return Ok(());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::check_older_form_key;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::{Map, Value, json};

    fn maps(n: usize) -> Value {
        (0..n).fold(json!({"S": "s"}), |v, _| json!({"M": {"a": v}}))
    }

    #[test]
    fn the_first_attribute_at_fault_in_body_order_answers() {
        let long = "a".repeat(65_536);
        let nested = |pairs: Vec<(&str, Value)>| {
            let key: Map<String, Value> =
                pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
            let body = json!({"TableName": "tbl", "Key": key});
            check_older_form_key("DeleteItem", &body, &LimitsConfig::default()).is_err()
        };
        assert!(nested(vec![(&long, maps(63))]));
        assert!(nested(vec![("pk", json!({"S": "a"})), (&long, maps(63))]));
        assert!(nested(vec![("x", maps(33)), (&long, json!({"S": "a"}))]));
        assert!(nested(vec![("pk", json!({"N": "abc"})), ("x", maps(63))]));
        assert!(!nested(vec![(&long, json!({"S": "a"})), ("x", maps(63))]));
        assert!(!nested(vec![("", maps(63))]));
        assert!(!nested(vec![("pk", json!({"S": "a"})), ("x", maps(31))]));
    }
}
