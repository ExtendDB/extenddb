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
use serde_json::{Map, Value};

/// In the older form the service reads the `Key` (`Item` for `PutItem`) one
/// attribute at a time, in the order of [`read_order`]: an empty name answers
/// its text, then a value nested past the limit the nesting text, then a name
/// over the size limit its text. A number it cannot read comes after all of
/// them, and on `PutItem` and `DeleteItem` a `ReturnValues` of `ALL_NEW` or
/// `UPDATED_NEW` before any of them. Measured 2026-12-31, us-east-1, each
/// request twice: `{<65,536 bytes>: <63 maps>}` and `{"pk": {"N": "abc"},
/// "x": <63 maps>}` answer the nesting text, and `{"d": <63 maps>, <65,536
/// bytes>: S}` beside 2 more attributes the name size text, beside 11 more
/// the nesting text. This check answers the nesting text when it comes first
/// and leaves the other texts to the engine.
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
    if operation != "UpdateItem" && crate::validate_put_delete_return_values(body).is_err() {
        return Ok(());
    }
    for (name, value) in read_order(attributes) {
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

/// The attributes of `attributes` in the order in which the service reads
/// them: that of a Java `HashMap` filled in the order of the body. An entry
/// sits in bucket `(h ^ (h >>> 16)) & (size - 1)` of `String.hashCode()`
/// `h`, with body order inside a bucket, and `size` is the least power of two
/// that holds the entries at a load of three quarters. Measured 2026-12-31,
/// us-east-1, each request twice: 40 key shapes of 2 to 25 attributes, 10 of
/// them sent only after this order predicted their answer.
// shortcut: a bucket of 8 or more entries in a map of 64 buckets or more reads
// in another order in Java, revisit if a key of that size is measured.
fn read_order(attributes: &Map<String, Value>) -> Vec<(&String, &Value)> {
    let mut size = 2_usize;
    while attributes.len() > size / 4 * 3 {
        size *= 2;
    }
    let bucket = |name: &str| {
        let h = name.encode_utf16().fold(0_u32, |h, unit| {
            h.wrapping_mul(31).wrapping_add(u32::from(unit))
        });
        (h ^ (h >> 16)) as usize & (size - 1)
    };
    let mut ordered: Vec<_> = attributes.iter().collect();
    ordered.sort_by_key(|(name, _)| bucket(name));
    ordered
}

#[cfg(test)]
mod tests {
    use super::check_older_form_key;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::{Map, Value, json};

    fn maps(n: usize) -> Value {
        (0..n).fold(json!({"S": "s"}), |v, _| json!({"M": {"a": v}}))
    }

    fn nested(operation: &str, pairs: Vec<(&str, Value)>, extra: Value) -> bool {
        let member = if operation == "PutItem" {
            "Item"
        } else {
            "Key"
        };
        let attributes: Map<String, Value> =
            pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
        let mut body = json!({"TableName": "oracle-2671-missing", member: attributes});
        if let (Some(body), Some(extra)) = (body.as_object_mut(), extra.as_object()) {
            body.extend(extra.clone());
        }
        check_older_form_key(operation, &body, &LimitsConfig::default()).is_err()
    }

    fn fill(pairs: Vec<(&str, Value)>, n: usize) -> Vec<(String, Value)> {
        let mut pairs: Vec<_> = pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
        pairs.extend((1..=n - pairs.len()).map(|i| (format!("k{i}"), json!({"S": "v"}))));
        pairs
    }

    #[test]
    fn the_first_attribute_at_fault_in_the_service_order_answers() {
        // Each row as measured 2026-12-31, us-east-1, each request twice.
        let long = "a".repeat(65_536);
        let s = || json!({"S": "v"});
        let none = json!({});
        let rows: Vec<(Vec<(String, Value)>, bool)> = vec![
            (fill(vec![(&long, maps(63))], 1), true),
            (
                fill(vec![("pk", json!({"S": "a"})), (&long, maps(63))], 2),
                true,
            ),
            (fill(vec![("x", maps(33)), (&long, s())], 2), true),
            (
                fill(vec![("pk", json!({"N": "abc"})), ("x", maps(63))], 2),
                true,
            ),
            (fill(vec![(&long, s()), ("x", maps(63))], 2), false),
            (fill(vec![("", maps(63))], 1), false),
            (fill(vec![("pk", s()), ("x", maps(31))], 2), false),
            // A deep `pk` comes after a long or empty name.
            (fill(vec![("pk", maps(63)), (&long, s())], 2), false),
            (fill(vec![("pk", maps(63)), ("", s())], 2), false),
            (fill(vec![("a", maps(63)), (&long, s())], 2), false),
            // The buckets grow with the attributes.
            (fill(vec![("d", maps(63)), (&long, s())], 3), true),
            (fill(vec![("d", maps(63)), (&long, s())], 4), false),
            (fill(vec![("x", maps(63)), (&long, s())], 6), true),
            (fill(vec![("x", maps(63)), (&long, s())], 7), false),
            (fill(vec![("d", maps(63)), (&long, s())], 12), false),
            (fill(vec![("d", maps(63)), (&long, s())], 13), true),
            (fill(vec![(&long, s()), ("a", maps(63))], 13), true),
            (fill(vec![("zz", maps(63)), ("", s())], 13), true),
            (fill(vec![(&long, s()), ("br", maps(63))], 25), false),
            (fill(vec![("d", maps(63)), (&long, s())], 25), false),
        ];
        for (i, (pairs, want)) in rows.into_iter().enumerate() {
            let pairs = pairs.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
            assert_eq!(nested("DeleteItem", pairs, none.clone()), want, "row {i}");
        }
    }

    #[test]
    fn a_return_values_refusal_comes_first_on_put_and_delete() {
        let pairs = || vec![("pk", json!({"S": "a"})), ("x", maps(63))];
        for value in ["ALL_NEW", "UPDATED_NEW"] {
            let extra = json!({"ReturnValues": value});
            assert!(!nested("PutItem", pairs(), extra.clone()), "{value}");
            assert!(!nested("DeleteItem", pairs(), extra.clone()), "{value}");
            assert!(nested("UpdateItem", pairs(), extra), "{value}");
        }
        assert!(nested(
            "PutItem",
            pairs(),
            json!({"ReturnValues": "ALL_OLD"})
        ));
    }
}
