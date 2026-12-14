// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The nesting text of an `Expected` value without `1 validation error
//! detected: `, for a `PutItem`, `UpdateItem` or `DeleteItem` body of 128 JSON
//! levels or more.

use extenddb_core::error::DynamoDbError;
use extenddb_core::partiql::params::NESTING_MESSAGE;
use serde_json::Value;

/// Whether the service reads this request in its older form for the nesting
/// refusal of an `Expected` value: a `PutItem`, `UpdateItem` or `DeleteItem`
/// body of 128 JSON levels or more. There it sends the nesting text without
/// `1 validation error detected: ` (measured 2026-12-14, us-east-1: a `Value`
/// of 62 nested maps, 128 levels, gets the text alone, and one of 61 maps
/// around a string set, 127 levels, gets the prefix). A body with
/// `ExpressionAttributeValues` is left out: the nesting text there comes from
/// those values, which the service names in its older form (#1858).
pub(super) fn expected_nesting_is_bare(operation: &str, depth: usize, input: &Value) -> bool {
    depth >= 128
        && matches!(operation, "PutItem" | "UpdateItem" | "DeleteItem")
        && input
            .get("ExpressionAttributeValues")
            .is_none_or(Value::is_null)
}

/// `err` without `1 validation error detected: ` when it is the nesting text,
/// and unchanged otherwise.
pub(super) fn bare_nesting_text(err: DynamoDbError) -> DynamoDbError {
    match err {
        DynamoDbError::ValidationException(message)
            if message.strip_prefix("1 validation error detected: ") == Some(NESTING_MESSAGE) =>
        {
            DynamoDbError::ValidationException(NESTING_MESSAGE.to_owned())
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::{bare_nesting_text, expected_nesting_is_bare};
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::partiql::params::NESTING_MESSAGE;
    use serde_json::json;

    #[test]
    fn the_prefix_goes_from_128_levels_on_the_three_writes_only() {
        let expected = json!({"TableName": "t", "Expected": {}});
        let with_values = json!({"TableName": "t", "ExpressionAttributeValues": {}});
        for op in ["PutItem", "UpdateItem", "DeleteItem"] {
            assert!(expected_nesting_is_bare(op, 128, &expected), "{op}");
            assert!(!expected_nesting_is_bare(op, 127, &expected), "{op}");
            assert!(!expected_nesting_is_bare(op, 200, &with_values), "{op}");
        }
        assert!(!expected_nesting_is_bare(
            "TransactWriteItems",
            200,
            &expected
        ));
    }

    #[test]
    fn only_the_prefixed_nesting_text_changes() {
        let text = |err| match err {
            DynamoDbError::ValidationException(message) => message,
            other => panic!("{other:?}"),
        };
        let wrapped = format!("1 validation error detected: {NESTING_MESSAGE}");
        assert_eq!(
            text(bare_nesting_text(DynamoDbError::ValidationException(
                wrapped
            ))),
            NESTING_MESSAGE
        );
        let other =
            "1 validation error detected: The parameter cannot be converted to a numeric value: x";
        assert_eq!(
            text(bare_nesting_text(DynamoDbError::ValidationException(
                other.to_owned()
            ))),
            other
        );
    }
}
