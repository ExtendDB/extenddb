// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The service's answer to a `GetRecords` whose `ShardIterator` it cannot use.

use extenddb_core::error::{DynamoDbError, MISSING_SHARD_ITERATOR};
use serde_json::Value;

/// Refuse the first `ShardIterator` or `Limit`, in the order the body writes
/// them, whose JSON type the service cannot read, with its
/// `SerializationException` text (measured 2026-12-25, us-east-1). A
/// `ShardIterator` that is a number answers `NUMBER_VALUE` or `DECIMAL_VALUE
/// cannot be converted to String`, a boolean `TRUE_VALUE` or `FALSE_VALUE`, an
/// object the structure text and an array no message. A `Limit` is read as
/// [`crate::int32_member::read`] reads it. Null, a string iterator and a
/// numeric `Limit` pass. The service answers this before the iterator and
/// the `Limit` bounds, for every caller.
///
/// A number is a `DECIMAL_VALUE` when its `Number` is an `f64`; the server
/// keeps the kind of the token as written (see `extenddb-server`'s
/// `mark_integer_members`). A body that is not an object passes.
///
/// # Errors
///
/// The `SerializationException` of the first member of the wrong type.
pub fn check_get_records_member_types(body: &Value) -> Result<(), DynamoDbError> {
    let Some(members) = body.as_object() else {
        return Ok(());
    };
    for (name, value) in members {
        let message = match (name.as_str(), value) {
            ("Limit", _) => {
                crate::int32_member::read(Some(value))?;
                continue;
            }
            ("ShardIterator", Value::Number(n)) if n.is_f64() => {
                "DECIMAL_VALUE cannot be converted to String"
            }
            ("ShardIterator", Value::Number(_)) => "NUMBER_VALUE cannot be converted to String",
            ("ShardIterator", Value::Bool(true)) => "TRUE_VALUE cannot be converted to String",
            ("ShardIterator", Value::Bool(false)) => "FALSE_VALUE cannot be converted to String",
            ("ShardIterator", Value::Object(_)) => {
                "Start of structure or map found where not expected"
            }
            ("ShardIterator", Value::Array(_)) => "",
            _ => continue,
        };
        return Err(DynamoDbError::SerializationException(message.to_owned()));
    }
    Ok(())
}

/// The answer to a `GetRecords` whose `ShardIterator` is absent, null or does
/// not decode: a member of the wrong JSON type comes first
/// ([`check_get_records_member_types`]), and a `Limit` that is any JSON
/// number is not checked (measured 2026-12-18 and 2026-12-23, us-east-1).
/// The server gives it before authorization and the handler for an object
/// body without an iterator.
#[must_use]
pub fn get_records_iterator_fault(body: &Value) -> DynamoDbError {
    if let Err(e) = check_get_records_member_types(body) {
        return e;
    }
    let message = if body.get("ShardIterator").is_none_or(Value::is_null) {
        MISSING_SHARD_ITERATOR
    } else {
        "Invalid ShardIterator"
    };
    DynamoDbError::ValidationException(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::check_get_records_member_types;
    use extenddb_core::error::DynamoDbError;
    use serde_json::Value;

    fn refusal(body: &str) -> Option<String> {
        let body: Value = serde_json::from_str(body).unwrap();
        match check_get_records_member_types(&body) {
            Ok(()) => None,
            Err(DynamoDbError::SerializationException(m)) => Some(m),
            Err(other) => panic!("{body}: {other:?}"),
        }
    }

    /// The texts measured on DynamoDB Streams, 2026-12-25 (us-east-1).
    #[test]
    fn the_first_member_of_the_wrong_type_gets_the_service_text() {
        let cases = [
            (
                r#"{"ShardIterator": 5}"#,
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"ShardIterator": 5.5}"#,
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                r#"{"ShardIterator": true}"#,
                Some("TRUE_VALUE cannot be converted to String"),
            ),
            (
                r#"{"ShardIterator": false}"#,
                Some("FALSE_VALUE cannot be converted to String"),
            ),
            (
                r#"{"ShardIterator": {"a": "b"}}"#,
                Some("Start of structure or map found where not expected"),
            ),
            (r#"{"ShardIterator": ["a"]}"#, Some("")),
            (
                r#"{"ShardIterator": 5, "Limit": "x"}"#,
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"Limit": "x", "ShardIterator": 5}"#,
                Some("STRING_VALUE cannot be converted to Integer"),
            ),
            (
                r#"{"Foo": 5, "ShardIterator": "a", "Limit": true}"#,
                Some("TRUE_VALUE cannot be converted to Integer"),
            ),
            (
                r#"{"ShardIterator": 5, "Limit": 0}"#,
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"Limit": 5, "ShardIterator": 5}"#,
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                r#"{"Limit": 0, "ShardIterator": 5}"#,
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (r#"{"ShardIterator": "a", "Limit": 5.5}"#, None),
            (r#"{"ShardIterator": null, "Limit": null}"#, None),
            (r#"{}"#, None),
            ("[5]", None),
        ];
        for (body, expected) in cases {
            assert_eq!(refusal(body).as_deref(), expected, "{body}");
        }
    }
}
