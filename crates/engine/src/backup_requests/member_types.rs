// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The JSON type check of the `CreateBackup` string members.
//!
//! The service reads `TableName` and `BackupName` as strings before it makes
//! any other check of the request. The first of them in body order that is
//! neither a string nor null gets `SerializationException` with the text of
//! its JSON type, ahead of a missing member, a name outside its pattern or
//! bounds, and a table ARN of another account or region. A null member is
//! read as absent. Measured in us-east-1 on 25 Dec 2026, each request twice,
//! on a table that does not exist.
//!
//! The server's table name gate runs the check before authorization; the
//! WebAssembly build refuses every `CreateBackup` before the body is read.

use extenddb_core::error::DynamoDbError;
use serde_json::Value;

/// Refuse the first `TableName` or `BackupName` of `body`, in body order, that
/// is of another JSON type than a string.
///
/// # Errors
///
/// `SerializationException` with the service's text for the member's type.
pub fn check_create_backup_member_types(body: &Value) -> Result<(), DynamoDbError> {
    let Some(members) = body.as_object() else {
        return Ok(());
    };
    let fault = members
        .iter()
        .filter(|(name, _)| matches!(name.as_str(), "TableName" | "BackupName"))
        .find_map(|(_, value)| string_member_text(value));
    fault.map_or(Ok(()), |text| {
        Err(DynamoDbError::SerializationException(text.to_owned()))
    })
}

/// The service's text for a string member of `value`'s JSON type, or `None`
/// for a string or null. A number the server's parser reads as an `f64` is a
/// decimal (`5.0`, `1e2`); an array gets no message.
pub(crate) fn string_member_text(value: &Value) -> Option<&'static str> {
    Some(match value {
        Value::Null | Value::String(_) => return None,
        Value::Number(n) if n.is_f64() => "DECIMAL_VALUE cannot be converted to String",
        Value::Number(_) => "NUMBER_VALUE cannot be converted to String",
        Value::Bool(true) => "TRUE_VALUE cannot be converted to String",
        Value::Bool(false) => "FALSE_VALUE cannot be converted to String",
        Value::Object(_) => "Start of structure or map found where not expected",
        Value::Array(_) => "",
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn answer(body: &Value) -> Option<String> {
        match check_create_backup_member_types(body) {
            Ok(()) => None,
            Err(DynamoDbError::SerializationException(m)) => Some(m),
            Err(other) => panic!("{body}: unexpected error {other:?}"),
        }
    }

    /// Measured on DynamoDB on 25 Dec 2026 (see the module docs).
    #[test]
    fn a_member_of_another_json_type_gets_the_text_of_its_type() {
        let rows = [
            (json!(5), "NUMBER_VALUE cannot be converted to String"),
            (json!(5.5), "DECIMAL_VALUE cannot be converted to String"),
            (json!(5.0), "DECIMAL_VALUE cannot be converted to String"),
            (json!(true), "TRUE_VALUE cannot be converted to String"),
            (json!(false), "FALSE_VALUE cannot be converted to String"),
            (
                json!({}),
                "Start of structure or map found where not expected",
            ),
            (
                json!({"S": "x"}),
                "Start of structure or map found where not expected",
            ),
            (json!([]), ""),
            (json!(["x"]), ""),
        ];
        for (value, text) in rows {
            for body in [
                json!({"TableName": value, "BackupName": "bk"}),
                json!({"TableName": "t1553", "BackupName": value}),
                json!({"TableName": value}),
                json!({"BackupName": value}),
                json!({"TableName": "a!", "BackupName": value}),
                json!({"TableName": value, "BackupName": "a!"}),
            ] {
                assert_eq!(answer(&body).as_deref(), Some(text), "{body}");
            }
        }
    }

    #[test]
    fn the_first_member_in_body_order_is_answered() {
        let rows = [
            (
                json!({"TableName": 5, "BackupName": true}),
                "NUMBER_VALUE cannot be converted to String",
            ),
            (
                json!({"BackupName": true, "TableName": 5}),
                "TRUE_VALUE cannot be converted to String",
            ),
            (
                json!({"TableName": {}, "BackupName": 5}),
                "Start of structure or map found where not expected",
            ),
            // Another member, of any type, is skipped.
            (
                json!({"X": {}, "TableName": 5, "BackupName": "bk"}),
                "NUMBER_VALUE cannot be converted to String",
            ),
            (
                json!({"X": [1, {"a": 2}], "TableName": "t1553", "BackupName": true}),
                "TRUE_VALUE cannot be converted to String",
            ),
            (
                json!({"TableName": 5, "BackupName": "bk", "X": 5}),
                "NUMBER_VALUE cannot be converted to String",
            ),
            // A null member, read as absent, is skipped too.
            (
                json!({"TableName": null, "BackupName": 5}),
                "NUMBER_VALUE cannot be converted to String",
            ),
            (
                json!({"BackupName": null, "TableName": 5}),
                "NUMBER_VALUE cannot be converted to String",
            ),
        ];
        for (body, text) in rows {
            assert_eq!(answer(&body).as_deref(), Some(text), "{body}");
        }
    }

    #[test]
    fn a_string_a_null_or_another_member_passes() {
        for body in [
            json!({"TableName": "t1553", "BackupName": "bk"}),
            json!({"TableName": null, "BackupName": null}),
            json!({}),
            json!({"TableName": "t1553", "BackupName": "bk", "X": 5}),
            json!(5),
        ] {
            assert_eq!(answer(&body), None, "{body}");
        }
    }
}
