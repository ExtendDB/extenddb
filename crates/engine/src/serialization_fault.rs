// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Whether a transaction body holds a value its handler's read refuses with
//! `SerializationException`, which the service answers ahead of every table
//! name fault (measured 2026-12-30). The server's table name gate asks this
//! before it refuses a name, since it reads the raw body.

use std::borrow::Cow;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::TransactGetItemsInput;

use crate::request_limits::read;

/// `true` when the handler of `operation` (`TransactGetItems`) refuses `body`
/// with `SerializationException` for a value of another JSON type when it
/// reads it. Any other operation, a read that fails with another error (an
/// enum value outside its set), and a missing or null member, which the
/// service answers with its null constraint (#2742), get `false`.
#[must_use]
pub fn is_serialization_fault(operation: &str, body: &Value) -> bool {
    let body = Cow::Borrowed(body);
    let fault = match operation {
        "TransactGetItems" => read::<TransactGetItemsInput>(body).err(),
        _ => None,
    };
    // shortcut: the read stops at its first fault, so a missing member ahead
    // of a value of another type hides that value; revisit with #2742.
    matches!(fault, Some(DynamoDbError::SerializationException(m))
        if !m.contains("missing field") && !m.contains("invalid type: null"))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::is_serialization_fault;

    #[test]
    fn a_value_of_another_json_type_is_a_serialization_fault_and_an_enum_is_not() {
        let get = |t: Value| json!({ "Get": { "TableName": t, "Key": { "pk": { "S": "a" } } } });
        let rows = [
            (
                json!({ "TransactItems": [get(json!("")), get(json!(5))] }),
                true,
            ),
            (
                json!({ "TransactItems": [{ "Get": { "TableName": "ab", "Key": { "pk": { "S": "a" } }, "ProjectionExpression": 5 } }] }),
                true,
            ),
            (
                json!({ "TransactItems": [get(json!("ab"))], "ReturnConsumedCapacity": "BAD" }),
                false,
            ),
            (json!({ "TransactItems": [get(json!("bad name"))] }), false),
            (
                json!({ "TransactItems": [get(json!("bad name")), { "Get": { "Key": {} } }] }),
                false,
            ),
            (
                json!({ "TransactItems": [get(json!("bad name")), get(Value::Null)] }),
                false,
            ),
        ];
        for (body, want) in rows {
            assert_eq!(
                is_serialization_fault("TransactGetItems", &body),
                want,
                "{body}"
            );
        }
        assert!(!is_serialization_fault(
            "GetItem",
            &json!({ "TableName": 5 })
        ));
    }
}
