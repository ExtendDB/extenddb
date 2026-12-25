// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Whether a batch or transaction body holds a value its handler's read
//! refuses with `SerializationException`, which the service answers ahead of
//! an empty table name (measured 2026-12-24). The server's table name gate
//! asks this before it refuses an empty name, since it reads the raw body.

use std::borrow::Cow;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{BatchGetItemInput, BatchWriteItemInput, TransactWriteItemsInput};

use crate::request_limits::read;

/// `true` when the handler of `operation` (`TransactWriteItems`,
/// `BatchGetItem` or `BatchWriteItem`) refuses `body` with
/// `SerializationException` when it reads it. Any other operation, and a
/// read that fails with another error (an enum value outside its set), gets
/// `false`.
#[must_use]
pub fn is_serialization_fault(operation: &str, body: &Value) -> bool {
    let body = Cow::Borrowed(body);
    let fault = match operation {
        "TransactWriteItems" => read::<TransactWriteItemsInput>(body).err(),
        "BatchGetItem" => read::<BatchGetItemInput>(body).err(),
        "BatchWriteItem" => read::<BatchWriteItemInput>(body).err(),
        _ => None,
    };
    matches!(fault, Some(DynamoDbError::SerializationException(_)))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::is_serialization_fault;

    #[test]
    fn a_value_of_another_json_type_is_a_serialization_fault_and_an_enum_is_not() {
        let put = |t: Value| json!({ "Put": { "TableName": t, "Item": { "pk": { "S": "a" } } } });
        let rows = [
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put(json!("")), put(json!(5))] }),
                true,
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put(json!(""))], "ReturnConsumedCapacity": "BAD" }),
                false,
            ),
            (
                "TransactWriteItems",
                json!({ "TransactItems": [put(json!(""))] }),
                false,
            ),
            (
                "BatchGetItem",
                json!({ "RequestItems": { "": { "Keys": [{ "pk": { "S": "a" } }], "ConsistentRead": "x" } } }),
                true,
            ),
            (
                "BatchGetItem",
                json!({ "RequestItems": { "": { "Keys": "x" } } }),
                true,
            ),
            (
                "BatchGetItem",
                json!({ "RequestItems": { "": { "Keys": [{ "pk": { "S": "a" } }] } } }),
                false,
            ),
            (
                "BatchWriteItem",
                json!({ "RequestItems": { "": "x" } }),
                true,
            ),
            (
                "BatchWriteItem",
                json!({ "RequestItems": { "": [{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }] } }),
                false,
            ),
            ("GetItem", json!({ "TableName": 5 }), false),
        ];
        for (operation, body, want) in rows {
            assert_eq!(
                is_serialization_fault(operation, &body),
                want,
                "{operation} {body}"
            );
        }
    }
}
