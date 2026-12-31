// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Whether a batch body holds a value its handler's typed read refuses with
//! `SerializationException`. The server's table name gate asks this before it
//! refuses an empty name, since it reads the raw body.
//!
//! shortcut: the typed read is not the service's rule, which differs both
//! ways (measured 2026-12-24). The service answers `SerializationException`
//! for a set element of another type, which this read takes (#3124). It
//! answers its map key sentence for a `BOOL` or `NULL` written as a string,
//! an `S` of null, an unknown type descriptor and `ConsistentRead` written as
//! a string, which this read refuses (#1424, #1102, #629, #984), and for a
//! value with two type descriptors or none (#3124). It lists both faults for
//! a missing or null required member (#2775). Revisit when those issues
//! land.

use std::borrow::Cow;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{BatchGetItemInput, BatchWriteItemInput};

use crate::request_limits::read;

/// `true` when the handler of `operation` (`BatchGetItem` or
/// `BatchWriteItem`) refuses `body` with
/// `SerializationException` when it reads it. Any other operation, and a
/// read that fails with another error (an enum value outside its set), gets
/// `false`.
#[must_use]
pub fn is_serialization_fault(operation: &str, body: &Value) -> bool {
    let body = Cow::Borrowed(body);
    let fault = match operation {
        "BatchGetItem" => read::<BatchGetItemInput>(body).err(),
        "BatchWriteItem" => read::<BatchWriteItemInput>(body).err(),
        _ => None,
    };
    matches!(fault, Some(DynamoDbError::SerializationException(_)))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::is_serialization_fault;

    #[test]
    fn a_value_of_another_json_type_is_a_serialization_fault_and_an_enum_is_not() {
        let rows = [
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
            (
                "BatchGetItem",
                json!({ "RequestItems": { "": { "Keys": [{ "pk": { "S": "a" } }] } },
                    "ReturnConsumedCapacity": "BAD" }),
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
