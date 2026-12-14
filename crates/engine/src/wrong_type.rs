// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The members of a request body that ExtendDB's deserializer refuses for
//! their JSON type.
//!
//! The server checks a `Query` or `GetItem` body before the IAM decision
//! only when the deserializer reads it. A body with a member it refuses (a
//! number or a list in `ConsistentRead`, a null in `ScanIndexForward`, a
//! string in `Limit`, no `Key`) keeps the answer the server gave it before
//! those checks moved: the service reads some such members where ExtendDB
//! refuses them (us-east-1, 2026-12-10: a null `ConsistentRead`,
//! `ScanIndexForward` or `ReturnConsumedCapacity` answers 200 to the table's
//! owner, and a `GetItem` without a `Key` answers the owner a
//! `ValidationException` and a table ARN in another account
//! `AccessDeniedException`), and #1845 tracks those answers.

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use extenddb_core::error::DynamoDbError;

/// The members of `body` that the deserializer refuses for their JSON type
/// when it reads each one on its own as a `T`, beside a `TableName` and the
/// `required` members' stand-ins, and each `required` member `body` lacks.
/// A refusal is one the deserializer answers with a `SerializationException`;
/// one it answers with a `ValidationException` (a names key without `#`, an
/// empty AttributeValue) is a fault of the value, not of its type. A body
/// that is not an object is refused as a whole (one empty name).
pub(crate) fn wrong_type_members<T: DeserializeOwned>(
    body: &Value,
    required: &[(&str, Value)],
) -> Vec<String> {
    let Some(fields) = body.as_object() else {
        return vec![String::new()];
    };
    let base: Map<String, Value> = std::iter::once(("TableName", Value::from("t")))
        .chain(
            required
                .iter()
                .map(|(name, stand_in)| (*name, stand_in.clone())),
        )
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
    let refused = |name: &str, value: &Value| {
        let mut one = base.clone();
        one.insert(name.to_owned(), value.clone());
        matches!(
            serde_json::from_value::<T>(Value::Object(one)).map_err(crate::deserialize_error),
            Err(DynamoDbError::SerializationException(_))
        )
    };
    let missing = std::iter::once("TableName")
        .chain(required.iter().map(|(name, _)| *name))
        .filter(|name| !fields.contains_key(*name))
        .map(ToOwned::to_owned);
    fields
        .iter()
        .filter(|(name, value)| refused(name, value))
        .map(|(name, _)| name.clone())
        .chain(missing)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::wrong_type_members;
    use extenddb_core::types::{GetItemInput, QueryInput};
    use serde_json::{Value, json};

    fn query(extra: &Value) -> Vec<String> {
        let mut body = json!({"TableName": "t", "KeyConditionExpression": "pk = :v",
                              "ExpressionAttributeValues": {":v": {"S": "a"}}});
        if let (Some(body), Value::Object(extra)) = (body.as_object_mut(), extra.clone()) {
            body.extend(extra);
        }
        wrong_type_members::<QueryInput>(&body, &[])
    }

    fn get_item(body: &Value) -> Vec<String> {
        wrong_type_members::<GetItemInput>(body, &[("Key", json!({}))])
    }

    #[test]
    fn a_member_of_another_json_type_is_named() {
        let rows = [
            (json!({"ConsistentRead": 1}), "ConsistentRead"),
            (json!({"ConsistentRead": [true]}), "ConsistentRead"),
            (json!({"ConsistentRead": "yes"}), "ConsistentRead"),
            (json!({"ScanIndexForward": null}), "ScanIndexForward"),
            (json!({"ScanIndexForward": 0}), "ScanIndexForward"),
            (
                json!({"ReturnConsumedCapacity": null}),
                "ReturnConsumedCapacity",
            ),
            (
                json!({"ReturnConsumedCapacity": 1}),
                "ReturnConsumedCapacity",
            ),
            (json!({"Limit": "5"}), "Limit"),
            (json!({"Limit": true}), "Limit"),
            (json!({"Limit": 5.0}), "Limit"),
            (json!({"ExclusiveStartKey": "x"}), "ExclusiveStartKey"),
            (json!({"Select": 1}), "Select"),
            (json!({"IndexName": 5}), "IndexName"),
            (json!({"FilterExpression": 5}), "FilterExpression"),
            (
                json!({"KeyConditionExpression": 5}),
                "KeyConditionExpression",
            ),
            (json!({"ProjectionExpression": 5}), "ProjectionExpression"),
            (
                json!({"ExpressionAttributeNames": {"#k": 5}}),
                "ExpressionAttributeNames",
            ),
        ];
        for (extra, member) in rows {
            assert_eq!(query(&extra), [member], "{extra}");
        }
        assert_eq!(
            get_item(&json!({"TableName": "t", "Key": "x"})),
            ["Key"],
            "Key string"
        );
        assert_eq!(
            get_item(&json!({"TableName": "t", "Key": null})),
            ["Key"],
            "Key null"
        );
        assert_eq!(get_item(&json!({"TableName": "t"})), ["Key"], "no Key");
        assert_eq!(
            get_item(&json!({"TableName": "t", "Key": {}, "ConsistentRead": 0})),
            ["ConsistentRead"]
        );
    }

    #[test]
    fn a_value_fault_is_not_a_type_fault() {
        for extra in [
            json!({}),
            json!({"ConsistentRead": null}),
            json!({"ExpressionAttributeNames": {"n": "x"}}),
            json!({"Select": "BOGUS"}),
            json!({"Limit": 0}),
            json!({"ExpressionAttributeValues": {":v": {"S": "a"}, ":x": {}}}),
        ] {
            assert!(query(&extra).is_empty(), "{extra}");
        }
        let get = json!({"TableName": "t", "Key": {"pk": {"S": "a"}},
                         "ProjectionExpression": "#n", "ExpressionAttributeNames": {"n": "a"}});
        assert!(get_item(&get).is_empty());
    }
}
