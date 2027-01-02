// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of a tag operation's `ResourceArn` with fewer than five fields
//! (issue #1242).
//!
//! The service answers such an ARN with `ValidationException` naming the
//! first missing colon or empty field, before the IAM decision. A member of
//! the operation with the wrong JSON type answers first, with
//! `SerializationException`, because the service reads the body before it
//! checks the ARN. A null member, a null list element, a missing `Key` and an
//! unknown member of any type do not (measured 2026-12-24, us-east-1, each
//! request twice).

use extenddb_core::error::DynamoDbError;
use serde_json::Value;

/// The refusal of `arn` for `operation` when it has fewer than five fields
/// and every member the operation reads has its JSON type. `None` otherwise;
/// a body with a member of the wrong type is left to the engine, which reads
/// it first.
pub(crate) fn refusal(operation: &str, input: &Value, arn: &str) -> Option<DynamoDbError> {
    let message = extenddb_core::arn::short_arn_fault(arn)?;
    let typed = match operation {
        "TagResource" => list_of(input.get("Tags"), |tag| match tag {
            Value::Object(tag) => string(tag.get("Key")) && string(tag.get("Value")),
            _ => false,
        }),
        "UntagResource" => list_of(input.get("TagKeys"), |key| string(Some(key))),
        _ => string(input.get("NextToken")),
    };
    typed.then_some(DynamoDbError::ValidationException(message))
}

/// Absent, null, or a string.
fn string(value: Option<&Value>) -> bool {
    matches!(value, None | Some(Value::Null | Value::String(_)))
}

/// Absent, null, or a list whose elements are null or pass `element`.
fn list_of(value: Option<&Value>, element: impl Fn(&Value) -> bool) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::Array(items)) => items.iter().all(|v| v.is_null() || element(v)),
        Some(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const ARN: &str = "arn:aws:dynamodb:us-east-1";

    fn refused(operation: &str, mut body: Value) -> bool {
        body["ResourceArn"] = json!(ARN);
        matches!(
            refusal(operation, &body, ARN),
            Some(DynamoDbError::ValidationException(_))
        )
    }

    /// Each row was sent to the service twice beside `ARN`: `true` where it
    /// answered the ARN's `ValidationException`, `false` where it answered
    /// `SerializationException`.
    #[test]
    fn a_member_of_the_wrong_json_type_answers_before_a_short_arn() {
        let rows = [
            ("TagResource", json!({"Tags": "x"}), false),
            ("TagResource", json!({"Tags": {}}), false),
            ("TagResource", json!({"Tags": 5}), false),
            ("TagResource", json!({"Tags": true}), false),
            ("TagResource", json!({"Tags": ["x"]}), false),
            ("TagResource", json!({"Tags": [5]}), false),
            ("TagResource", json!({"Tags": [["k", "v"]]}), false),
            (
                "TagResource",
                json!({"Tags": [{"Key": 5, "Value": "v"}]}),
                false,
            ),
            (
                "TagResource",
                json!({"Tags": [{"Key": {}, "Value": "v"}]}),
                false,
            ),
            (
                "TagResource",
                json!({"Tags": [{"Key": [], "Value": "v"}]}),
                false,
            ),
            (
                "TagResource",
                json!({"Tags": [{"Key": "k", "Value": true}]}),
                false,
            ),
            (
                "TagResource",
                json!({"Tags": [{"Key": "k", "Value": 5}]}),
                false,
            ),
            (
                "TagResource",
                json!({"Tags": [{"Key": "k", "Value": "v"}, {"Key": 5, "Value": "v"}]}),
                false,
            ),
            ("TagResource", json!({}), true),
            ("TagResource", json!({"Tags": null}), true),
            ("TagResource", json!({"Tags": [null]}), true),
            (
                "TagResource",
                json!({"Tags": [{"Key": null, "Value": "v"}]}),
                true,
            ),
            ("TagResource", json!({"Tags": [{"Value": "v"}]}), true),
            (
                "TagResource",
                json!({"Tags": [{"Key": "k", "Value": "v", "X": 5}]}),
                true,
            ),
            (
                "TagResource",
                json!({"Tags": [{"Key": "k", "Value": "v"}], "Foo": 5, "TagKeys": 5}),
                true,
            ),
            ("UntagResource", json!({"TagKeys": "x"}), false),
            ("UntagResource", json!({"TagKeys": {}}), false),
            ("UntagResource", json!({"TagKeys": [5]}), false),
            ("UntagResource", json!({"TagKeys": [{}]}), false),
            ("UntagResource", json!({"TagKeys": [[]]}), false),
            ("UntagResource", json!({"TagKeys": [true]}), false),
            ("UntagResource", json!({}), true),
            ("UntagResource", json!({"TagKeys": null}), true),
            ("UntagResource", json!({"TagKeys": [null]}), true),
            ("UntagResource", json!({"TagKeys": ["k"], "Tags": 5}), true),
            ("ListTagsOfResource", json!({"NextToken": 5}), false),
            ("ListTagsOfResource", json!({"NextToken": {}}), false),
            ("ListTagsOfResource", json!({"NextToken": []}), false),
            ("ListTagsOfResource", json!({"NextToken": true}), false),
            ("ListTagsOfResource", json!({}), true),
            ("ListTagsOfResource", json!({"NextToken": null}), true),
            ("ListTagsOfResource", json!({"Tags": 5}), true),
        ];
        for (operation, body, expected) in rows {
            assert_eq!(
                refused(operation, body.clone()),
                expected,
                "{operation} {body}"
            );
        }
    }

    #[test]
    fn an_arn_with_five_fields_is_left_to_the_other_checks() {
        let body = json!({"ResourceArn": "arn:aws:dynamodb:us-east-1:1:"});
        assert!(refusal("TagResource", &body, "arn:aws:dynamodb:us-east-1:1:").is_none());
        assert!(refusal("TagResource", &body, "banana").is_none());
    }
}
