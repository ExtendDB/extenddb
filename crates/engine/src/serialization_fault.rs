// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Whether a transaction body holds a value its handler's read refuses with
//! `SerializationException`, which the service answers ahead of every table
//! name fault (measured 2026-12-30). The server's table name gate asks this
//! before it refuses a name, since it reads the raw body.

use serde_json::Value;

/// `true` when the service refuses the `TransactGetItems` `body` with
/// `SerializationException` for a value of another JSON type, by the walk of
/// `transact_write_members::shape`. A null, a missing member and a member
/// the service does not read are no such value. Any other operation gets
/// `false`.
#[must_use]
pub fn is_serialization_fault(operation: &str, body: &Value) -> bool {
    operation == "TransactGetItems"
        && crate::transact_write_members::shape::get_shape_fault(body).is_some()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::is_serialization_fault;
    use crate::transact_write_members::shape::get_shape_fault;

    /// Each body beside a Get named `bad name`, with the text the service
    /// answers, or `None` where it answers the pattern clause (measured
    /// 2026-12-31 in us-east-1, each body twice).
    #[test]
    fn a_transact_get_body_answers_the_service_text_for_its_first_type_fault() {
        let bad = json!({ "Get": { "TableName": "bad name", "Key": { "pk": { "S": "a" } } } });
        let get = |t: Value, key: Value| json!({ "Get": { "TableName": t, "Key": key } });
        let at = |pk: Value| get(json!("abc"), json!({ "pk": pk }));
        let number = Some("NUMBER_VALUE cannot be converted to String");
        let field = Some("Unexpected field type");
        let payload = Some("Unexpected value type in payload");
        let rows: Vec<(Value, Option<&str>)> = vec![
            (at(json!({ "S": null })), None),
            (at(json!({ "N": null })), None),
            (at(json!({ "BOOL": null })), None),
            (at(json!({ "M": { "x": { "S": null } } })), None),
            (at(json!({ "SS": [null] })), None),
            (at(json!({ "BOOL": "true" })), None),
            (at(json!({ "X": 5 })), None),
            (json!({ "Get": { "TableName": "abc", "Foo": 5 } }), None),
            (json!({ "Get": { "TableName": "abc" }, "Foo": 5 }), None),
            (
                json!({ "Get": { "TableName": "abc", "ExpressionAttributeNames": { "#a": null } } }),
                None,
            ),
            (Value::Null, None),
            (get(json!(5), json!({})), number),
            (
                get(json!(true), json!({})),
                Some("TRUE_VALUE cannot be converted to String"),
            ),
            (
                get(json!(5.5), json!({})),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                get(json!({}), json!({})),
                Some("Start of structure or map found where not expected"),
            ),
            (get(json!("abc"), json!("x")), field),
            (get(json!("abc"), json!(5)), field),
            (get(json!("abc"), json!([])), Some("")),
            (json!("x"), payload),
            (json!(5), payload),
            (json!([]), Some("")),
            (json!([1]), Some("")),
            (json!({ "Get": "x" }), field),
            (json!({ "Get": [] }), Some("")),
            (
                json!({ "Get": { "TableName": "abc", "ProjectionExpression": [] } }),
                Some(""),
            ),
            (
                json!({ "Get": { "TableName": "abc", "ExpressionAttributeNames": { "#a": 5 } } }),
                number,
            ),
            (
                at(json!({ "B": "!!" })),
                Some("Base64 encoded length is expected a multiple of 4 bytes but found: 2"),
            ),
            (at(json!({ "SS": [5] })), number),
            (at(json!({ "L": [{ "S": 5 }] })), number),
            (at(json!({ "M": "x" })), field),
            (
                at(json!({ "BOOL": 1 })),
                Some("NUMBER_VALUE cannot be converted to Boolean"),
            ),
        ];
        for (item, want) in rows {
            let body = json!({ "TransactItems": [bad.clone(), item] });
            assert_eq!(get_shape_fault(&body).as_deref(), want, "{body}");
            assert_eq!(
                is_serialization_fault("TransactGetItems", &body),
                want.is_some()
            );
        }
        // A missing member ahead of the value of another type does not hide it.
        let body = json!({ "TransactItems": [bad.clone(), { "Get": { "Key": {} } }, get(json!(5), json!({}))] });
        assert_eq!(get_shape_fault(&body).as_deref(), number);
        let body = json!({ "TransactItems": [bad.clone()], "ReturnConsumedCapacity": 5 });
        assert_eq!(get_shape_fault(&body).as_deref(), number);
        let body =
            json!({ "TransactItems": [bad.clone()], "ReturnConsumedCapacity": "BAD", "Foo": 5 });
        assert_eq!(get_shape_fault(&body), None);
        assert_eq!(
            get_shape_fault(&json!({ "TransactItems": "x" })).as_deref(),
            field
        );
        assert!(!is_serialization_fault(
            "GetItem",
            &json!({ "TableName": 5 })
        ));
    }
}
