// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The parameter checks of the older form.

use extenddb_core::error::DynamoDbError;
use serde_json::Value;

/// The parameter checks of a `PutItem`, `UpdateItem` or `DeleteItem` that the
/// service reads in its older form, made after [`super::check_older_form_members`]
/// and ahead of the item, key and `AttributeUpdates` checks, with no
/// `1 validation error detected: `. A map member counts when it is a JSON
/// object, an empty one included, and an expression or `ConditionalOperator`
/// when it is a string; a member of another type is left to the
/// deserializer, which answers `SerializationException` as the service does
/// (measured 2026-12-30). The service answers, in this order:
/// expression and non-expression parameters in one request, then
/// `ExpressionAttributeNames` with no expression, then
/// `ExpressionAttributeValues` with no expression, naming the expressions
/// that are null. Measured 2026-12-18, us-east-1, each request twice, beside
/// an `Item` or `Key` of 63 maps and beside an `Expected` or `AttributeUpdates`
/// value of 62 maps.
///
/// # Errors
///
/// `ValidationException` with the text of the first check that fails.
pub fn check_older_form_expressions(operation: &str, body: &Value) -> Result<(), DynamoDbError> {
    let map = |member: &str| body.get(member).is_some_and(Value::is_object);
    let text = |member: &str| body.get(member).is_some_and(Value::is_string);
    let update = operation == "UpdateItem";
    let update_expression = update && text("UpdateExpression");
    let condition = text("ConditionExpression");
    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("AttributeUpdates", update && map("AttributeUpdates")),
            ("Expected", map("Expected")),
            ("ConditionalOperator", text("ConditionalOperator")),
        ],
        &[
            ("UpdateExpression", update_expression),
            ("ConditionExpression", condition),
        ],
    )?;
    if update_expression || condition {
        return Ok(());
    }
    if map("ExpressionAttributeNames") {
        return Err(DynamoDbError::ValidationException(
            "ExpressionAttributeNames can only be specified when using expressions".to_owned(),
        ));
    }
    if map("ExpressionAttributeValues") {
        let null = if update {
            "UpdateExpression and ConditionExpression are null"
        } else {
            "ConditionExpression is null"
        };
        return Err(DynamoDbError::ValidationException(format!(
            "ExpressionAttributeValues can only be specified when using expressions: {null}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::check_older_form_expressions;
    use extenddb_core::error::DynamoDbError;
    use serde_json::json;

    #[test]
    fn the_parameter_checks_of_the_older_form() {
        // Each body beside an `Item` or `Key` of 63 maps, and the answer
        // (measured 2026-12-18, us-east-1, each request twice).
        let mixing = "Can not use both expression and non-expression parameters in the same \
             request: Non-expression parameters: {Expected} Expression parameters: ";
        let names = "ExpressionAttributeNames can only be specified when using expressions";
        let values = "ExpressionAttributeValues can only be specified when using expressions: ";
        let s = json!({"S": "s"});
        let eav = json!({":s": s});
        let rows = [
            (
                "PutItem",
                json!({"Expected": {}, "ConditionExpression": "c"}),
                Some(format!("{mixing}{{ConditionExpression}}")),
            ),
            (
                "DeleteItem",
                json!({"Expected": {}, "ConditionExpression": "c"}),
                Some(format!("{mixing}{{ConditionExpression}}")),
            ),
            (
                "UpdateItem",
                json!({"Expected": {"a": {"Value": s}}, "UpdateExpression": "SET a = :s", "ExpressionAttributeValues": eav}),
                Some(format!("{mixing}{{UpdateExpression}}")),
            ),
            (
                "PutItem",
                json!({"ExpressionAttributeNames": {"#a": "a"}, "ExpressionAttributeValues": eav}),
                Some(names.to_owned()),
            ),
            (
                "PutItem",
                json!({"ExpressionAttributeValues": {}}),
                Some(format!("{values}ConditionExpression is null")),
            ),
            (
                "DeleteItem",
                json!({"Expected": {"a": {"Value": s}}, "ExpressionAttributeValues": eav}),
                Some(format!("{values}ConditionExpression is null")),
            ),
            (
                "UpdateItem",
                json!({"ExpressionAttributeValues": eav}),
                Some(format!(
                    "{values}UpdateExpression and ConditionExpression are null"
                )),
            ),
            (
                "UpdateItem",
                json!({"UpdateExpression": "SET a = :s", "ExpressionAttributeValues": eav}),
                None,
            ),
            (
                "PutItem",
                json!({"ConditionExpression": "c", "ExpressionAttributeValues": eav}),
                None,
            ),
            // A member of the wrong JSON type is left to the deserializer
            // (measured 2026-12-30, SerializationException on the service).
            ("PutItem", json!({"ExpressionAttributeValues": "x"}), None),
            ("PutItem", json!({"ExpressionAttributeValues": []}), None),
            ("PutItem", json!({"ExpressionAttributeNames": 5}), None),
            (
                "PutItem",
                json!({"Expected": "x", "ConditionExpression": "c"}),
                None,
            ),
            (
                "PutItem",
                json!({"Expected": {}, "ConditionExpression": 5}),
                None,
            ),
        ];
        for (op, body, want) in rows {
            let got = match check_older_form_expressions(op, &body) {
                Ok(()) => None,
                Err(DynamoDbError::ValidationException(text)) => Some(text),
                Err(other) => panic!("{op} {body}: {other:?}"),
            };
            assert_eq!(got, want, "{op} {body}");
        }
    }
}
