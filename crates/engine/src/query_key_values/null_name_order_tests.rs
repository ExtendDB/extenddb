// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `Query` with a null name beside `KeyConditions`, values with no
//! expression, an empty values map and a start key fault. Each expected text
//! was measured on the service in us-east-1 on 2026-12-25, each body twice.

use serde_json::{Value, json};

use super::tests::message;
use super::validate_query_request_body;

const EMPTY_NAME: &str =
    "ExpressionAttributeNames contains invalid value: Empty attribute name for key #a";
const START_KEY: &str = "The provided starting key is invalid: Supplied AttributeValue is \
                         empty, must contain exactly one of the supported datatypes";

fn key_conditions(members: Value) -> Value {
    let mut body = json!({
        "TableName": "t",
        "ExpressionAttributeNames": {"#a": null},
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}},
    });
    for (member, value) in members.as_object().into_iter().flatten() {
        body[member] = value.clone();
    }
    body
}

fn key_condition_expression(names: Value, values: Value, members: Value) -> Value {
    let mut body = json!({
        "TableName": "t",
        "ExpressionAttributeNames": names,
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": values,
    });
    for (member, value) in members.as_object().into_iter().flatten() {
        body[member] = value.clone();
    }
    body
}

#[test]
fn a_null_name_beside_key_conditions_and_values_answers_in_the_service_order() {
    let rows = [
        (
            key_conditions(json!({"FilterExpression": "attribute_exists(#a)"})),
            EMPTY_NAME.to_owned(),
        ),
        (
            key_conditions(json!({"ProjectionExpression": "#a"})),
            EMPTY_NAME.to_owned(),
        ),
        (
            key_conditions(
                json!({"ProjectionExpression": "#a", "ExpressionAttributeValues": {":v": {"S": "x"}}}),
            ),
            "ExpressionAttributeValues can only be specified when using expressions: \
             FilterExpression and KeyConditionExpression are null"
                .to_owned(),
        ),
        (
            key_conditions(json!({"ExpressionAttributeValues": {":v": {"S": "x"}}})),
            "ExpressionAttributeNames can only be specified when using expressions".to_owned(),
        ),
        (
            key_condition_expression(json!({"#a": null}), json!({}), json!({})),
            "ExpressionAttributeValues must not be empty".to_owned(),
        ),
        (
            key_condition_expression(
                json!({"#a": null, "#b-c": "x"}),
                json!({":p": {"S": "x"}}),
                json!({"ExclusiveStartKey": {"pk": {}}}),
            ),
            START_KEY.to_owned(),
        ),
        (
            key_condition_expression(
                json!({"#a": null}),
                json!({":p": {"S": "x"}, ":n": {"N": "bob"}}),
                json!({"FilterExpression": "#a = :n", "ExclusiveStartKey": {"pk": {}}}),
            ),
            START_KEY.to_owned(),
        ),
        (
            key_conditions(json!({
                "ExpressionAttributeNames": {},
                "ExpressionAttributeValues": {":v": null},
            })),
            "ExpressionAttributeNames can only be specified when using expressions".to_owned(),
        ),
        (
            key_conditions(json!({
                "AttributesToGet": ["a"],
                "ProjectionExpression": "#a",
                "ExpressionAttributeValues": {":v": {"S": "x"}},
            })),
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: \
             {ProjectionExpression}"
                .to_owned(),
        ),
    ];
    let failures: Vec<String> = rows
        .iter()
        .filter_map(|(body, expected)| {
            let answer = message(validate_query_request_body(body));
            (answer.as_deref() != Some(expected.as_str()))
                .then(|| format!("{body}\n  expected: {expected}\n  answered: {answer:?}"))
        })
        .collect();
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
