// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::WriteReadPrefix;

const NULL: &str = "One or more parameter values were invalid: Null attribute value types must have the value of true";
const EMPTY_NAME: &str =
    "ExpressionAttributeNames contains invalid value: Empty attribute name for key #c";

fn answer(body: &Value, text: &str) -> String {
    match WriteReadPrefix::of(body).apply(DynamoDbError::ValidationException(text.to_owned())) {
        DynamoDbError::ValidationException(msg) => msg,
        other => panic!("{other:?}"),
    }
}

fn prefixed(text: &str) -> String {
    format!("1 validation error detected: {text}")
}

/// Bodies of the three writes and the service's answer (us-east-1,
/// 2026-12-24, each sent twice with the same answer).
#[test]
fn value_refusals_get_the_prefix_unless_a_value_is_unreadable() {
    let nf = json!({"NULL": false});
    for body in [
        json!({"Item": {"pk": {"S": "k"}, "a": nf}}),
        json!({"Item": {"pk": {"S": "k"}, "a": {"L": [nf]}}}),
        json!({"Key": {"pk": nf}}),
        json!({"Expected": {"a": {"Value": nf}}}),
        json!({"Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [nf]}}}),
        json!({"AttributeUpdates": {"c": {"Action": "PUT", "Value": nf}}}),
        json!({"ExpressionAttributeValues": {":v": nf}}),
        json!({"ExpressionAttributeValues": {":b": nf, ":a": {"S": "x"}}}),
    ] {
        assert_eq!(answer(&body, NULL), prefixed(NULL), "{body}");
    }
    for body in [
        json!({"Item": {"pk": {"S": "k"}, "a": nf, "b": {}}}),
        json!({"Item": {"pk": {"S": "k"}, "b": {}, "a": nf}}),
        json!({"Item": {"pk": {"S": "k"}, "a": nf}, "Expected": {"x": {"Value": {}}}}),
        json!({"Item": {"pk": {"S": "k"}, "a": nf}, "ExpressionAttributeValues": {":e": {}}}),
        json!({"Key": {"pk": nf}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": {}}}}),
        json!({
            "AttributeUpdates": {"c": {"Action": "PUT", "Value": nf}},
            "Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}},
        }),
    ] {
        assert_eq!(answer(&body, NULL), NULL, "{body}");
    }
    for text in [
        "One or more parameter values were invalid: An string set  may not be empty",
        "One or more parameter values were invalid: An number set  may not be empty",
        "One or more parameter values were invalid: Binary sets should not be empty",
        "One or more parameter values were invalid: Input collection [a, a] contains duplicates.",
    ] {
        let body = json!({"Item": {"pk": {"S": "k"}}});
        assert_eq!(answer(&body, text), prefixed(text));
    }
}

#[test]
fn a_null_set_member_and_other_refusals_stay_bare() {
    let body = json!({"Item": {"pk": {"S": "k"}}});
    for text in [
        "One or more parameter values were invalid: An string set may not have a null string as a member",
        "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is empty, must contain exactly one of the supported datatypes for key :a",
        "1 validation error detected: x",
    ] {
        assert_eq!(answer(&body, text), text);
    }
}

#[test]
fn an_empty_name_gets_the_prefix_unless_a_name_is_null() {
    for names in [json!({"#c": ""}), json!({"#b": "x", "#c": ""})] {
        let body = json!({"ExpressionAttributeNames": names});
        assert_eq!(answer(&body, EMPTY_NAME), prefixed(EMPTY_NAME));
    }
    for names in [json!({"#c": "", "#b": null}), json!({"#b": null, "#c": ""})] {
        let body = json!({"ExpressionAttributeNames": names});
        assert_eq!(answer(&body, EMPTY_NAME), EMPTY_NAME);
    }
}
