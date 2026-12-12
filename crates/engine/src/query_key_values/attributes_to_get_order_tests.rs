// SPDX-License-Identifier: Apache-2.0

//! Tests for the place of the `AttributesToGet` name walk among the
//! request-time `Query` checks.

use serde_json::{Value, json};

use super::LIMIT_BELOW_ONE;
use super::tests::validate_query_request_body;
use super::tests::{RCC_BAD, message, one_error};

#[test]
fn repeated_attributes_to_get_name_is_reported_ahead_of_the_parameter_mix() {
    // Recorded in the issue #1852 comment (Nov 2026): a Query with a
    // KeyConditionExpression and AttributesToGet ["a", "a"] answers the
    // duplicate text, not the mix.
    let duplicate =
        "One or more parameter values were invalid: Duplicate value in attribute name: a";
    let kce = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :k",
        "ExpressionAttributeValues": {":k": {"S": "x"}},
    });
    let with = |names: Value| {
        let mut body = kce.clone();
        body["AttributesToGet"] = names;
        body
    };
    assert_eq!(
        message(validate_query_request_body(&with(json!(["a", "a"])))).as_deref(),
        Some(duplicate)
    );
    // Distinct names still meet the mix check.
    assert_eq!(
        message(validate_query_request_body(&with(json!(["a", "b"])))).as_deref(),
        Some(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: {KeyConditionExpression}"
        )
    );
    // Legacy KeyConditions with the repeat, no mix: the duplicate text.
    let legacy = json!({
        "TableName": "t",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}},
        "AttributesToGet": ["a", "a"],
    });
    assert_eq!(
        message(validate_query_request_body(&legacy)).as_deref(),
        Some(duplicate)
    );
}

#[test]
fn a_bad_attributes_to_get_name_is_reported_ahead_of_every_parameter_mix() {
    // Recorded for the duplicate in the review of #2056 (Dec 2026): the
    // duplicate text, not the mix, for each row, also when the expression
    // does not parse. The empty and oversized names follow the same walk.
    let message_of = |body: Value| message(validate_query_request_body(&body)).unwrap();
    let rows = [
        json!({"KeyConditionExpression": "pk = :k", "ProjectionExpression": "b",
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k", "FilterExpression": "b = :k",
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k", "QueryFilter": {"b": {
               "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}},
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k", "ConditionalOperator": "AND",
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditionExpression": "pk = :k",
               "KeyConditions": {"pk": {"ComparisonOperator": "EQ",
               "AttributeValueList": [{"S": "x"}]}},
               "ExpressionAttributeValues": {":k": {"S": "x"}}}),
        json!({"KeyConditions": {"pk": {"ComparisonOperator": "EQ",
               "AttributeValueList": [{"S": "x"}]}}, "ProjectionExpression": "b"}),
        json!({"KeyConditions": {"pk": {"ComparisonOperator": "EQ",
               "AttributeValueList": [{"S": "x"}]}}, "FilterExpression": "b ="}),
        json!({"KeyConditionExpression": "pk =", "ProjectionExpression": "("}),
    ];
    let large = "m".repeat(65_536);
    let lists = [
        (
            json!(["a", "a"]),
            "One or more parameter values were invalid: Duplicate value in attribute name: a",
        ),
        (json!(["a", "", "a"]), "Empty attribute name"),
        (
            json!([large, "a", "a"]),
            "Attribute name is too large, must be less than 65536 bytes",
        ),
    ];
    for (names, text) in &lists {
        for (i, extra) in rows.iter().enumerate() {
            let mut body = extra.clone();
            body["TableName"] = json!("t");
            body["AttributesToGet"] = names.clone();
            assert_eq!(message_of(body.clone()), *text, "row {i}");
        }
    }
}

#[test]
fn an_unreadable_value_or_a_null_name_keeps_the_mix_ahead_of_a_repeat() {
    // Recorded in the review of #2056 (Dec 2026): both answer the mix text
    // first.
    let mix_start = "Can not use both expression and non-expression parameters in the same request";
    let rows = [
        json!({"TableName": "t", "KeyConditionExpression": "pk = :k",
               "ExpressionAttributeValues": {":k": {"N": "bob", "S": "x"}},
               "AttributesToGet": ["a", "a"]}),
        json!({"TableName": "t", "KeyConditionExpression": "pk = :k",
               "ExpressionAttributeNames": {"#n": null},
               "ExpressionAttributeValues": {":k": {"S": "x"}},
               "AttributesToGet": ["a", "a"]}),
    ];
    for (i, body) in rows.iter().enumerate() {
        let got = message(validate_query_request_body(body)).unwrap_or_default();
        assert!(got.starts_with(mix_start), "row {i}: {got}");
    }
}

#[test]
fn limit_zero_and_a_bad_return_consumed_capacity_come_ahead_of_a_bad_name() {
    // `Limit` 0 and an invalid `ReturnConsumedCapacity` come before the name
    // walk, each beside the same repeat.
    let kce = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :k",
        "ExpressionAttributeValues": {":k": {"S": "x"}},
        "ProjectionExpression": "b",
        "AttributesToGet": ["a", "a"],
    });
    let mut limit = kce.clone();
    limit["Limit"] = json!(0);
    assert_eq!(
        message(validate_query_request_body(&limit)).as_deref(),
        Some(LIMIT_BELOW_ONE)
    );
    let mut rcc = kce.clone();
    rcc["ReturnConsumedCapacity"] = json!("bad");
    assert_eq!(
        message(validate_query_request_body(&rcc)).as_deref(),
        Some(one_error(RCC_BAD).as_str())
    );
    // Without them the same body answers the duplicate.
    assert!(
        message(validate_query_request_body(&kce))
            .unwrap_or_default()
            .ends_with("Duplicate value in attribute name: a")
    );
}

#[test]
fn the_call_ahead_of_the_iam_decision_leaves_a_bad_name_and_what_follows_to_the_handler() {
    use extenddb_core::limits::LimitsConfig;

    let limits = LimitsConfig::default();
    let before_iam = |body: &Value| message(super::validate_query_request_body(body, &limits));
    let kce = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :k",
        "ExpressionAttributeValues": {":k": {"S": "x"}},
    });
    let mut repeat = kce.clone();
    repeat["AttributesToGet"] = json!(["a", "a"]);
    let mut empty_name = kce.clone();
    empty_name["AttributesToGet"] = json!([""]);
    // The mix that follows the name is not answered here, and neither is the
    // name: both wait for the handler.
    assert_eq!(before_iam(&repeat), None);
    assert_eq!(before_iam(&empty_name), None);
    assert!(message(validate_query_request_body(&repeat)).is_some());
    // A good list keeps the mix refusal ahead of the IAM decision, as on main.
    let mut good = kce;
    good["AttributesToGet"] = json!(["a", "b"]);
    assert!(
        before_iam(&good)
            .unwrap_or_default()
            .starts_with("Can not use both expression and non-expression parameters")
    );
    // `Limit` 0 comes before the name in the call ahead of the IAM decision.
    let mut limit = repeat;
    limit["Limit"] = json!(0);
    assert_eq!(before_iam(&limit).as_deref(), Some(LIMIT_BELOW_ONE));
}

#[test]
fn a_list_long_enough_to_exceed_the_expression_size_is_left_to_that_check() {
    // 5001 names with a repeat: the walk does not answer, so the mix refusal
    // answers, as on main.
    let mut names: Vec<String> = (0..5000).map(|i| format!("n{i}")).collect();
    names.push("n0".to_owned());
    let body = json!({
        "TableName": "t",
        "KeyConditionExpression": "pk = :k",
        "ExpressionAttributeValues": {":k": {"S": "x"}},
        "AttributesToGet": names,
    });
    assert!(
        message(validate_query_request_body(&body))
            .unwrap_or_default()
            .starts_with("Can not use both expression and non-expression parameters")
    );
}
