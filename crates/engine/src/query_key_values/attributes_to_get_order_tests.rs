// SPDX-License-Identifier: Apache-2.0

//! Tests for the place of the `AttributesToGet` name walk among the
//! request-time `Query` checks.

use serde_json::{Value, json};

use super::LIMIT_BELOW_ONE;
use super::tests::validate_query_request_body_and_names;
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
        message(validate_query_request_body_and_names(&with(json!([
            "a", "a"
        ]))))
        .as_deref(),
        Some(duplicate)
    );
    // Distinct names still meet the mix check.
    assert_eq!(
        message(validate_query_request_body_and_names(&with(json!([
            "a", "b"
        ]))))
        .as_deref(),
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
        message(validate_query_request_body_and_names(&legacy)).as_deref(),
        Some(duplicate)
    );
}

#[test]
fn a_bad_attributes_to_get_name_is_reported_ahead_of_every_parameter_mix() {
    // Recorded for the duplicate in the review of #2056 (Dec 2026): the
    // duplicate text, not the mix, for each row, also when the expression
    // does not parse. The empty and oversized names follow the same walk.
    let message_of = |body: Value| message(validate_query_request_body_and_names(&body)).unwrap();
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
        let got = message(validate_query_request_body_and_names(body)).unwrap_or_default();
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
        message(validate_query_request_body_and_names(&limit)).as_deref(),
        Some(LIMIT_BELOW_ONE)
    );
    let mut rcc = kce.clone();
    rcc["ReturnConsumedCapacity"] = json!("bad");
    assert_eq!(
        message(validate_query_request_body_and_names(&rcc)).as_deref(),
        Some(one_error(RCC_BAD).as_str())
    );
    // Without them the same body answers the duplicate.
    assert!(
        message(validate_query_request_body_and_names(&kce))
            .unwrap_or_default()
            .ends_with("Duplicate value in attribute name: a")
    );
}

/// The call ahead of the IAM decision, with the default limits.
fn before_iam(body: &Value) -> Option<String> {
    message(super::validate_query_request_body(
        body,
        &extenddb_core::limits::LimitsConfig::default(),
    ))
}

const DUPLICATE: &str =
    "One or more parameter values were invalid: Duplicate value in attribute name: a";

#[test]
fn a_body_main_refused_ahead_of_the_iam_decision_is_still_refused_there_with_the_name() {
    // Each body is refused ahead of the IAM decision with a good list
    // (main's answer). With the list the answer is the name, as DynamoDB
    // answers the name ahead of the mix.
    let k = json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}});
    let bad_number =
        json!({"b": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}});
    let kce = json!({"KeyConditionExpression": "pk = :k",
                     "ExpressionAttributeValues": {":k": {"S": "x"}}});
    let rows = [
        ("parameter mix", {
            let mut b = kce.clone();
            b["ProjectionExpression"] = json!("b");
            b
        }),
        (
            "KeyConditions number",
            json!({"KeyConditions": {"pk": {
            "ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}}}),
        ),
        ("ExpressionAttributeValues number beside the mix", {
            let mut b = kce.clone();
            b["ProjectionExpression"] = json!("b");
            b["ExpressionAttributeValues"][":n"] = json!({"N": "abc"});
            b
        }),
        ("ExpressionAttributeValues number", {
            let mut b = kce.clone();
            b["ExpressionAttributeValues"][":n"] = json!({"N": "abc"});
            b
        }),
        ("ExpressionAttributeNames key", {
            let mut b = json!({"KeyConditions": k});
            b["ExpressionAttributeNames"] = json!({"x": "a"});
            b
        }),
        (
            "QueryFilter number",
            json!({"KeyConditions": k, "QueryFilter": bad_number}),
        ),
    ];
    for (label, mut body) in rows {
        body["TableName"] = json!("t");
        // Main refuses the body with a list of good names: no name check
        // runs ahead of the IAM decision on main.
        body["AttributesToGet"] = json!(["a", "b"]);
        assert!(
            before_iam(&body).is_some(),
            "main refuses this body: {label}"
        );
        body["AttributesToGet"] = json!(["a", "a"]);
        assert_eq!(before_iam(&body).as_deref(), Some(DUPLICATE), "{label}");
        body["AttributesToGet"] = json!(["a", "", "a"]);
        assert_eq!(
            before_iam(&body).as_deref(),
            Some("Empty attribute name"),
            "{label}"
        );
    }
}

#[test]
fn a_body_whose_only_fault_is_the_name_is_left_to_the_handler() {
    let k = json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}});
    let legacy = json!({"TableName": "t", "KeyConditions": k, "AttributesToGet": ["a", "a"]});
    // Nothing before the IAM decision; the handler's call answers the name.
    assert_eq!(before_iam(&legacy), None);
    assert_eq!(
        message(validate_query_request_body_and_names(&legacy)).as_deref(),
        Some(DUPLICATE)
    );
    let mut empty_name = legacy.clone();
    empty_name["AttributesToGet"] = json!([""]);
    assert_eq!(before_iam(&empty_name), None);
    // A good list passes both.
    let mut good = legacy.clone();
    good["AttributesToGet"] = json!(["a", "b"]);
    assert_eq!(before_iam(&good), None);
    // `Limit` 0 comes before the name in the call ahead of the IAM decision.
    let mut limit = legacy;
    limit["Limit"] = json!(0);
    assert_eq!(before_iam(&limit).as_deref(), Some(LIMIT_BELOW_ONE));
}

#[test]
fn a_repeat_in_a_list_of_468_or_more_names_is_reported_ahead_of_the_mix() {
    // DynamoDB answered the duplicate for 468, 2001 and 5001 names (measured
    // in us-east-1, 2026-12-11 and 2026-12-12). The walk does not stop at the
    // length of the placeholder text.
    for count in [468_usize, 2001, 5001] {
        // `count - 1` names and the repeat of the first one: `count` in all.
        let mut names: Vec<String> = (0..count - 1).map(|i| format!("n{i}")).collect();
        names.push("n0".to_owned());
        let body = json!({
            "TableName": "t",
            "KeyConditionExpression": "pk = :k",
            "ExpressionAttributeValues": {":k": {"S": "x"}},
            "AttributesToGet": names,
        });
        assert_eq!(
            message(validate_query_request_body_and_names(&body)).as_deref(),
            Some(
                "One or more parameter values were invalid: Duplicate value in attribute name: n0"
            ),
            "{count} names"
        );
    }
}
