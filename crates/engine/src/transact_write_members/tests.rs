// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Rows measured on DynamoDB on 2026-12-24 (see the module comment).

use super::*;
use serde_json::json;

const TOKEN_LONG: &str = "Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length less than or equal to 36";
const TOKEN_EMPTY: &str = "Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1";
const ITEMS_EMPTY: &str = "Value at 'TransactItems' failed to satisfy constraint: Member must have length greater than or equal to 1";
const ITEMS_OVER: &str = "Value at 'TransactItems' failed to satisfy constraint: Member must have length less than or equal to 100";

fn check(body: &Value) -> Result<(), DynamoDbError> {
    check_transact_write_members(body, &LimitsConfig::default())
}

fn message(body: &Value) -> String {
    match check(body) {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

fn name(i: usize, member: &str, constraint: &str) -> String {
    format!(
        "Value at 'TransactItems.{i}.member.{member}.TableName' failed to satisfy constraint: {constraint}"
    )
}

fn put(table: &str) -> Value {
    json!({"Put": {"TableName": table, "Item": {"pk": {"S": "a"}}}})
}

#[test]
fn the_token_comes_first_and_beside_the_count() {
    let t37 = "a".repeat(37);
    assert_eq!(
        message(&json!({"TransactItems": [], "ClientRequestToken": ""})),
        format!("2 validation errors detected: {TOKEN_EMPTY}; {ITEMS_EMPTY}")
    );
    assert_eq!(
        message(&json!({"TransactItems": [], "ClientRequestToken": t37})),
        format!("2 validation errors detected: {TOKEN_LONG}; {ITEMS_EMPTY}")
    );
    let many: Vec<Value> = (0..101).map(|_| put("t")).collect();
    assert_eq!(
        message(&json!({"TransactItems": many, "ClientRequestToken": t37})),
        format!("2 validation errors detected: {TOKEN_LONG}; {ITEMS_OVER}")
    );
    assert_eq!(
        message(&json!({"TransactItems": []})),
        format!("1 validation error detected: {ITEMS_EMPTY}")
    );
}

#[test]
fn the_token_comes_ahead_of_the_enums() {
    let t37 = "a".repeat(37);
    for (member, token, clause) in [
        ("ReturnConsumedCapacity", t37.as_str(), TOKEN_LONG),
        ("ReturnConsumedCapacity", "", TOKEN_EMPTY),
        ("ReturnItemCollectionMetrics", t37.as_str(), TOKEN_LONG),
    ] {
        let body =
            json!({"TransactItems": [put("t")], member: "BOGUS", "ClientRequestToken": token});
        assert_eq!(
            message(&body),
            format!("1 validation error detected: {clause}")
        );
    }
    let body = json!({"TransactItems": [], "ReturnConsumedCapacity": "BOGUS"});
    assert_eq!(
        message(&body),
        format!("1 validation error detected: {ITEMS_EMPTY}")
    );
}

#[test]
fn names_of_the_member_bound_are_listed_in_member_order() {
    let long = |c: &str| c.repeat(1025);
    let both = json!({"TransactItems": [{
        "Put": {"TableName": long("a"), "Item": {"pk": {"S": "a"}}},
        "Delete": {"TableName": long("b"), "Key": {"pk": {"S": "a"}}}
    }], "ClientRequestToken": "a".repeat(37)});
    assert_eq!(
        message(&both),
        format!(
            "3 validation errors detected: {TOKEN_LONG}; {}; {}",
            name(0, "Delete", MEMBER_TOO_LONG),
            name(0, "Put", MEMBER_TOO_LONG)
        )
    );
    let two = json!({"TransactItems": [
        {"ConditionCheck": {"TableName": long("c"), "Key": {"pk": {"S": "a"}}, "ConditionExpression": "attribute_exists(pk)"}},
        {"Update": {"TableName": long("u"), "Key": {"pk": {"S": "a"}}, "UpdateExpression": "SET a = :v"}}
    ], "ClientRequestToken": ""});
    assert_eq!(
        message(&two),
        format!(
            "3 validation errors detected: {TOKEN_EMPTY}; {}; {}",
            name(0, "ConditionCheck", MEMBER_TOO_LONG),
            name(1, "Update", MEMBER_TOO_LONG)
        )
    );
    assert_eq!(
        message(&json!({"TransactItems": [put("")]})),
        format!(
            "1 validation error detected: {}",
            name(0, "Put", MEMBER_TOO_SHORT)
        )
    );
    let body = json!({"TransactItems": [put(&long("a"))], "ReturnConsumedCapacity": "BOGUS"});
    assert_eq!(
        message(&body),
        format!(
            "1 validation error detected: {}",
            name(0, "Put", MEMBER_TOO_LONG)
        )
    );
}

#[test]
fn ten_clauses_at_most() {
    let names: Vec<Value> = (0..12).map(|_| put(&"a".repeat(1025))).collect();
    let body = json!({"TransactItems": names, "ClientRequestToken": "a".repeat(37)});
    let expected: Vec<String> = std::iter::once(TOKEN_LONG.to_owned())
        .chain((0..9).map(|i| name(i, "Put", MEMBER_TOO_LONG)))
        .collect();
    assert_eq!(
        message(&body),
        format!("10 validation errors detected: {}", expected.join("; "))
    );
    let names: Vec<Value> = (0..101).map(|_| put(&"a".repeat(1025))).collect();
    let body = json!({"TransactItems": names, "ClientRequestToken": "a".repeat(37)});
    let expected: Vec<String> = [TOKEN_LONG.to_owned(), ITEMS_OVER.to_owned()]
        .into_iter()
        .chain((0..8).map(|i| name(i, "Put", MEMBER_TOO_LONG)))
        .collect();
    assert_eq!(
        message(&body),
        format!("10 validation errors detected: {}", expected.join("; "))
    );
}

#[test]
fn what_this_check_leaves_to_later_checks() {
    let t37 = "a".repeat(37);
    for body in [
        json!({"TransactItems": [put("ab")]}),
        json!({"TransactItems": [put("a*b")]}),
        json!({"TransactItems": [put("t")], "ClientRequestToken": "a".repeat(36)}),
        json!({"TransactItems": [put("t")], "ClientRequestToken": "\u{1F600}".repeat(19)}),
        json!({"TransactItems": [put("t")], "ReturnConsumedCapacity": "BOGUS"}),
        json!({"ClientRequestToken": 5}),
    ] {
        assert!(check(&body).is_ok(), "{body}");
    }
    // A member of the wrong JSON type answers its shape fault first.
    for body in [
        json!({"TransactItems": 5, "ClientRequestToken": t37}),
        json!({"TransactItems": [], "ClientRequestToken": 5}),
        json!({"TransactItems": [], "ReturnConsumedCapacity": 5}),
    ] {
        assert!(
            matches!(check(&body), Err(DynamoDbError::SerializationException(_))),
            "{body}"
        );
    }
}

#[test]
fn the_member_bound_counts_code_points_and_takes_table_arns() {
    let one =
        |table: &str| json!({"TransactItems": [put(table)], "ClientRequestToken": "a".repeat(37)});
    let token_alone = format!("1 validation error detected: {TOKEN_LONG}");
    let with_name = format!(
        "2 validation errors detected: {TOKEN_LONG}; {}",
        name(0, "Put", MEMBER_TOO_LONG)
    );
    let arn = |n: usize| {
        format!(
            "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
            "a".repeat(n)
        )
    };
    // 1024 code points pass, 1025 are listed, whatever their bytes.
    assert_eq!(message(&one(&"a".repeat(1024))), token_alone);
    assert_eq!(message(&one(&"a".repeat(1025))), with_name);
    assert_eq!(message(&one(&"\u{e9}".repeat(1024))), token_alone);
    assert_eq!(message(&one(&"\u{e9}".repeat(1025))), with_name);
    // A table ARN counts like a bare name, valid or not.
    assert_eq!(message(&one(&arn(978))), token_alone);
    assert_eq!(message(&one(&arn(979))), with_name);
    assert_eq!(
        message(&one(&format!("arn:{}", "a".repeat(1021)))),
        with_name
    );
    assert_eq!(
        message(&json!({"TransactItems": [put(&arn(1100))]})),
        format!(
            "1 validation error detected: {}",
            name(0, "Put", MEMBER_TOO_LONG)
        )
    );
    let body = json!({"TransactItems": [put(""), put(&arn(1100))]});
    assert_eq!(
        message(&body),
        format!(
            "2 validation errors detected: {}; {}",
            name(0, "Put", MEMBER_TOO_SHORT),
            name(1, "Put", MEMBER_TOO_LONG)
        )
    );
    // A deployment whose maximum is above 1024 can create such names.
    let limits = LimitsConfig {
        max_table_name_length: 2000,
        ..LimitsConfig::default()
    };
    let body = json!({"TransactItems": [put(&"a".repeat(1025))]});
    assert!(check_transact_write_members(&body, &limits).is_ok());
}

#[test]
fn the_other_action_shapes() {
    let t37 = "a".repeat(37);
    // An action with no operation is left to the later check.
    assert_eq!(
        message(&json!({"TransactItems": [{}], "ClientRequestToken": t37})),
        format!("1 validation error detected: {TOKEN_LONG}")
    );
    assert!(check(&json!({"TransactItems": [{}]})).is_ok());
    let both = json!({"TransactItems": [{
        "Update": {"TableName": "u".repeat(1025), "Key": {"pk": {"S": "a"}}, "UpdateExpression": "SET a = :v"},
        "ConditionCheck": {"TableName": "c".repeat(1025), "Key": {"pk": {"S": "a"}}, "ConditionExpression": "attribute_exists(pk)"}
    }]});
    assert_eq!(
        message(&both),
        format!(
            "2 validation errors detected: {}; {}",
            name(0, "ConditionCheck", MEMBER_TOO_LONG),
            name(0, "Update", MEMBER_TOO_LONG)
        )
    );
    let names: Vec<Value> = (0..100).map(|_| put(&"a".repeat(1025))).collect();
    let expected: Vec<String> = (0..10).map(|i| name(i, "Put", MEMBER_TOO_LONG)).collect();
    assert_eq!(
        message(&json!({"TransactItems": names})),
        format!("10 validation errors detected: {}", expected.join("; "))
    );
}
