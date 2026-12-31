// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `TransactGetItems` rows of the table name gate, measured on the
//! service in us-east-1 on 2026-12-24, each request sent twice.

use serde_json::{Value, json};

use super::check_table_name_chars;
use extenddb_core::error::DynamoDbError;

const PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
const SHORT: &str = "Member must have length greater than or equal to 3";
const LONG: &str = "Member must have length less than or equal to 255";
const OWN: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/";

fn message(names: &[&str]) -> Option<String> {
    let items: Vec<Value> = names
        .iter()
        .map(|n| json!({ "Get": { "TableName": n, "Key": {} } }))
        .collect();
    let input = json!({ "TransactItems": items });
    match check_table_name_chars("TransactGetItems", &input, "123456789012", "us-east-1") {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

fn at(value: &str, n: usize, constraint: &str) -> String {
    format!(
        "Value '{value}' at 'transactItems.{n}.member.get.tableName' \
        failed to satisfy constraint: {constraint}"
    )
}

fn member(n: usize, constraint: &str) -> String {
    format!(
        "Value at 'TransactItems.{n}.member.Get.TableName' failed to satisfy constraint: {constraint}"
    )
}

fn detected(parts: &[String]) -> Option<String> {
    let plural = if parts.len() == 1 { "" } else { "s" };
    Some(format!(
        "{} validation error{plural} detected: {}",
        parts.len(),
        parts.join("; ")
    ))
}

#[test]
fn every_get_fault_is_listed_beside_a_pattern_or_arn_fault() {
    let n256 = "n".repeat(256);
    let arn = |segment: &str| format!("{OWN}{segment}");
    let arn_short = "Table name of ARN must have length greater than or equal to 3";
    let rows: Vec<(Vec<String>, Option<String>)> = vec![
        (
            vec!["ab".into(), "bad name".into()],
            detected(&[at("ab", 1, SHORT), at("bad name", 2, PATTERN)]),
        ),
        (
            vec!["bad name".into(), "bad!two".into()],
            detected(&[at("bad name", 1, PATTERN), at("bad!two", 2, PATTERN)]),
        ),
        (
            vec!["bad name".into(), n256.clone()],
            detected(&[at("bad name", 1, PATTERN), at(&n256, 2, LONG)]),
        ),
        // The pattern clause comes before the length clause of one name.
        (
            vec!["ab".into(), "a*".into()],
            detected(&[at("ab", 1, SHORT), at("a*", 2, PATTERN), at("a*", 2, SHORT)]),
        ),
        (
            vec!["bad name".into(), arn("ab")],
            detected(&[at("bad name", 1, PATTERN), at(&arn("ab"), 2, arn_short)]),
        ),
        (
            vec![n256.clone(), arn("a*")],
            detected(&[at(&n256, 1, LONG), at(&arn("a*"), 2, arn_short)]),
        ),
        (
            vec![
                "bad name".into(),
                "arn:aws:s3:us-east-1:123456789012:table/abc".into(),
            ],
            detected(&[
                at("bad name", 1, PATTERN),
                at(
                    "arn:aws:s3:us-east-1:123456789012:table/abc",
                    2,
                    "Invalid vendor code",
                ),
            ]),
        ),
        // A good ARN of another account adds nothing.
        (
            vec![
                "bad name".into(),
                "arn:aws:dynamodb:us-east-1:111122223333:table/abc".into(),
            ],
            detected(&[at("bad name", 1, PATTERN)]),
        ),
        // Bad lengths alone go on to the engine and the deployment's bounds.
        (vec!["ab".into(), "x".into()], None),
        (vec![String::new(), "ab".into()], None),
    ];
    for (names, expected) in rows {
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        assert_eq!(message(&names), expected, "{names:?}");
    }
}

#[test]
fn empty_names_and_names_over_1024_come_alone_beside_a_pattern_fault() {
    let a1025 = "a".repeat(1025);
    let empty = "Member must have length greater than or equal to 1";
    let over = "Member must have length less than or equal to 1024";
    assert_eq!(message(&["bad name", ""]), detected(&[member(1, empty)]));
    assert_eq!(
        message(&[&a1025, "bad name", ""]),
        detected(&[member(0, over), member(2, empty)])
    );
    // A table ARN over 1024 characters takes the member bound, of the
    // caller's account or another; one of 1024 keeps its ARN fault.
    for account in ["123456789012", "111122223333"] {
        let long = format!(
            "arn:aws:dynamodb:us-east-1:{account}:table/{}",
            "a".repeat(1100)
        );
        assert_eq!(message(&[&long]), detected(&[member(0, over)]));
        assert_eq!(message(&["bad name", &long]), detected(&[member(1, over)]));
        assert_eq!(message(&["ab", &long]), detected(&[member(1, over)]));
        assert_eq!(
            message(&[&long, ""]),
            detected(&[member(0, over), member(1, empty)])
        );
    }
    let at_bound = format!("{OWN}{}", "a".repeat(1024 - OWN.len()));
    assert_eq!(
        message(&[&at_bound]),
        detected(&[at(
            &at_bound,
            1,
            "Table name of ARN must have length less than or equal to 255"
        )])
    );
}

#[test]
fn a_get_with_no_table_name_keeps_the_index_of_the_others() {
    let input = json!({ "TransactItems": [
        { "Get": { "Key": {} } },
        { "Get": { "TableName": "bad name", "Key": {} } },
    ] });
    let m = check_table_name_chars("TransactGetItems", &input, "123456789012", "us-east-1");
    assert!(
        matches!(&m, Err(DynamoDbError::ValidationException(m))
            if Some(m.clone()) == detected(&[at("bad name", 2, PATTERN)])),
        "{m:?}"
    );
}

#[test]
fn more_than_100_gets_go_on_to_the_count_check() {
    let names = vec!["bad name"; 101];
    assert_eq!(message(&names), None);
    let names = vec!["bad name"; 100];
    assert!(message(&names).is_some_and(|m| m.starts_with("100 validation errors detected: ")));
}

#[test]
fn a_value_of_another_json_type_leaves_the_names_to_the_engine() {
    // Measured on 2026-12-30: each answers `SerializationException`.
    let get = |t: Value| json!({ "Get": { "TableName": t, "Key": {} } });
    let long = "a".repeat(1025);
    let bodies = [
        json!({ "TransactItems": [get(json!("")), get(json!("bad name")), get(json!(5))] }),
        json!({ "TransactItems": [get(json!(long)), get(json!("bad name")), get(json!(5))] }),
        json!({ "TransactItems": [get(json!("bad name")), get(json!(5))] }),
        json!({ "TransactItems": [
            { "Get": { "TableName": "bad name", "Key": {}, "ProjectionExpression": 5 } },
        ] }),
    ];
    for input in bodies {
        let m = check_table_name_chars("TransactGetItems", &input, "123456789012", "us-east-1");
        assert!(m.is_ok(), "{input} {m:?}");
    }
}

#[test]
fn a_null_value_does_not_pass_a_name_outside_the_pattern() {
    // Measured on 2026-12-31: each answers the pattern clause.
    for value in [
        json!({ "S": null }),
        json!({ "N": null }),
        json!({ "M": { "x": { "S": null } } }),
    ] {
        let odd = json!({ "Get": { "TableName": "abc", "Key": { "pk": value } } });
        let input = json!({ "TransactItems": [
            { "Get": { "TableName": "bad name", "Key": {} } }, odd,
        ] });
        let m = check_table_name_chars("TransactGetItems", &input, "123456789012", "us-east-1");
        assert!(
            matches!(&m, Err(DynamoDbError::ValidationException(t)) if t.contains("pattern")),
            "{input} {m:?}"
        );
    }
}
