// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty table name in `TransactWriteItems`, `BatchGetItem` and
//! `BatchWriteItem`: the gate answers it with the member's lower bound, ahead
//! of the name faults it answers itself, and lists it with the names over
//! 1024 characters. Each row is the service's answer, measured in us-east-1
//! on 2026-12-24, each request sent twice, except that `BatchGetItem` listed
//! an empty key and a key over 1024 characters in either order and the gate
//! lists them sorted.

use serde_json::{Value, json};

use super::check_table_name_chars;
use extenddb_core::error::DynamoDbError;

const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";
const AT_MOST_1024: &str = "Member must have length less than or equal to 1024";
const ARN_AB: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/ab";
/// A table ARN that the ARN rules refuse: its resource is not a table.
const ARN_BACKUP: &str = "arn:aws:dynamodb:us-east-1:123456789012:backup/ab";

fn message(operation: &str, input: &Value) -> Option<String> {
    match check_table_name_chars(operation, input, "123456789012", "us-east-1") {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

fn clauses(faults: &[(&str, &str)]) -> Option<String> {
    let parts: Vec<String> = faults
        .iter()
        .map(|(at, c)| format!("Value at '{at}' failed to satisfy constraint: {c}"))
        .collect();
    Some(extenddb_core::error::validation_errors_detected(&parts))
}

fn put(table: &str) -> Value {
    json!({ "Put": { "TableName": table, "Item": { "pk": { "S": "a" } } } })
}

#[test]
fn an_empty_transact_write_name_comes_first_and_is_listed_with_long_names() {
    let long = "a".repeat(1025);
    let check = json!({ "TableName": "", "Key": { "pk": { "S": "a" } },
        "ConditionExpression": "attribute_exists(pk)" });
    let rows = [
        (
            json!([put(""), put("bad name!")]),
            vec![("TransactItems.0.member.Put.TableName", AT_LEAST_ONE)],
        ),
        (
            json!([put("bad name!"), put("")]),
            vec![("TransactItems.1.member.Put.TableName", AT_LEAST_ONE)],
        ),
        (
            json!([put(""), put(ARN_BACKUP)]),
            vec![("TransactItems.0.member.Put.TableName", AT_LEAST_ONE)],
        ),
        (
            json!([put(""), put(ARN_AB)]),
            vec![("TransactItems.0.member.Put.TableName", AT_LEAST_ONE)],
        ),
        (
            json!([put(""), put("ab")]),
            vec![("TransactItems.0.member.Put.TableName", AT_LEAST_ONE)],
        ),
        (
            json!([put(""), {}]),
            vec![("TransactItems.0.member.Put.TableName", AT_LEAST_ONE)],
        ),
        (
            json!([put(&long), put("")]),
            vec![
                ("TransactItems.0.member.Put.TableName", AT_MOST_1024),
                ("TransactItems.1.member.Put.TableName", AT_LEAST_ONE),
            ],
        ),
        (
            json!([{ "Put": { "TableName": "", "Item": { "pk": { "S": "a" } } }, "ConditionCheck": check }]),
            vec![
                (
                    "TransactItems.0.member.ConditionCheck.TableName",
                    AT_LEAST_ONE,
                ),
                ("TransactItems.0.member.Put.TableName", AT_LEAST_ONE),
            ],
        ),
    ];
    for (items, faults) in rows {
        let input = json!({ "TransactItems": items });
        assert_eq!(
            message("TransactWriteItems", &input),
            clauses(&faults),
            "{input}"
        );
    }
}

#[test]
fn an_empty_request_items_key_comes_first_and_is_listed_with_long_keys() {
    let long = "a".repeat(1025);
    let long_at = format!("RequestItems.{long}");
    let empty = ("RequestItems.", AT_LEAST_ONE);
    for (operation, entry) in [
        ("BatchGetItem", json!({ "Keys": [{ "pk": { "S": "a" } }] })),
        (
            "BatchWriteItem",
            json!([{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }]),
        ),
    ] {
        let rows = [
            (vec!["", "bad name!"], vec![empty]),
            (vec!["bad name!", ""], vec![empty]),
            (vec!["", ARN_BACKUP], vec![empty]),
            (vec!["", ARN_AB], vec![empty]),
            (vec!["", "ab"], vec![empty]),
            (
                vec![long.as_str(), ""],
                vec![empty, (long_at.as_str(), AT_MOST_1024)],
            ),
        ];
        for (keys, faults) in rows {
            let map: serde_json::Map<String, Value> = keys
                .iter()
                .map(|k| ((*k).to_owned(), entry.clone()))
                .collect();
            let input = json!({ "RequestItems": map });
            assert_eq!(
                message(operation, &input),
                clauses(&faults),
                "{operation} {keys:?}"
            );
        }
    }
}

/// With no empty name the gate answers as before: a key over 1024 characters
/// alone goes on to the engine, and a name outside the pattern is refused
/// with the pattern.
#[test]
fn without_an_empty_name_the_gate_answers_as_before() {
    let long = "a".repeat(1025);
    for operation in ["BatchGetItem", "BatchWriteItem"] {
        let input = json!({ "RequestItems": { long.as_str(): {} } });
        assert_eq!(message(operation, &input), None, "{operation}");
    }
    let input = json!({ "TransactItems": [put(&long)] });
    assert_eq!(message("TransactWriteItems", &input), None);
    let input = json!({ "TransactItems": [put("abc"), put("bad name!")] });
    let m = message("TransactWriteItems", &input).expect("refused");
    assert!(m.contains("regular expression pattern"), "{m}");
}
