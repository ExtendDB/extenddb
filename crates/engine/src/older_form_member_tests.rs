// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty `AttributesToGet`, an empty `Keys` and a table name of a bad
//! length in `GetItem` and `BatchGetItem`, beside a body the service reads in
//! its older form or not. Each row is the service's answer, measured in
//! us-east-1 on 2026-12-31, each request twice, except that a `RequestItems`
//! row quotes the key alone where the service quotes its rendering of the
//! whole map.

use serde_json::{Value, json};

use extenddb_core::error::{DynamoDbError, validation_errors_detected};

use crate::partiql::test_context::{block_on, context};

const LEN1: &str = "Member must have length greater than or equal to 1";
const LEN3: &str = "Member must have length greater than or equal to 3";
const LEN1024: &str = "Member must have length less than or equal to 1024";
const PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
const MAP_KEYS: &str = "Map keys must satisfy constraint: \
    [Member must have length less than or equal to 1024, \
    Member must have length greater than or equal to 1]";
const RCC: &str = "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]";
const TWO_TYPES_TEXT: &str = "Supplied AttributeValue has more than one datatypes set, \
    must contain exactly one of the supported datatypes";

fn quoted(value: &str, location: &str, clause: &str) -> String {
    format!("Value '{value}' at '{location}' failed to satisfy constraint: {clause}")
}

fn member(location: &str, clause: &str) -> String {
    format!("Value at '{location}' failed to satisfy constraint: {clause}")
}

fn list(clauses: &[String]) -> Option<String> {
    Some(validation_errors_detected(clauses))
}

fn rows() -> Vec<(&'static str, Value, Option<String>)> {
    let long = "z".repeat(1025);
    let key = json!({ "pk": { "S": "a" } });
    let two = json!({ "pk": { "S": "a", "N": "1" } });
    let quoting = json!({ "pk": { "SS": [TWO_TYPES_TEXT, TWO_TYPES_TEXT] } });
    let atg = member("AttributesToGet", LEN1);
    let atg_q = quoted("[]", "attributesToGet", LEN1);
    let rcc = quoted("BAD", "returnConsumedCapacity", RCC);
    let empty = [
        quoted("", "tableName", LEN3),
        quoted("", "tableName", PATTERN),
    ];
    let null_name =
        "Value null at 'tableName' failed to satisfy constraint: Member must not be null";
    let own_arn = "arn:aws:dynamodb:us-east-1:000000000000:table/okname";
    let map = |table: &str| quoted(table, "requestItems", MAP_KEYS);
    let keys_q = |table: &str| quoted("[]", &format!("requestItems.{table}.member.keys"), LEN1);
    let atg_bq = |table: &str| {
        quoted(
            "[]",
            &format!("requestItems.{table}.member.attributesToGet"),
            LEN1,
        )
    };
    let g = |body: Value| ("GetItem", body);
    let b = |items: Value| ("BatchGetItem", json!({ "RequestItems": items }));
    let rows = [
        (
            g(json!({ "TableName": "", "Key": key, "AttributesToGet": [] })),
            list(&[atg.clone(), member("TableName", LEN1)]),
        ),
        (
            g(
                json!({ "TableName": "", "Key": { "pk": { "NULL": "true" } }, "AttributesToGet": [] }),
            ),
            list(&[empty[0].clone(), empty[1].clone(), atg_q.clone()]),
        ),
        (
            g(json!({ "TableName": "okname", "Key": { "pk": null }, "AttributesToGet": [] })),
            list(std::slice::from_ref(&atg_q)),
        ),
        (
            g(
                json!({ "TableName": "okname", "Key": key, "ConsistentRead": "true", "AttributesToGet": [] }),
            ),
            list(std::slice::from_ref(&atg_q)),
        ),
        (
            g(
                json!({ "TableName": "", "Key": { "pk": {} }, "AttributesToGet": [],
                   "ReturnConsumedCapacity": "BAD" }),
            ),
            list(&[
                empty[0].clone(),
                empty[1].clone(),
                atg_q.clone(),
                rcc.clone(),
            ]),
        ),
        (
            g(json!({ "Key": key, "AttributesToGet": [] })),
            list(&[null_name.to_owned(), atg_q.clone()]),
        ),
        (
            g(json!({ "Key": { "pk": {} }, "AttributesToGet": [] })),
            list(&[null_name.to_owned(), atg_q.clone()]),
        ),
        (
            g(json!({ "TableName": "okname", "Key": quoting, "AttributesToGet": [] })),
            list(std::slice::from_ref(&atg)),
        ),
        (
            g(json!({ "TableName": "", "Key": quoting })),
            list(&[member("TableName", LEN1)]),
        ),
        (
            g(json!({ "TableName": "okname", "Key": { "pk": { "S": 1 } }, "AttributesToGet": [] })),
            None,
        ),
        (
            g(
                json!({ "TableName": "okname", "Key": key, "AttributesToGet": [],
                   "ReturnConsumedCapacity": "BAD" }),
            ),
            list(std::slice::from_ref(&atg)),
        ),
        (
            g(json!({ "TableName": long, "Key": { "pk": null }, "AttributesToGet": [] })),
            list(&[quoted(&long, "tableName", LEN1024), atg_q.clone()]),
        ),
        (
            g(
                json!({ "TableName": "okname", "Key": two, "AttributesToGet": [],
                   "ReturnConsumedCapacity": "BAD" }),
            ),
            list(&[atg_q.clone(), rcc]),
        ),
        (
            g(json!({ "TableName": "ab", "Key": key, "AttributesToGet": [] })),
            list(std::slice::from_ref(&atg)),
        ),
        (
            g(json!({ "TableName": "a b c", "Key": key, "AttributesToGet": [] })),
            list(std::slice::from_ref(&atg)),
        ),
        (
            g(json!({ "TableName": "a b c", "Key": { "pk": {} }, "AttributesToGet": [] })),
            list(&[quoted("a b c", "tableName", PATTERN), atg_q.clone()]),
        ),
        (
            g(json!({ "TableName": own_arn, "Key": key, "AttributesToGet": [] })),
            list(&[atg]),
        ),
        (
            g(json!({ "TableName": own_arn, "Key": { "pk": {} }, "AttributesToGet": [] })),
            list(&[atg_q]),
        ),
        (
            b(json!({ "": { "Keys": [quoting] } })),
            list(&[member("RequestItems.", LEN1)]),
        ),
        (
            b(
                json!({ "okname": { "Keys": [two], "AttributesToGet": [] }, "other": { "Keys": [] } }),
            ),
            list(&[atg_bq("okname"), keys_q("other")]),
        ),
        (
            b(json!({ "": { "Keys": [two] }, "other": { "Keys": [] } })),
            list(&[map(""), keys_q("other")]),
        ),
        (
            b(json!({ "": { "Keys": [{ "pk": {} }] }, long.clone(): { "Keys": [{ "pk": {} }] } })),
            list(&[map("")]),
        ),
        (
            b(
                json!({ "aa": { "Keys": [{ "pk": {} }], "AttributesToGet": [] },
                   long.clone(): { "Keys": [key] } }),
            ),
            list(&[map(&long), atg_bq("aa")]),
        ),
        (
            b(json!({ "": { "Keys": [{ "pk": null }] } })),
            list(&[map("")]),
        ),
        (
            b(json!({ "": { "Keys": [{ "pk": { "BOOL": "true" } }] } })),
            list(&[map("")]),
        ),
        (
            b(json!({ "": { "Keys": [{ "pk": { "XX": "a" } }] } })),
            list(&[map("")]),
        ),
        (
            b(json!({ "okname": { "Keys": [quoting], "AttributesToGet": [] } })),
            list(&[member("RequestItems.okname.member.AttributesToGet", LEN1)]),
        ),
        (
            b(json!({ "okname": { "Keys": [two] }, "other": { "Keys": [] } })),
            list(&[keys_q("other")]),
        ),
        (
            b(json!({ "": { "Keys": [{ "pk": null }] }, "other": { "Keys": [] } })),
            list(&[map(""), keys_q("other")]),
        ),
    ];
    rows.into_iter()
        .map(|((op, body), want)| (op, body, want))
        .collect()
}

#[test]
fn the_older_form_lists_the_member_faults_as_the_service_does() {
    block_on(async {
        let ctx = context(None).await;
        for (op, body, expected) in rows() {
            let row = format!("{op} {body}");
            match (crate::dispatch(op, body, &ctx, "").await, expected) {
                (Err(DynamoDbError::ValidationException(m)), Some(want)) => {
                    assert_eq!(m, want, "{row}");
                }
                (Err(DynamoDbError::SerializationException(_)), None) => {}
                (Err(other), _) => panic!("{row}: {other:?}"),
                (Ok(_), _) => panic!("{row}: answered without an error"),
            }
        }
    });
}
