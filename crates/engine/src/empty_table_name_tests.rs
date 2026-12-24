// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty table name in `TransactWriteItems`, `BatchGetItem` and
//! `BatchWriteItem`, as the handlers answer it. Each row is the service's
//! answer, measured in us-east-1 on 2026-12-24 with each request sent twice,
//! except that `BatchGetItem` listed an empty key and a key over 1024
//! characters in either order and these checks list them sorted. The
//! context's catalog is an empty in-memory database, so a request that
//! reached a table lookup would answer `ResourceNotFoundException`.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use crate::partiql::test_context::{block_on, context};

const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";
const AT_MOST_1024: &str = "Member must have length less than or equal to 1024";

fn clauses(faults: &[(&str, &str)]) -> String {
    let parts: Vec<String> = faults
        .iter()
        .map(|(at, c)| format!("Value at '{at}' failed to satisfy constraint: {c}"))
        .collect();
    extenddb_core::error::validation_errors_detected(&parts)
}

fn key() -> Value {
    json!({ "pk": { "S": "a" } })
}

fn put(table: &str) -> Value {
    json!({ "Put": { "TableName": table, "Item": key() } })
}

fn rows() -> Vec<(&'static str, Value, String)> {
    let long = "a".repeat(1025);
    let long_at = format!("RequestItems.{long}");
    let put0 = ("TransactItems.0.member.Put.TableName", AT_LEAST_ONE);
    let put1 = ("TransactItems.1.member.Put.TableName", AT_LEAST_ONE);
    let empty = ("RequestItems.", AT_LEAST_ONE);
    let twi = |items: Value| json!({ "TransactItems": items });
    let check =
        json!({ "TableName": "", "Key": key(), "ConditionExpression": "attribute_exists(pk)" });
    let keys = || json!({ "Keys": [key()] });
    let write = || json!([{ "PutRequest": { "Item": key() } }]);
    vec![
        (
            "TransactWriteItems",
            twi(json!([put("")])),
            clauses(&[put0]),
        ),
        (
            "TransactWriteItems",
            twi(json!([put("abc"), put("")])),
            clauses(&[put1]),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Delete": { "TableName": "", "Key": key() } }])),
            clauses(&[("TransactItems.0.member.Delete.TableName", AT_LEAST_ONE)]),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "ConditionCheck": check }])),
            clauses(&[(
                "TransactItems.0.member.ConditionCheck.TableName",
                AT_LEAST_ONE,
            )]),
        ),
        (
            "TransactWriteItems",
            twi(
                json!([{ "Update": { "TableName": "", "Key": key(), "UpdateExpression": "SET x = :v",
                "ExpressionAttributeValues": { ":v": { "S": "1" } } } }]),
            ),
            clauses(&[("TransactItems.0.member.Update.TableName", AT_LEAST_ONE)]),
        ),
        (
            "TransactWriteItems",
            twi(json!([put(""), put("")])),
            clauses(&[put0, put1]),
        ),
        (
            "TransactWriteItems",
            twi(json!([put("ab"), put("")])),
            clauses(&[put1]),
        ),
        (
            "TransactWriteItems",
            twi(json!([{}, put("")])),
            clauses(&[put1]),
        ),
        (
            "TransactWriteItems",
            twi(json!([put(""), put(&long)])),
            clauses(&[put0, ("TransactItems.1.member.Put.TableName", AT_MOST_1024)]),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Put": { "TableName": "", "Item": key() }, "ConditionCheck": check }])),
            clauses(&[
                (
                    "TransactItems.0.member.ConditionCheck.TableName",
                    AT_LEAST_ONE,
                ),
                put0,
            ]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": keys() } }),
            clauses(&[empty]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "abc": keys(), "": keys() } }),
            clauses(&[empty]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "ab": keys(), "": keys() } }),
            clauses(&[empty]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { long.as_str(): keys(), "": keys() } }),
            clauses(&[empty, (long_at.as_str(), AT_MOST_1024)]),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "": write() } }),
            clauses(&[empty]),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "ab": write(), "": write() } }),
            clauses(&[empty]),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { long.as_str(): write(), "": write() } }),
            clauses(&[empty, (long_at.as_str(), AT_MOST_1024)]),
        ),
    ]
}

#[test]
fn an_empty_table_name_is_refused_with_the_member_bound() {
    block_on(async {
        let ctx = context(None).await;
        for (op, body, want) in rows() {
            let row = format!("{op} {body}");
            match crate::dispatch(op, body, &ctx, "").await {
                Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, want, "{row}"),
                Err(other) => panic!("{row}: {other:?}"),
                Ok(_) => panic!("{row}: answered without an error"),
            }
        }
    });
}
