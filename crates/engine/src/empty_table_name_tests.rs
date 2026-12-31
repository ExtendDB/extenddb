// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty table name in `TransactWriteItems`, `BatchGetItem` and
//! `BatchWriteItem`, as the handlers answer it. Each row is the service's
//! answer, measured in us-east-1 on 2026-12-24 with each request sent twice,
//! except that `BatchGetItem` and `BatchWriteItem` listed an empty key and a
//! key over 1024 characters in either order and these checks list them
//! sorted. The
//! context's catalog is an empty in-memory database, so a request that
//! reached a table lookup would answer `ResourceNotFoundException`.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use crate::partiql::test_context::{block_on, context};

const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";
const AT_MOST_1024: &str = "Member must have length less than or equal to 1024";
const ENUM_FAULT: &str = "1 validation error detected: Value 'BAD' at 'returnConsumedCapacity' \
    failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]";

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
    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(2000)
    );
    let arn_at = format!("RequestItems.{arn}");
    let at = |n: usize, op: &str| format!("TransactItems.{n}.member.{op}.TableName");
    let eleven: Vec<Value> = (0..11).map(|_| put("")).collect();
    let ten_at: Vec<String> = (0..10).map(|n| at(n, "Put")).collect();
    let ten: Vec<(&str, &str)> = ten_at.iter().map(|l| (l.as_str(), AT_LEAST_ONE)).collect();
    let mut many_long = vec![("", keys())];
    let longs: Vec<String> = (0..11).map(|n| format!("{long}{n}")).collect();
    many_long.extend(longs.iter().map(|k| (k.as_str(), keys())));
    let many_long: serde_json::Map<String, Value> = many_long
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
    let mut sorted = longs.clone();
    sorted.sort();
    let long_ats: Vec<String> = sorted
        .iter()
        .take(9)
        .map(|k| format!("RequestItems.{k}"))
        .collect();
    let mut capped = vec![empty];
    capped.extend(long_ats.iter().map(|l| (l.as_str(), AT_MOST_1024)));
    let update = json!({ "TableName": "", "Key": key(), "UpdateExpression": "SET x = :v",
        "ExpressionAttributeValues": { ":v": { "S": "1" } } });
    let delete = json!({ "TableName": "", "Key": key() });
    vec![
        // An action's members in the order ConditionCheck, Delete, Put, Update.
        (
            "TransactWriteItems",
            twi(json!([{ "Put": { "TableName": "", "Item": key() }, "Delete": delete }])),
            clauses(&[(&at(0, "Delete"), AT_LEAST_ONE), put0]),
        ),
        (
            "TransactWriteItems",
            twi(
                json!([{ "Update": update, "Put": { "TableName": "", "Item": key() },
                "Delete": delete, "ConditionCheck": check }]),
            ),
            clauses(&[
                (&at(0, "ConditionCheck"), AT_LEAST_ONE),
                (&at(0, "Delete"), AT_LEAST_ONE),
                put0,
                (&at(0, "Update"), AT_LEAST_ONE),
            ]),
        ),
        // At most 10 clauses, the first in request order.
        (
            "TransactWriteItems",
            twi(Value::Array(eleven)),
            clauses(&ten),
        ),
        (
            "TransactWriteItems",
            twi(json!([{ "Put": { "TableName": arn, "Item": key() } }, put("")])),
            clauses(&[(&at(0, "Put"), AT_MOST_1024), put1]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": keys(), arn.as_str(): keys() } }),
            clauses(&[empty, (arn_at.as_str(), AT_MOST_1024)]),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "": write(), arn.as_str(): write() } }),
            clauses(&[empty, (arn_at.as_str(), AT_MOST_1024)]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": many_long }),
            clauses(&capped),
        ),
        // Ahead of a name outside the pattern, which the engine has no check
        // of its own for.
        (
            "TransactWriteItems",
            twi(json!([put(""), put("bad name!")])),
            clauses(&[put0]),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": keys(), "bad name!": keys() } }),
            clauses(&[empty]),
        ),
        (
            "BatchWriteItem",
            json!({ "RequestItems": { "": write(), "bad name!": write() } }),
            clauses(&[empty]),
        ),
        // TransactWriteItems checks its member bounds before it reads the
        // body, so the empty name comes ahead of an enum value outside its
        // set, as the service answers it.
        (
            "TransactWriteItems",
            json!({ "TransactItems": [put("")], "ReturnConsumedCapacity": "BAD" }),
            clauses(&[put0]),
        ),
        // Behind an enum value outside its set, which the engine refuses
        // while it reads the body. The server's table name gate answers the
        // empty name first, as the service does.
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": keys() }, "ReturnConsumedCapacity": "BAD" }),
            ENUM_FAULT.to_owned(),
        ),
        // Ahead of a projection fault, which the engine checks before the
        // names of a bad length.
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": { "Keys": [key()], "ProjectionExpression": "#z" } } }),
            clauses(&[empty]),
        ),
        // Listed with each empty AttributesToGet, after its entry's key
        // (measured 2026-12-31).
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": { "Keys": [key()], "AttributesToGet": [] },
                "abc": { "Keys": [key()], "AttributesToGet": [] } } }),
            clauses(&[
                empty,
                ("RequestItems..member.AttributesToGet", AT_LEAST_ONE),
                ("RequestItems.abc.member.AttributesToGet", AT_LEAST_ONE),
            ]),
        ),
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
