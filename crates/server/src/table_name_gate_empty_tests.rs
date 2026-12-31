// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty table name in `TransactWriteItems`, `BatchGetItem` and
//! `BatchWriteItem`: the gate answers it with the member's lower bound, ahead
//! of the name faults it answers itself, and lists it with the names over
//! 1024 characters. Each row is the service's answer, measured in us-east-1
//! on 2026-12-24, each request sent twice, except that `BatchGetItem` and
//! `BatchWriteItem` listed an empty key and a key over 1024 characters in
//! either order and the gate lists them sorted.

use serde_json::{Value, json};

use super::check_table_name_chars;
use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;

const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";
const AT_MOST_1024: &str = "Member must have length less than or equal to 1024";
const ARN_AB: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/ab";
/// A table ARN that the ARN rules refuse: its resource is not a table.
const ARN_BACKUP: &str = "arn:aws:dynamodb:us-east-1:123456789012:backup/ab";

/// The answer of the server's checks before authorization: for
/// `TransactWriteItems` the engine's member check runs ahead of the gate, as
/// in `authorize_request`.
fn message(operation: &str, input: &Value) -> Option<String> {
    let checked = if operation == "TransactWriteItems" {
        extenddb_engine::check_transact_write_members(input, &LimitsConfig::default())
    } else {
        Ok(())
    };
    match checked.and_then(|()| {
        check_table_name_chars(operation, input, "123456789012", "us-east-1", (3, 255))
    }) {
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

/// Each empty `BatchGetItem` `AttributesToGet` is listed after its entry's
/// key, beside an empty key only (measured 2026-12-31, each body twice).
#[test]
fn an_empty_attributes_to_get_is_listed_beside_an_empty_key() {
    let entry = json!({ "Keys": [{ "pk": { "S": "a" } }], "AttributesToGet": [] });
    let input = json!({ "RequestItems": { "": entry, "abc": entry } });
    let want = clauses(&[
        ("RequestItems.", AT_LEAST_ONE),
        ("RequestItems..member.AttributesToGet", AT_LEAST_ONE),
        ("RequestItems.abc.member.AttributesToGet", AT_LEAST_ONE),
    ]);
    assert_eq!(message("BatchGetItem", &input), want);
    let input = json!({ "RequestItems": { "abc": entry } });
    assert_eq!(message("BatchGetItem", &input), None);
    // A read that fails with another error, here an enum value, is no
    // serialization fault, so the gate still answers the empty key.
    let input = json!({ "RequestItems": { "": { "Keys": [{ "pk": { "S": "a" } }] } },
        "ReturnConsumedCapacity": "BAD" });
    assert_eq!(
        message("BatchGetItem", &input),
        clauses(&[("RequestItems.", AT_LEAST_ONE)])
    );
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
    let input = json!({ "TransactItems": [put("abc"), put("bad name!")] });
    let m = message("TransactWriteItems", &input).expect("refused");
    assert!(m.contains("regular expression pattern"), "{m}");
}

fn at(n: usize, op: &str) -> String {
    format!("TransactItems.{n}.member.{op}.TableName")
}

/// An action's members come in the order `ConditionCheck`, `Delete`, `Put`,
/// `Update`, for empty names and for names over 1024 characters beside a
/// name outside the pattern.
#[test]
fn the_members_of_one_action_are_listed_in_the_measured_order() {
    let (l, m, n) = ("a".repeat(1025), "b".repeat(1025), "c".repeat(1025));
    let key = json!({ "pk": { "S": "a" } });
    let check = |t: &str| json!({ "TableName": t, "Key": key, "ConditionExpression": "attribute_exists(pk)" });
    let update = |t: &str| {
        json!({ "TableName": t, "Key": key, "UpdateExpression": "SET x = :v",
        "ExpressionAttributeValues": { ":v": { "S": "1" } } })
    };
    let delete = |t: &str| json!({ "TableName": t, "Key": key });
    let item = |t: &str| json!({ "TableName": t, "Item": key });
    let (cc, del, put_at, upd) = (
        at(0, "ConditionCheck"),
        at(0, "Delete"),
        at(0, "Put"),
        at(0, "Update"),
    );
    let rows = [
        (
            json!([{ "Put": item(""), "Delete": delete("") }]),
            vec![
                (del.as_str(), AT_LEAST_ONE),
                (put_at.as_str(), AT_LEAST_ONE),
            ],
        ),
        (
            json!([{ "Update": update(""), "Put": item(""), "Delete": delete(""), "ConditionCheck": check("") }]),
            vec![
                (cc.as_str(), AT_LEAST_ONE),
                (del.as_str(), AT_LEAST_ONE),
                (put_at.as_str(), AT_LEAST_ONE),
                (upd.as_str(), AT_LEAST_ONE),
            ],
        ),
        (
            json!([{ "Put": item(&l), "Delete": delete(&m), "ConditionCheck": check(&n) }, put("bad name!")]),
            vec![
                (cc.as_str(), AT_MOST_1024),
                (del.as_str(), AT_MOST_1024),
                (put_at.as_str(), AT_MOST_1024),
            ],
        ),
        (
            json!([{ "Update": update(&l), "Put": item(&m) }, put("bad name!")]),
            vec![
                (put_at.as_str(), AT_MOST_1024),
                (upd.as_str(), AT_MOST_1024),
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

/// At most 10 clauses; a table ARN over 1024 characters beside an empty name;
/// and a value of another JSON type, which the handler answers first.
#[test]
fn the_list_is_capped_takes_long_arns_and_waits_for_a_type_fault() {
    let eleven: Vec<Value> = (0..11).map(|_| put("")).collect();
    let ten_at: Vec<String> = (0..10).map(|n| at(n, "Put")).collect();
    let ten: Vec<(&str, &str)> = ten_at.iter().map(|l| (l.as_str(), AT_LEAST_ONE)).collect();
    let input = json!({ "TransactItems": eleven });
    assert_eq!(message("TransactWriteItems", &input), clauses(&ten));

    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(2000)
    );
    let input = json!({ "TransactItems": [put(&arn), put("")] });
    let want = clauses(&[
        (at(0, "Put").as_str(), AT_MOST_1024),
        (at(1, "Put").as_str(), AT_LEAST_ONE),
    ]);
    assert_eq!(message("TransactWriteItems", &input), want);
    let arn_at = format!("RequestItems.{arn}");
    for (operation, entry) in [
        ("BatchGetItem", json!({ "Keys": [{ "pk": { "S": "a" } }] })),
        (
            "BatchWriteItem",
            json!([{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }]),
        ),
    ] {
        let input = json!({ "RequestItems": { "": entry, arn.as_str(): entry } });
        let want = clauses(&[
            ("RequestItems.", AT_LEAST_ONE),
            (arn_at.as_str(), AT_MOST_1024),
        ]);
        assert_eq!(message(operation, &input), want, "{operation}");
    }

    let typed = [
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": { "Keys": [{ "pk": { "S": "a" } }], "ConsistentRead": "x" } } }),
        ),
        (
            "BatchGetItem",
            json!({ "RequestItems": { "": { "Keys": "x" } } }),
        ),
        ("BatchWriteItem", json!({ "RequestItems": { "": "x" } })),
    ];
    for (operation, input) in typed {
        assert_eq!(message(operation, &input), None, "{operation} {input}");
    }
}
