// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The text each operation gives for a set that holds a member twice.
//! Measured on the service in us-east-1 on 2026-11-22, each request twice,
//! on a table keyed on `pk` (S). `PutItem` (an item at any depth),
//! `UpdateItem` and `DeleteItem` put `1 validation error detected: ` ahead of
//! a text that lists the members sorted, and `TransactWriteItems`, `Query`
//! and `Scan` give that text as it is. Every operation lists the members as
//! sent for a `BS` with a member that only the second reading decodes. The
//! answers come ahead of the table lookup, so the rows send each request
//! through [`dispatch`] with no table.
//!
//! The `R` rows were measured on 2026-11-25 in the same way, on a table that
//! does not exist. A `GetItem`, `BatchGetItem` or `TransactGetItems` key, and
//! a `Query` `ExclusiveStartKey` or `KeyConditions` value, give the sorted
//! text as it is. A `DeleteItem` key and a `PutItem` `Expected` value give it
//! after the prefix.
//!
//! `BatchWriteItem` gives the texts of `TransactWriteItems`, in an item (O5,
//! O13, and R17 to R19 with a set in an `M`, in an `L` and a `BS`) and in a
//! `DeleteRequest` key (R10), and lists the members of the `BS` of O18 as
//! sent (measured on 2027-01-02 in the same way, on a table that does not
//! exist).
//!
//! The rows R13 to R15 were measured on 2026-12-02 in the same way, and R16
//! on 2026-12-03, and R13 again on 2027-01-02. A set in a member beside
//! `Item` that `PutRequest` does not model is not read (R13). An `SS` lists a
//! control character and a combining mark as Rust's `Debug` prints them
//! (R14, R15). So it lists DEL,
//! U+0085, U+200D, U+2028, U+202E and U+FFFF, and an apostrophe, a CJK
//! character and an emoji as they are (R16).
//!
//! The `L` rows were measured on 2027-01-02 in the same way. A JSON null
//! `Expected` entry, or a value with a member beside its type descriptor in
//! `ExpressionAttributeValues`, makes the service read the request in its
//! later pass. There it lists the members of an `SS` or a `BS` as sent, gives
//! an `NS` `Input collection contains duplicates`, puts no prefix ahead of
//! the text, and names a fault of `ExpressionAttributeValues` with its key.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use super::padding_tests::context;
use crate::dispatch;

const TABLE: &str = "keyed-on-s";

/// The code and the message of the service's answer.
type Answer = (&'static str, String);

fn invalid(text: &str) -> Answer {
    (
        "ValidationException",
        format!("One or more parameter values were invalid: {text}"),
    )
}

fn single_write(text: &str) -> Answer {
    let (code, message) = invalid(text);
    (code, format!("1 validation error detected: {message}"))
}

/// An item with `value` in `s`.
fn item(value: &Value) -> Value {
    json!({"pk": {"S": "k"}, "s": value})
}

fn update(value: &Value) -> Value {
    json!({"TableName": TABLE, "Key": {"pk": {"S": "k"}}, "UpdateExpression": "SET s = :v",
           "ExpressionAttributeValues": {":v": value}})
}

fn batch(value: &Value) -> Value {
    batch_item(item(value))
}

fn batch_item(item: Value) -> Value {
    json!({"RequestItems": {TABLE: [{"PutRequest": {"Item": item}}]}})
}

fn transact(action: &str, request: &Value) -> Value {
    json!({"TransactItems": [{action: request}]})
}

#[tokio::test]
async fn each_operation_gives_its_duplicates_text() {
    let ss = json!({"SS": ["b", "a", "b"]});
    let ns = json!({"NS": ["1", "1.0"]});
    let bs = json!({"BS": ["Yg==", "YQ==", "Yg"]});
    let second = json!({"BS": ["Y=Q=", "YQ==", "//Q="]});
    let sorted_ss = r#"Input collection ["a", "b", "b"] contains duplicates."#;
    let sorted_bs = r#"Input collection ["YQ==","Yg==","Yg=="]of type BS contains duplicates."#;
    let no_list = "Input collection contains duplicates.";
    let second_bs = "Input collection [//Q=, YQ==, //Q=]of type BS contains duplicates.";
    let put = |item: Value| json!({"TableName": TABLE, "Item": item});
    let transact_put = |value: &Value| transact("Put", &put(item(value)));
    let key = json!({"pk": ss});
    let as_sent_ss = "Input collection [b, a, b] contains duplicates.";
    let bare_ns = (
        "ValidationException",
        "Input collection contains duplicates".to_owned(),
    );
    // `Expected` with a JSON null entry, and `:x` with a member beside its
    // type descriptor, start the later pass.
    let later = |mut body: Value| {
        body["Expected"] = json!({"e": null});
        body
    };
    let beside = |value: &Value| {
        json!({"TableName": TABLE, "Key": {"pk": {"S": "k"}}, "UpdateExpression": "SET s = :v",
               "ExpressionAttributeValues": {":v": value, ":x": {"S": "x", "foo": "1"}}})
    };
    let keyed = |text: &str| {
        let text = format!("ExpressionAttributeValues contains invalid value: {text} for key :v");
        ("ValidationException", text)
    };
    #[rustfmt::skip]
    let rows: [(&str, &str, Value, Answer); 43] = [
        ("O1", "UpdateItem", update(&ss), single_write(sorted_ss)),
        ("O2", "UpdateItem", update(&bs), single_write(sorted_bs)),
        ("O3", "UpdateItem", update(&ns), single_write(no_list)),
        ("O4", "UpdateItem", json!({"TableName": TABLE, "Key": {"pk": {"S": "k"}},
                                    "AttributeUpdates": {"s": {"Action": "PUT", "Value": ss}}}),
         single_write(sorted_ss)),
        ("O5", "BatchWriteItem", batch(&ss), invalid(sorted_ss)),
        ("O6", "TransactWriteItems", transact_put(&ss), invalid(sorted_ss)),
        ("O7", "Query", json!({"TableName": TABLE, "KeyConditionExpression": "pk = :k",
                               "FilterExpression": "s = :v",
                               "ExpressionAttributeValues": {":k": {"S": "x"}, ":v": ss}}),
         invalid(sorted_ss)),
        ("O8", "Scan", json!({"TableName": TABLE, "FilterExpression": "s = :v",
                              "ExpressionAttributeValues": {":v": bs}}),
         invalid(sorted_bs)),
        ("O9", "PutItem", put(json!({"pk": {"S": "k"}, "m": {"M": {"s": ss}}})), single_write(sorted_ss)),
        ("O10", "PutItem", put(json!({"pk": {"S": "k"}, "l": {"L": [bs]}})), single_write(sorted_bs)),
        ("O11", "DeleteItem", json!({"TableName": TABLE, "Key": {"pk": {"S": "k"}},
                                     "ConditionExpression": "s = :v",
                                     "ExpressionAttributeValues": {":v": ns}}),
         single_write(no_list)),
        // `a` and `b` stand for the service's `s` and `n`: they come in this
        // order whether or not the build keeps the order of a JSON map.
        ("O12", "PutItem", put(json!({"pk": {"S": "k"}, "a": ss, "b": ns})), single_write(sorted_ss)),
        ("O13", "BatchWriteItem", batch(&ns), invalid(no_list)),
        ("O14", "BatchWriteItem", batch(&bs),
         ("SerializationException",
          "Base64 encoded length is expected a multiple of 4 bytes but found: 2".to_owned())),
        ("O15", "TransactWriteItems", transact("Update", &update(&ss)), invalid(sorted_ss)),
        ("O16", "TransactWriteItems", transact_put(&ns), invalid(no_list)),
        ("O17", "TransactWriteItems", transact_put(&bs), invalid(sorted_bs)),
        ("O18", "BatchWriteItem", batch(&second), invalid(second_bs)),
        ("P1", "PutItem", put(item(&second)), invalid(second_bs)),
        ("R1", "PutItem", put(item(&json!({"SS": ["b", "a", "b", "d", "c"]}))),
         single_write(r#"Input collection ["a", "b", "b", "d", "c"] contains duplicates."#)),
        ("R2", "PutItem", put(item(&json!({"SS": ["\"", "\\", "\""]}))),
         single_write(r#"Input collection ["\"", "\\", "\""] contains duplicates."#)),
        ("R3", "GetItem", json!({"TableName": TABLE, "Key": key}), invalid(sorted_ss)),
        ("R4", "BatchGetItem", json!({"RequestItems": {TABLE: {"Keys": [key]}}}), invalid(sorted_ss)),
        ("R5", "TransactGetItems", transact("Get", &json!({"TableName": TABLE, "Key": key})),
         invalid(sorted_ss)),
        ("R6", "DeleteItem", json!({"TableName": TABLE, "Key": key}), single_write(sorted_ss)),
        ("R7", "Query", json!({"TableName": TABLE, "KeyConditionExpression": "pk = :k",
                               "ExpressionAttributeValues": {":k": {"S": "x"}},
                               "ExclusiveStartKey": key}),
         invalid(sorted_ss)),
        ("R8", "Query", json!({"TableName": TABLE, "KeyConditions": {"pk": {
                                   "ComparisonOperator": "EQ", "AttributeValueList": [ss]}}}),
         invalid(sorted_ss)),
        ("R9", "PutItem", json!({"TableName": TABLE, "Item": {"pk": {"S": "k"}},
                                 "Expected": {"s": {"Value": ss}}}),
         single_write(sorted_ss)),
        ("R10", "BatchWriteItem", json!({"RequestItems": {TABLE: [{"DeleteRequest": {"Key": key}}]}}),
         invalid(sorted_ss)),
        ("R13", "BatchWriteItem",
         json!({"RequestItems": {TABLE: [{"PutRequest": {"A": {"SS": ["q", "q"]}, "Item": item(&ss)}}]}}),
         invalid(sorted_ss)),
        ("R14", "PutItem", put(item(&json!({"SS": ["\t", "\n", "\u{1}", "\0", "\t"]}))),
         single_write(r#"Input collection ["\0", "\u{1}", "\t", "\n", "\t"] contains duplicates."#)),
        ("R15", "PutItem", put(item(&json!({"SS": ["\u{301}", "a\u{301}", "\u{301}"]}))),
         single_write(r#"Input collection ["a\u{301}", "\u{301}", "\u{301}"] contains duplicates."#)),
        ("R16", "PutItem",
         put(item(&json!({"SS": ["\u{2028}", "\u{85}", "\u{7f}", "\u{200d}", "\u{202e}", "\u{ffff}",
                                 "\u{1f600}", "'", "\u{4e2d}", "\u{2028}"]}))),
         single_write(concat!(r#"Input collection ["'", "\u{7f}", "\u{85}", "\u{200d}", "\u{2028}", "#,
                              r#""\u{202e}", "中", "\u{ffff}", "😀", "\u{2028}"] contains duplicates."#))),
        ("R17", "BatchWriteItem", batch_item(json!({"pk": {"S": "k"}, "m": {"M": {"s": ss}}})),
         invalid(sorted_ss)),
        ("R18", "BatchWriteItem", batch_item(json!({"pk": {"S": "k"}, "l": {"L": [ss]}})),
         invalid(sorted_ss)),
        ("R19", "BatchWriteItem",
         batch_item(json!({"pk": {"S": "k"}, "b": {"BS": ["Yg==", "YQ==", "Yg=="]}})),
         invalid(sorted_bs)),
        ("LP1", "PutItem", later(put(item(&ss))), invalid(as_sent_ss)),
        ("LP2", "PutItem", later(put(item(&json!({"BS": ["Yg==", "YQ==", "Yg=="]})))),
         invalid("Input collection [Yg==, YQ==, Yg==]of type BS contains duplicates.")),
        ("LP3", "PutItem", later(put(item(&ns))), bare_ns.clone()),
        ("LP5", "DeleteItem", later(json!({"TableName": TABLE, "Key": key})), invalid(as_sent_ss)),
        ("LK1", "UpdateItem", beside(&ss), keyed(&invalid(as_sent_ss).1)),
        ("LK2", "UpdateItem", beside(&ns), keyed(&bare_ns.1)),
        ("LK4", "TransactWriteItems", transact("Update", &beside(&ss)), keyed(&invalid(as_sent_ss).1)),
    ];
    let (ctx, _dir) = context().await;
    let mut wrong = Vec::new();
    for (row, operation, body, want) in rows {
        let got = match dispatch(operation, body, &ctx, "").await {
            Err(DynamoDbError::ValidationException(message)) => ("ValidationException", message),
            Err(DynamoDbError::SerializationException(message)) => {
                ("SerializationException", message)
            }
            Err(other) => ("another error", format!("{other:?}")),
            Ok(_) => ("accepted", String::new()),
        };
        if got != want {
            wrong.push(format!("{row}: {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
