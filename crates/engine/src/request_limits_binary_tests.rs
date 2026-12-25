// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A batch outside its counts that holds a `B` text or a `BS` member: the
//! service decodes each one while it reads the body, so a text it does not
//! decode is answered ahead of the count clause, in the order of the body
//! (measured 2026-12-25 in us-east-1, each body twice, on tables that do not
//! exist).

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use serde_json::{Value, json};
use std::borrow::Cow;

use super::check_request_item_counts;

const SHORT: &str = "Buffer is too short for base64 encoding";
const LENGTH_2: &str = "Base64 encoded length is expected a multiple of 4 bytes but found: 2";
const LENGTH_3: &str = "Base64 encoded length is expected a multiple of 4 bytes but found: 3";
const LAST: &str = "Invalid last non-pad Base64 character dectected";
const COUNT: &str = "count clause";

fn put(item: Value) -> Value {
    json!({"PutRequest": {"Item": item}})
}

/// An item whose attributes after its key are `attributes`.
fn item(attributes: Value) -> Value {
    let mut item = json!({"pk": {"S": "x"}});
    item.as_object_mut()
        .unwrap()
        .extend(attributes.as_object().unwrap().clone());
    item
}

/// A `BatchWriteItem` of 26 tables of one put, with the lists of `odd` at
/// their indexes.
fn tables(odd: &[(usize, Value)]) -> Value {
    let mut map = serde_json::Map::new();
    for i in 0..26 {
        let list = odd.iter().find(|(at, _)| *at == i).map_or_else(
            || json!([put(json!({"pk": {"S": "a"}}))]),
            |(_, v)| v.clone(),
        );
        map.insert(format!("t{i:02}"), list);
    }
    json!({ "RequestItems": map })
}

/// A write list of one put of an item whose `b` is the `B` text `text`.
fn put_b(text: &str) -> Value {
    json!([put(item(json!({"b": {"B": text}})))])
}

/// [`tables`] with one put of `item(attributes)` at t05.
fn one(attributes: Value) -> Value {
    tables(&[(5, json!([put(item(attributes))]))])
}

/// A `BatchGetItem` of 101 keys in one table, with `key` sixth.
fn keys(key: Value) -> Value {
    let mut keys: Vec<Value> = (0..101)
        .map(|i| json!({"pk": {"S": i.to_string()}}))
        .collect();
    keys[5] = key;
    json!({"RequestItems": {"t": {"Keys": keys}}})
}

/// A `BatchGetItem` of 101 tables of one key, with `key` in t005.
fn get_tables(key: Value) -> Value {
    let mut map = serde_json::Map::new();
    for i in 0..101 {
        map.insert(format!("t{i:03}"), json!({"Keys": [{"pk": {"S": "a"}}]}));
    }
    map.insert("t005".to_owned(), json!({ "Keys": [key] }));
    json!({ "RequestItems": map })
}

/// The answer to `body`: the text of a `SerializationException`, or
/// [`COUNT`] for the count clause. With `handler`, the answer of the
/// handler's own request checks, which a build without the server's check
/// before authorization runs.
fn answer(op: &str, body: &Value, handler: bool) -> String {
    let limits = LimitsConfig::default();
    let result = match (handler, op) {
        (false, _) => check_request_item_counts(op, body, &limits),
        (true, "BatchWriteItem") => {
            crate::batch_write_item::check_request(Cow::Borrowed(body), &limits).map(drop)
        }
        (true, _) => crate::batch_get_item::check_request(Cow::Borrowed(body), &limits).map(drop),
    };
    match result {
        Err(DynamoDbError::SerializationException(text)) => text,
        Err(DynamoDbError::ValidationException(text))
            if text.contains("Member must have length") =>
        {
            COUNT.to_owned()
        }
        other => format!("{other:?}"),
    }
}

#[test]
fn a_text_the_service_does_not_decode_comes_ahead_of_the_counts() {
    let (bw, bg) = ("BatchWriteItem", "BatchGetItem");
    let b = |text: &str| json!({"b": {"B": text}});
    let mut read_first = get_tables(json!({"pk": {"S": "a"}}));
    read_first["RequestItems"]["t005"] = json!({"ConsistentRead": 5, "Keys": [{"pk": {"B": "!"}}]});
    let rows: Vec<(&str, Value, &str)> = vec![
        (bw, one(b("!")), SHORT),
        (bw, one(b("==")), ""),
        (bw, one(b("a!b@")), ""),
        (bw, one(b("YR==")), LAST),
        (bw, one(json!({"b": {"BS": ["!"]}})), SHORT),
        (bw, one(json!({"b": {"BS": ["YQ==", "!"]}})), SHORT),
        (bw, one(json!({"b": {"M": {"x": {"B": "!"}}}})), SHORT),
        (bw, one(json!({"b": {"L": [{"B": "!"}]}})), SHORT),
        (
            bw,
            tables(&[(5, json!([{"DeleteRequest": {"Key": {"pk": {"B": "!"}}}}]))]),
            SHORT,
        ),
        (
            bw,
            json!({"RequestItems": {"a": [], "b": [put(item(b("!")))]}}),
            SHORT,
        ),
        (bg, get_tables(item(b("!"))), SHORT),
        (bg, keys(item(b("!"))), SHORT),
        (bg, keys(item(b("=="))), ""),
        (
            bg,
            json!({"RequestItems": {"a": {"Keys": []}, "b": {"Keys": [item(b("!"))]}}}),
            SHORT,
        ),
        // Texts the service reads keep the count clause.
        (bw, one(b("YQ")), COUNT),
        (bw, one(b("abc")), COUNT),
        (bw, one(b("Y=Q=")), COUNT),
        (bw, one(b("YQ==")), COUNT),
        (bg, keys(item(b("YQ"))), COUNT),
        (bw, one(json!({"b": {"B": "YQ"}, "c": {"B": "abc"}})), COUNT),
        // A text without its padding, ahead of a refused one, gets its
        // length text; a text with `=` inside makes the later ones padded.
        (
            bw,
            one(json!({"b": {"B": "YQ"}, "c": {"B": "!"}})),
            LENGTH_2,
        ),
        (
            bw,
            one(json!({"b": {"B": "abc"}, "c": {"B": "!"}})),
            LENGTH_3,
        ),
        (
            bw,
            one(json!({"b": {"B": "YQ"}, "c": {"B": "=="}})),
            LENGTH_2,
        ),
        (
            bw,
            one(json!({"b": {"B": "YQ"}, "c": {"B": "Y=Q="}})),
            LENGTH_2,
        ),
        (bw, one(json!({"b": {"BS": ["YQ", "!"]}})), LENGTH_2),
        (bw, one(json!({"b": {"B": "Y=Q="}, "c": {"B": "!"}})), SHORT),
        (
            bg,
            keys(json!({"pk": {"B": "Y=Q="}, "c": {"B": "YR=="}})),
            LAST,
        ),
        (
            bg,
            keys(json!({"pk": {"B": "YQ"}, "c": {"B": "a!b@"}})),
            LENGTH_2,
        ),
        (
            bg,
            keys(json!({"pk": {"B": "YQ=="}, "c": {"B": "a!b@"}})),
            "",
        ),
        (
            bw,
            tables(&[
                (3, json!([put(item(b("YQ")))])),
                (7, json!([put(item(b("!")))])),
            ]),
            LENGTH_2,
        ),
        // In the body's order with a value of another type.
        (
            bw,
            one(json!({"a": {"S": 1}, "b": {"B": "!"}})),
            "NUMBER_VALUE",
        ),
        (bw, one(json!({"b": {"B": "!"}, "a": {"S": 1}})), SHORT),
        (bw, one(json!({"b": {"B": "!"}, "c": {"B": 1}})), SHORT),
        (
            bw,
            one(json!({"c": {"BS": [1]}, "b": {"B": "!"}})),
            "NUMBER_VALUE",
        ),
        (
            bw,
            tables(&[
                (3, json!([put(item(b("!")))])),
                (7, json!([put(item(json!({"a": {"S": 1}})))])),
            ]),
            SHORT,
        ),
        (
            bw,
            json!({"ReturnConsumedCapacity": 1, "RequestItems": one(b("!"))["RequestItems"]}),
            "NUMBER_VALUE",
        ),
        (
            bw,
            json!({"RequestItems": one(b("!"))["RequestItems"], "ReturnConsumedCapacity": 1}),
            SHORT,
        ),
        (bg, read_first, "NUMBER_VALUE"),
        // Values that keep the count clause on their own do not change it.
        (bw, one(json!({"b": {"B": "!"}, "c": {"Q": "a"}})), SHORT),
        (bw, one(json!({"c": {"Q": "a"}, "b": {"B": "!"}})), SHORT),
        (
            bw,
            one(json!({"b": {"B": "!"}, "c": {"S": "a", "N": "1"}})),
            SHORT,
        ),
        (bw, one(json!({"b": {"B": "!"}, "c": {"S": null}})), SHORT),
        (
            bw,
            tables(&[
                (3, json!([put(json!({"pk": {"S": null}}))])),
                (7, json!([put(item(b("!")))])),
            ]),
            SHORT,
        ),
        // After a write request written as `[]` or as one or two nulls, a
        // refused text has no message; ahead of one, it keeps its text.
        (
            bw,
            tables(&[(3, json!([[], null])), (7, json!([put(item(b("!")))]))]),
            "",
        ),
        (
            bw,
            tables(&[
                (3, json!([[]])),
                (5, json!([put(item(b("!")))])),
                (7, json!([put(json!({"pk": {"S": null}}))])),
            ]),
            "",
        ),
        (
            bw,
            tables(&[
                (3, json!([[]])),
                (
                    5,
                    json!([put(json!({"pk": {"S": null}, "b": {"B": "YR=="}}))]),
                ),
            ]),
            "",
        ),
        (
            bw,
            tables(&[
                (3, json!([put(json!({"pk": {"S": null}}))])),
                (5, json!([put(item(b("!")))])),
                (7, json!([[]])),
            ]),
            SHORT,
        ),
        (
            bw,
            tables(&[(5, json!([put(item(b("!")))])), (9, json!([[], null]))]),
            SHORT,
        ),
        // A text without its padding ahead of such a request keeps its
        // length text for a later refused text; one after it does not.
        (
            bw,
            tables(&[(2, put_b("YQ")), (3, json!([[]])), (5, put_b("!"))]),
            LENGTH_2,
        ),
        (
            bw,
            tables(&[(3, json!([put(item(b("YQ"))), []])), (5, put_b("!"))]),
            LENGTH_2,
        ),
        (
            bw,
            tables(&[(2, put_b("YQ")), (3, json!([[]])), (5, put_b("=="))]),
            LENGTH_2,
        ),
        (
            bw,
            tables(&[(2, put_b("abc")), (3, json!([[null]])), (5, put_b("!"))]),
            LENGTH_3,
        ),
        (
            bw,
            tables(&[
                (2, put_b("YQ")),
                (3, json!([[null, null]])),
                (5, put_b("a!b@")),
            ]),
            LENGTH_2,
        ),
        (
            bw,
            tables(&[
                (2, put_b("YQ")),
                (3, json!([[]])),
                (4, put_b("abc")),
                (5, put_b("!")),
            ]),
            LENGTH_2,
        ),
        (
            bw,
            tables(&[
                (2, json!([{"DeleteRequest": {"Key": {"pk": {"B": "YQ"}}}}])),
                (3, json!([[]])),
                (5, json!([{"DeleteRequest": {"Key": {"pk": {"B": "!"}}}}])),
            ]),
            LENGTH_2,
        ),
        (
            bw,
            tables(&[(3, json!([[]])), (4, put_b("YQ")), (5, put_b("!"))]),
            "",
        ),
        (
            bw,
            tables(&[(2, put_b("Y=Q=")), (3, json!([[]])), (5, put_b("!"))]),
            "",
        ),
        (
            bw,
            tables(&[(2, put_b("YQ==")), (3, json!([[]])), (5, put_b("!"))]),
            "",
        ),
        // A write request written as an object keeps the text.
        (bw, tables(&[(3, json!([{}])), (5, put_b("!"))]), SHORT),
        (
            bw,
            tables(&[(3, json!([{"PutRequest": null}])), (5, put_b("!"))]),
            SHORT,
        ),
        // Faults the handler reads first that the service reads after a
        // refused text.
        (
            bw,
            tables(&[
                (3, json!([put(item(json!({"x": {"NULL": false}})))])),
                (5, put_b("!")),
            ]),
            SHORT,
        ),
        (
            bw,
            json!({"ReturnConsumedCapacity": "BAD", "RequestItems": tables(&[(5, put_b("!"))])["RequestItems"]}),
            SHORT,
        ),
        // Of two texts without their padding, the first one's text answers.
        (
            bw,
            one(json!({"b": {"B": "YQ"}, "c": {"B": "abc"}, "d": {"B": "!"}})),
            LENGTH_2,
        ),
        (
            bw,
            one(json!({"b": {"B": "abc"}, "c": {"B": "YQ"}, "d": {"B": "!"}})),
            LENGTH_3,
        ),
        (
            bg,
            keys(json!({"pk": {"B": "YQ"}, "c": {"B": "abc"}, "d": {"B": "!"}})),
            LENGTH_2,
        ),
    ];
    let failed: Vec<String> = rows
        .iter()
        .enumerate()
        .filter_map(|(row, (op, body, expected))| {
            let got = answer(op, body, false);
            let ok = if *expected == "NUMBER_VALUE" {
                got.contains("invalid type: integer")
            } else {
                got == *expected
            };
            let handler = answer(op, body, true);
            if !ok {
                Some(format!("row {row}: {got:?}"))
            } else if handler != got {
                Some(format!("row {row}, handler: {handler:?}"))
            } else {
                None
            }
        })
        .collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
