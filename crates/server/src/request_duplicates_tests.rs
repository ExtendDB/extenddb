// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The parse that refuses a repeated member name where the service refuses
//! it. Each refused and accepted row is a body the service answered so on
//! 2026-12-17 in us-east-1, each sent twice with the same answer.

use extenddb_core::error::DynamoDbError;
use serde_json::Value;

use crate::request_duplicates::{DUPLICATE_KEY_MESSAGE, parse_checked};
use crate::request_parse::nesting_depth;

fn parse(operation: &str, body: &str) -> Result<Value, DynamoDbError> {
    let body = body.as_bytes();
    parse_checked(operation, body, nesting_depth(body))
}

const K: &str = r#""pk":{"S":"a"},"sk":{"S":"b"}"#;
const NAMES_TWICE: &str = r##"{"ExpressionAttributeNames":{"#a":"x","#a":"y"}}"##;
const VALUES_TWICE: &str = r#"{"ExpressionAttributeValues":{":v":{"S":"1"},":v":{"S":"2"}}}"#;
const KEY_NAME_TWICE: &str = r#"{"Key":{"pk":{"S":"a"},"pk":{"S":"b"}}}"#;
const EXPECTED_TWICE: &str = r#"{"Expected":{"q":{"Exists":false},"q":{"Exists":false}}}"#;

/// A `TransactItems` body of one `kind` item whose members are those of `item`.
fn transact(kind: &str, item: &str) -> String {
    format!(r#"{{"TransactItems":[{{"{kind}":{item}}}]}}"#)
}

/// Bodies the service answers with `SerializationException` `Duplicate key
/// found in payload`.
fn refused() -> Vec<(&'static str, String)> {
    let item = |extra: &str| format!(r#"{{"TableName":"t","Item":{{{K},{extra}}}}}"#);
    vec![
        ("PutItem", item(r#""x":{"S":"a","S":"b"}"#)),
        ("PutItem", item(r#""x":{"S":"a","S":"a"}"#)),
        ("PutItem", item(r#""x":{"S":"a","\u0053":"b"}"#)),
        ("PutItem", item(r#""x":{"BOOL":true,"BOOL":false}"#)),
        ("PutItem", item(r#""x":{"NULL":true,"NULL":true}"#)),
        ("PutItem", item(r#""x":{"SS":["a"],"SS":["b"]}"#)),
        ("PutItem", item(r#""x":{"S":"a"},"x":{"S":"b"}"#)),
        ("PutItem", item(r#""":{"S":"a"},"":{"S":"b"}"#)),
        ("PutItem", item(r#""x":{"L":[{"S":"a","S":"b"}]}"#)),
        ("PutItem", item(r#""x":{"M":{"k":{"S":"a","S":"c"}}}"#)),
        ("PutItem", item(r#""x":{"L":[{"S":"a","S":"b"}]},"x":{"S":"ok"}"#)),
        (
            "PutItem",
            format!(r#"{{"TableName":"t","Item":{{"x":{{"S":"a","S":"b"}}}},"Item":{{{K}}}}}"#),
        ),
        (
            "PutItem",
            format!(
                r#"{{"TableName":"t","Item":{{{K}}},"ExpressionAttributeValues":{{":a":{{"S":"x"}},":a":{{"S":"y"}}}}}}"#
            ),
        ),
        (
            "PutItem",
            format!(
                r##"{{"TableName":"t","Item":{{{K}}},"ExpressionAttributeNames":{{"#q":"q","#q":"r"}}}}"##
            ),
        ),
        (
            "PutItem",
            format!(
                r#"{{"TableName":"t","Item":{{{K}}},"Expected":{{"q":{{"Exists":false}},"q":{{"Exists":false}}}}}}"#
            ),
        ),
        (
            "PutItem",
            format!(
                r#"{{"TableName":"t","Item":{{{K}}},"Expected":{{"q":{{"Value":{{"S":"a","S":"b"}}}}}}}}"#
            ),
        ),
        (
            "PutItem",
            format!(
                r#"{{"TableName":"t","Item":{{{K}}},"Expected":{{"q":{{"AttributeValueList":[{{"S":"a","S":"b"}}]}}}}}}"#
            ),
        ),
        (
            "GetItem",
            r#"{"TableName":"t","Key":{"pk":{"S":"a"},"sk":{"S":"b"},"pk":{"S":"c"}}}"#.to_owned(),
        ),
        (
            "Scan",
            r#"{"TableName":"t","ExclusiveStartKey":{"pk":{"N":"bob"},"sk":{},"pk":{"S":"p"}}}"#
                .to_owned(),
        ),
        (
            "Scan",
            r#"{"TableName":"t","FilterExpression":"a = :a","ExpressionAttributeValues":{":a":{"S":"x"},":a":{}}}"#.to_owned(),
        ),
        (
            "Scan",
            r#"{"TableName":"t","ScanFilter":{"a":{"ComparisonOperator":"NULL"},"a":{"ComparisonOperator":"NULL"}}}"#.to_owned(),
        ),
        (
            "Query",
            r#"{"TableName":"t","KeyConditions":{"pk":{"AttributeValueList":[{"S":"a","S":"b"}],"ComparisonOperator":"EQ"}}}"#.to_owned(),
        ),
        (
            "Query",
            r#"{"TableName":"t","QueryFilter":{"a":{"ComparisonOperator":"NULL"},"a":{"ComparisonOperator":"NULL"}}}"#.to_owned(),
        ),
        (
            "Query",
            r##"{"TableName":"t","ExpressionAttributeNames":{"#a":null,"#a":"pk"}}"##.to_owned(),
        ),
        (
            "Query",
            r#"{"TableName":"t","ExclusiveStartKey":{"pk":{"S":"a"},"sk":{"S":"b","S":"c"}}}"#
                .to_owned(),
        ),
        (
            "UpdateItem",
            format!(
                r#"{{"TableName":"t","Key":{{{K}}},"AttributeUpdates":{{"q":{{"Action":"DELETE"}},"q":{{"Action":"DELETE"}}}}}}"#
            ),
        ),
        (
            "UpdateItem",
            format!(
                r#"{{"TableName":"t","Key":{{{K}}},"AttributeUpdates":{{"q":{{"Value":{{"S":"x","S":"y"}},"Action":"PUT"}}}}}}"#
            ),
        ),
        (
            "DeleteItem",
            r#"{"TableName":"t","Key":{"pk":{"S":"a","S":"b"},"sk":{"S":"b"}}}"#.to_owned(),
        ),
        (
            "BatchGetItem",
            r#"{"RequestItems":{"t":{"Keys":[{"pk":{"S":"a","S":"b"}}]}}}"#.to_owned(),
        ),
        (
            "BatchGetItem",
            r#"{"RequestItems":{"t":{"Keys":[]},"t":{"Keys":[]}}}"#.to_owned(),
        ),
        (
            "BatchGetItem",
            r##"{"RequestItems":{"t":{"Keys":[],"ExpressionAttributeNames":{"#a":"x","#a":"y"}}}}"##
                .to_owned(),
        ),
        (
            "BatchWriteItem",
            r#"{"RequestItems":{"t":[{"PutRequest":{"Item":{"x":{"S":"a","S":"b"}}}}]}}"#.to_owned(),
        ),
        (
            "BatchWriteItem",
            r#"{"RequestItems":{"t":[{"DeleteRequest":{"Key":{"pk":{"S":"a"},"pk":{"S":"b"}}}}]}}"#
                .to_owned(),
        ),
        (
            "BatchWriteItem",
            r#"{"RequestItems":{"t":[],"t":[]}}"#.to_owned(),
        ),
        (
            "TransactWriteItems",
            r#"{"TransactItems":[{"Put":{"TableName":"t","Item":{"x":{"S":"a","S":"b"}}}}]}"#
                .to_owned(),
        ),
        (
            "TransactWriteItems",
            r#"{"TransactItems":[{"Update":{"Key":{},"ExpressionAttributeValues":{":v":{"S":"1"},":v":{"S":"2"}}}}]}"#.to_owned(),
        ),
        (
            "TransactWriteItems",
            r##"{"TransactItems":[{"ConditionCheck":{"Key":{},"ExpressionAttributeNames":{"#a":"x","#a":"y"}}}]}"##.to_owned(),
        ),
        (
            "TransactWriteItems",
            r#"{"TransactItems":[{"Delete":{"Key":{"pk":{"S":"a"},"pk":{"S":"b"}}}}]}"#.to_owned(),
        ),
        (
            "TransactGetItems",
            r#"{"TransactItems":[{"Get":{"TableName":"t","Key":{"pk":{"S":"a","S":"b"}}}}]}"#
                .to_owned(),
        ),
        (
            "ExecuteStatement",
            r#"{"Statement":"SELECT * FROM t WHERE pk = ?","Parameters":[{"S":"a","S":"b"}]}"#
                .to_owned(),
        ),
        (
            "ExecuteStatement",
            r#"{"Statement":"s","Parameters":[{"M":{"k":{"S":"1"},"k":{"S":"2"}}}]}"#.to_owned(),
        ),
        (
            "ExecuteStatement",
            r#"{"Statement":"s","Parameters":[{"L":[{"M":{"a":{"M":{"k":{"S":"1"},"k":{"S":"2"}}}}}]}]}"#.to_owned(),
        ),
        (
            "BatchExecuteStatement",
            r#"{"Statements":[{"Statement":"s","Parameters":[{"M":{"k":{"S":"1"},"k":{"S":"2"}}}]}]}"#.to_owned(),
        ),
        (
            "ExecuteTransaction",
            r#"{"TransactStatements":[{"Statement":"s","Parameters":[{"S":"a","S":"b"}]}]}"#
                .to_owned(),
        ),
        // Each type descriptor, and each map entry of the shapes, by name.
        ("PutItem", item(r#""x":{"N":"1","N":"1"}"#)),
        ("PutItem", item(r#""x":{"B":"AA==","B":"AA=="}"#)),
        ("PutItem", item(r#""x":{"NS":["1"],"NS":["1"]}"#)),
        ("PutItem", item(r#""x":{"BS":["AA=="],"BS":["AA=="]}"#)),
        ("PutItem", item(r#""x":{"M":{},"M":{}}"#)),
        ("PutItem", item(r#""x":{"L":[],"L":[]}"#)),
        ("GetItem", NAMES_TWICE.to_owned()),
        ("UpdateItem", KEY_NAME_TWICE.to_owned()),
        ("UpdateItem", EXPECTED_TWICE.to_owned()),
        ("UpdateItem", NAMES_TWICE.to_owned()),
        ("UpdateItem", VALUES_TWICE.to_owned()),
        ("DeleteItem", EXPECTED_TWICE.to_owned()),
        ("DeleteItem", NAMES_TWICE.to_owned()),
        ("DeleteItem", VALUES_TWICE.to_owned()),
        ("Query", VALUES_TWICE.to_owned()),
        ("Scan", NAMES_TWICE.to_owned()),
        (
            "Scan",
            r#"{"ScanFilter":{"q":{"AttributeValueList":[{"S":"a","S":"b"}]}}}"#.to_owned(),
        ),
        ("TransactGetItems", transact("Get", NAMES_TWICE)),
        ("TransactWriteItems", transact("Put", NAMES_TWICE)),
        ("TransactWriteItems", transact("Put", VALUES_TWICE)),
        // A repeat inside the text of a raw value key is read with the shape
        // of the place the key holds.
        (
            "PutItem",
            r#"{"Item":{"x":{"$serde_json::private::RawValue":"{\"S\":\"a\",\"S\":\"b\"}"}}}"#
                .to_owned(),
        ),
        (
            "PutItem",
            r#"{"Item":{"$serde_json::private::RawValue":"{\"pk\":{\"S\":\"a\"},\"pk\":{\"S\":\"b\"}}"}}"#
                .to_owned(),
        ),
        // A number the parse reads on its retry (`01`) does not hide the repeat.
        ("PutItem", item(r#""n":{"N":"1"},"z":01,"x":{"S":"a","S":"b"}"#)),
    ]
}

/// Bodies the service accepts with a member name written twice. The parse
/// builds the tree `serde_json` builds: the last value of the name.
fn accepted() -> Vec<(&'static str, String)> {
    let item = |extra: &str| format!(r#"{{"TableName":"t","Item":{{{K},{extra}}}}}"#);
    let m = r#"{"M":{"k":{"S":"first"},"k":{"S":"second"}}}"#;
    vec![
        ("PutItem", item(&format!(r#""x":{m}"#))),
        ("PutItem", item(r#""x":{"M":{"a":{"M":{"k":{"N":"1"},"k":{"N":"2"}}}}}"#)),
        ("PutItem", item(&format!(r#""x":{{"L":[{m}]}}"#))),
        ("PutItem", item(r#""x":{"M":{"k":{"N":"bob"},"k":{"N":"2"}}}"#)),
        ("PutItem", item(r#""x":{"S":"a","Zz":1,"Zz":2}"#)),
        ("PutItem", item(r#""x":{"L":[{"S":"a","Zz":{"q":1,"q":2}}]}"#)),
        (
            "PutItem",
            format!(r#"{{"TableName":"t","Foo":1,"Foo":2,"Item":{{{K}}}}}"#),
        ),
        (
            "PutItem",
            format!(r#"{{"TableName":"t","Foo":{{"a":1,"a":2}},"Item":{{{K}}}}}"#),
        ),
        (
            "PutItem",
            format!(
                r#"{{"TableName":"t","Item":{{{K}}},"Expected":{{"q":{{"Exists":false,"Zz":{{"a":1,"a":2}}}}}}}}"#
            ),
        ),
        (
            "PutItem",
            format!(r#"{{"TableName":"t","Item":{{{K}}},"Expected":{{"q":{{"Value":{m}}}}}}}"#),
        ),
        (
            "UpdateItem",
            format!(
                r#"{{"TableName":"t","Key":{{{K}}},"ExpressionAttributeValues":{{":v":{m}}}}}"#
            ),
        ),
        (
            "Scan",
            format!(r#"{{"TableName":"t","ScanFilter":{{"q":{{"AttributeValueList":[{m}]}}}}}}"#),
        ),
        (
            "BatchWriteItem",
            format!(r#"{{"RequestItems":{{"t":[{{"PutRequest":{{"Item":{{"z":{m}}}}}}}]}}}}"#),
        ),
        (
            "TransactWriteItems",
            r#"{"TransactItems":[{"Put":{"TableName":"t","Item":{"pk":{"S":"a"}},"Zz":1,"Zz":2}}]}"#
                .to_owned(),
        ),
        (
            "ExecuteStatement",
            r#"{"Statement":"s","Zz":1,"Zz":2}"#.to_owned(),
        ),
        // A `Keys` element of BatchGetItem keeps the last of two names.
        (
            "BatchGetItem",
            r#"{"RequestItems":{"t":{"Keys":[{"pk":{"S":"zz"},"pk":{"S":"a01"},"sk":{"S":"s1"}}]}}}"#
                .to_owned(),
        ),
        (
            "BatchGetItem",
            r#"{"RequestItems":{"t":{"Keys":[{"pk":{"S":"a"}},{"pk":{"N":"1"},"pk":{"S":"b"}}]}}}"#
                .to_owned(),
        ),
        (
            "PutItem",
            r#"{"Item":{"x":{"$serde_json::private::RawValue":"{\"M\":{\"k\":{\"S\":\"1\"},\"k\":{\"S\":\"2\"}}}"}}}"#
                .to_owned(),
        ),
        (
            "ExecuteStatement",
            r#"{"Statement":"s","Parameters":[{"S":"n","Zz":1,"Zz":2}]}"#.to_owned(),
        ),
    ]
}

#[test]
fn a_repeated_name_the_service_refuses_is_refused() {
    for (operation, body) in refused() {
        match parse(operation, &body) {
            Err(DynamoDbError::SerializationException(message)) => {
                assert_eq!(message, DUPLICATE_KEY_MESSAGE, "{operation} {body}");
            }
            other => panic!("{operation} {body}: {other:?}"),
        }
    }
}

#[test]
fn a_repeated_name_the_service_accepts_keeps_the_last_value() {
    for (operation, body) in accepted() {
        let want: Value = serde_json::from_str(&body).expect("the body is JSON");
        let got = parse(operation, &body).unwrap_or_else(|e| panic!("{operation} {body}: {e:?}"));
        assert_eq!(got, want, "{operation} {body}");
    }
}

/// The operations the check reads, and one that takes no attribute value.
const OPERATIONS: [&str; 14] = [
    "PutItem",
    "GetItem",
    "UpdateItem",
    "DeleteItem",
    "Query",
    "Scan",
    "BatchGetItem",
    "BatchWriteItem",
    "TransactWriteItems",
    "TransactGetItems",
    "ExecuteStatement",
    "BatchExecuteStatement",
    "ExecuteTransaction",
    "CreateTable",
];

/// A body with no repeated name parses to the tree `serde_json` builds, in
/// the members' written order, for every operation. A repeated name of a
/// request structure, which is not checked, keeps the last value.
#[test]
fn a_body_without_a_refused_repeat_parses_as_serde_json_parses_it() {
    let bodies = [
        format!(r#"{{"TableName":"t","Item":{{"z":{{"S":"a"}},{K}}},"ReturnValues":"NONE"}}"#),
        r#"{"TableName":"t","TableName":"u","Limit":1,"Limit":2}"#.to_owned(),
        r#"{"Key":{"a":{"N":"1.5e3"},"b":{"B":"AA=="},"c":{"BOOL":false},"d":{"NULL":true}}}"#
            .to_owned(),
        r#"{"Item":{"l":{"L":[{"M":{"x":{"NS":["1","2"]}}},{"SS":[]},[],{},null,1,-2,3.5]}}}"#
            .to_owned(),
        r#"{"RequestItems":{"t":[{"PutRequest":{"Item":{"a":{"S":"é\n"}}}}]}}"#.to_owned(),
        r#"{"TransactItems":[{"Get":{"Key":{"a":{"S":"b"}}}},{"Put":{"Item":{}}}],"x":[1,{"a":2}]}"#
            .to_owned(),
        r#"{"Parameters":[{"M":{"a":{"L":[{"S":"b"}]}}}],"Statements":[{"Parameters":[]}]}"#
            .to_owned(),
        r#"{"Item":{"$serde_json::private::RawValue":"[1,2]"}}"#.to_owned(),
        r#"{"Item":{"x":{"$serde_json::private::RawValue":"{\"S\":\"a\"}"}}}"#.to_owned(),
        r#"{"Item":{"x":{"M":{"$serde_json::private::RawValue":"{\"S\":\"a\"}"}}}}"#.to_owned(),
        r#"[{"Item":{"x":{"S":"a","S":"b"}}}]"#.to_owned(),
        r#""Item""#.to_owned(),
        "{}".to_owned(),
    ];
    for operation in OPERATIONS {
        for body in &bodies {
            let want: Value = serde_json::from_str(body).expect("the body is JSON");
            let got =
                parse(operation, body).unwrap_or_else(|e| panic!("{operation} {body}: {e:?}"));
            assert_eq!(got, want, "{operation} {body}");
            let order = |v: &Value| v.as_object().map(|o| o.keys().cloned().collect::<Vec<_>>());
            assert_eq!(order(&got), order(&want), "{operation} {body}");
        }
    }
}

/// A body that does not parse answers the parse's message-less refusal, as
/// the service answers a syntax fault written after a repeat; and a raw
/// value key whose value is not one JSON text is refused as the parse
/// refuses it.
#[test]
fn a_syntax_fault_answers_ahead_of_a_repeat() {
    let bodies = [
        format!(r#"{{"TableName":"t","Item":{{{K},"x":{{"S":"a","S":"b"}}}},}}"#),
        format!(r#"{{"TableName":"t","Item":{{{K},"x":{{"S":"a","S":"b"}}}}"#),
        r#"{"Item":{"x":{"$serde_json::private::RawValue":"{"}}}"#.to_owned(),
        r#"{"Item":{"x":{"$serde_json::private::RawValue":1}}}"#.to_owned(),
    ];
    for body in bodies {
        match parse("PutItem", &body) {
            Err(DynamoDbError::SerializationException(message)) => {
                assert!(message.is_empty(), "{body}: {message}");
            }
            other => panic!("{body}: {other:?}"),
        }
    }
}

/// A repeat at the bottom of a body nested far past `serde_json`'s default
/// depth is found, and a body nested past the ceiling is refused as before.
#[test]
fn the_check_reaches_a_deep_repeat_and_keeps_the_ceiling() {
    let nest = |levels: usize, leaf: &str| {
        let mut body = r#"{"TableName":"t","Item":{"x":"#.to_owned();
        body.push_str(&r#"{"L":["#.repeat(levels));
        body.push_str(leaf);
        body.push_str(&"]}".repeat(levels));
        body.push_str("}}");
        body
    };
    let deep = nest(200, r#"{"S":"a","S":"b"}"#);
    let answer = std::thread::Builder::new()
        .stack_size(crate::REQUEST_WORKER_STACK_SIZE)
        .spawn(move || parse("PutItem", &deep).map(drop))
        .expect("a thread starts")
        .join()
        .expect("the parse returns");
    match answer {
        Err(DynamoDbError::SerializationException(message)) => {
            assert_eq!(message, DUPLICATE_KEY_MESSAGE);
        }
        other => panic!("{other:?}"),
    }
    // Past the ceiling, on a stack that holds the parse of this body, so a
    // parse without the ceiling answers the repeat and fails the assertion
    // instead of overflowing the stack.
    let past = nest(2700, r#"{"S":"a","S":"b"}"#);
    let answer = std::thread::Builder::new()
        .stack_size(4 * crate::REQUEST_WORKER_STACK_SIZE)
        .spawn(move || parse("PutItem", &past).map(drop))
        .expect("a thread starts")
        .join()
        .expect("the parse returns");
    match answer {
        Err(DynamoDbError::SerializationException(message)) => assert!(message.is_empty()),
        other => panic!("{other:?}"),
    }
}

/// A `PutItem` body at the depth ceiling, every level inside the checked
/// attribute value, parses on the stack a request thread has.
#[test]
fn a_body_at_the_ceiling_parses_on_a_worker_sized_stack() {
    // The body's root, `Item`, the wrappers and the `L` leaf.
    let wrappers = (crate::request_parse::MAX_REQUEST_JSON_DEPTH - 5) / 2;
    let mut body = r#"{"TableName":"t","Item":{"data":"#.to_owned();
    body.push_str(&r#"{"M":{"n":"#.repeat(wrappers));
    body.push_str(r#"{"L":[{"S":"leaf"}]}"#);
    body.push_str(&"}}".repeat(wrappers));
    body.push_str("}}");
    let depth = nesting_depth(body.as_bytes());
    assert_eq!(depth, 5 + 2 * wrappers);
    assert!(depth + 2 > crate::request_parse::MAX_REQUEST_JSON_DEPTH);
    std::thread::Builder::new()
        .stack_size(crate::REQUEST_WORKER_STACK_SIZE)
        .spawn(move || {
            let value = parse("PutItem", &body).expect("a body at the ceiling parses");
            assert!(value.get("Item").is_some());
        })
        .expect("a thread starts")
        .join()
        .expect("the parse returns");
}
