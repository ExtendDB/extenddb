// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::time::Duration;

use serde::Deserialize;

use crate::expression::test_timeout::within;
use crate::types::AttributeValue;

const NULL: &str = "One or more parameter values were invalid: Null attribute value types must have the value of true";
const SS_EMPTY: &str = "One or more parameter values were invalid: An string set  may not be empty";
const EMPTY: &str =
    "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
const SEVERAL: &str = "Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes";
const NULL_MEMBER: &str = "One or more parameter values were invalid: An string set may not have a null string as a member";

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
#[allow(dead_code)]
struct Values {
    #[serde(
        default,
        deserialize_with = "crate::serde_helpers::deserialize_expression_values"
    )]
    expression_attribute_values: Option<HashMap<String, AttributeValue>>,
}

fn read(values: &str) -> String {
    let body: serde_json::Value =
        serde_json::from_str(&format!(r#"{{"ExpressionAttributeValues":{values}}}"#)).unwrap();
    serde_json::from_value::<Values>(body)
        .err()
        .map_or_else(|| "ok".to_owned(), |e| e.to_string())
}

fn keyed(text: &str, key: &str) -> String {
    format!("ExpressionAttributeValues contains invalid value: {text} for key {key}")
}

const NUMBER: &str = "The parameter cannot be converted to a numeric value: abc";

/// `ExpressionAttributeValues` maps and the service's answer (us-east-1,
/// 2026-12-24, each sent twice with the same answer, on UpdateItem, PutItem,
/// DeleteItem and TransactWriteItems alike). The named key depends on the
/// key names, not on the kind of fault or the JSON order.
#[test]
fn a_map_with_an_unreadable_value_names_the_first_fault_the_service_meets() {
    let cases = [
        (r#"{":b":{"NULL":false}}"#, NULL.to_owned()),
        (r#"{":v":{"M":{"e":{"NULL":false}}}}"#, NULL.to_owned()),
        (r#"{":v":{"L":[{"NULL":false}]}}"#, NULL.to_owned()),
        (r#"{":b":{"NULL":false},":a":{"S":"x"}}"#, NULL.to_owned()),
        (r#"{":b":{"SS":[]}}"#, SS_EMPTY.to_owned()),
        (r#"{":b":{"NULL":false},":a":{}}"#, keyed(NULL, ":b")),
        (r#"{":a":{},":b":{"NULL":false}}"#, keyed(NULL, ":b")),
        (r#"{":b":{"SS":[]},":a":{}}"#, keyed(SS_EMPTY, ":b")),
        (r#"{":a":{"SS":[]},":b":{}}"#, keyed(EMPTY, ":b")),
        (r#"{":a":{"SS":[]},":c":{}}"#, keyed(EMPTY, ":c")),
        (r#"{":c":{"SS":[]},":a":{}}"#, keyed(SS_EMPTY, ":c")),
        (r#"{":b":{"SS":[]},":c":{}}"#, keyed(SS_EMPTY, ":b")),
        (r#"{":c":{"SS":[]},":b":{}}"#, keyed(EMPTY, ":b")),
        (r#"{":a":{"NULL":false},":c":{}}"#, keyed(EMPTY, ":c")),
        (r#"{":c":{"NULL":false},":a":{}}"#, keyed(NULL, ":c")),
        (r#"{":c":{"NULL":false},":b":{}}"#, keyed(EMPTY, ":b")),
        (r#"{":y":{"SS":[]},":x":{}}"#, keyed(EMPTY, ":x")),
        (r#"{":x":{"NULL":false},":y":{}}"#, keyed(NULL, ":x")),
        (r#"{":z":{},":a":{"NULL":false}}"#, keyed(EMPTY, ":z")),
        (r#"{":k1":{"NULL":false},":k2":{}}"#, keyed(NULL, ":k1")),
        (r#"{":a":{"N":"abc"},":c":{}}"#, keyed(EMPTY, ":c")),
        (
            r#"{":a":{"SS":["x","x"]},":c":{"S":"x","N":"1"}}"#,
            keyed(SEVERAL, ":c"),
        ),
        (
            r#"{":a":{"N":"abc"},":b":{"NULL":false},":c":{}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{},":c":{"NULL":false},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (r#"{":a":{},":b":{"S":"x","N":"1"}}"#, keyed(SEVERAL, ":b")),
        (r#"{":a":{},":b":{"N":"abc"}}"#, keyed(NUMBER, ":b")),
        (r#"{":a":{},":b":{"NS":["abc"]}}"#, keyed(NUMBER, ":b")),
        (r#"{":a":{},":v":{"L":[{"N":"abc"}]}}"#, keyed(NUMBER, ":v")),
        (
            r#"{":v":{"M":{"c":{"NULL":false},"a":{}}}}"#,
            keyed(EMPTY, ":v"),
        ),
        (
            r#"{":v":{"M":{"a":{"NULL":false},"c":{}}}}"#,
            keyed(NULL, ":v"),
        ),
        (
            r#"{":v":{"M":{"b":{},"e":{"NULL":false}}}}"#,
            keyed(NULL, ":v"),
        ),
        (
            r#"{":v":{"M":{"e":{"NULL":false},"b":{}}}}"#,
            keyed(NULL, ":v"),
        ),
        (r#"{":a":{}}"#, keyed(EMPTY, ":a")),
        (r#"{":b":{"S":null}}"#, keyed(EMPTY, ":b")),
        (
            r#"{":b":{"S":null},":a":{"NULL":false}}"#,
            keyed(EMPTY, ":b"),
        ),
        (r#"{":v":{"M":{"b":{}}}}"#, keyed(EMPTY, ":v")),
        (r#"{":v":{"L":[{},{"NULL":false}]}}"#, keyed(EMPTY, ":v")),
        (r#"{":v":{"L":[{"NULL":false},{}]}}"#, keyed(NULL, ":v")),
        (
            r#"{":a":{"M":{"x":{}}},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{"S":"x","N":"1"},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (r#"{":v":{"SS":["a",null]}}"#, keyed(NULL_MEMBER, ":v")),
        (
            r#"{":v":{"SS":["a",null]},":e":{}}"#,
            keyed(NULL_MEMBER, ":v"),
        ),
        (
            r#"{":a":{"NS":[null]}}"#,
            keyed(
                "One or more parameter values were invalid: Numeric sets may not contain null",
                ":a",
            ),
        ),
        (
            r#"{":a":{"BS":[null]}}"#,
            keyed(
                "One or more parameter values were invalid: Binary sets may not contain null or empty values",
                ":a",
            ),
        ),
        (
            r#"{":b":{"NULL":false},":a":{"BS":[null]}}"#,
            keyed(NULL, ":b"),
        ),
        (r#"{":a":null,":b":{"NULL":false}}"#, keyed(NULL, ":b")),
        (
            r#"{":b":{"NULL":false},":a":{"S":"x","X":"1"}}"#,
            keyed(NULL, ":b"),
        ),
        (r#"{":a":{"X":"1"},":b":{"NULL":false}}"#, keyed(NULL, ":b")),
        (
            r#"{":b":{"NULL":false},":a":{"NS":["1",null]}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{"L":[null]},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":b":{"NULL":false},":a":{"M":{"q":null}}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{"S":null,"N":"1"},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{"NULL":false,"S":"x"},":b":{"S":"x"}}"#,
            keyed(NULL, ":a"),
        ),
        (
            r#"{":a":{},":b":{"L":[{"NULL":false}],"S":"x"}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{"S":"x","N":"1"},":b":{"S":"x"}}"#,
            keyed(SEVERAL, ":a"),
        ),
    ];
    for (values, expected) in cases {
        assert_eq!(read(values), expected, "{values}");
    }
}

/// A JSON null, and a null member of an `M`, as the service words them
/// (us-east-1, 2026-12-24, keyed beside an empty name and in Query).
#[test]
fn a_null_value_gets_the_null_text() {
    let fault = |value: &str| super::fault(&serde_json::from_str(value).unwrap());
    assert_eq!(
        fault("null").as_deref(),
        Some("The supplied Item contains a null AttributeValue")
    );
    assert_eq!(
        fault(r#"{"M":{"a":null}}"#).as_deref(),
        Some("The supplied Item contains a null AttributeValue: a is null")
    );
}

#[test]
fn unreadable_values_are_found_at_any_depth() {
    for (value, expected) in [
        (r#"{"S":"x"}"#, false),
        (r#"{"NULL":false}"#, false),
        (r#"{"L":[{"SS":[]}]}"#, false),
        (r#"{}"#, true),
        (r#"null"#, true),
        (r#"{"S":null}"#, true),
        (r#"{"S":"x","X":"1"}"#, true),
        (r#"{"NS":["1",null]}"#, true),
        (r#"{"M":{"q":null}}"#, true),
        (r#"{"S":"x","N":"1"}"#, true),
        (r#"{"SS":["a",null]}"#, true),
        (r#"{"L":[{"M":{"a":{"NULL":false},"b":{}}}]}"#, true),
    ] {
        let value: serde_json::Value = serde_json::from_str(value).unwrap();
        assert_eq!(super::holds_unreadable_value(&value), expected, "{value}");
    }
}

/// A chain of values with two descriptors is read in place: 500 levels of
/// `{"S": "x", "M": {"a": <next>, ...}}` around 20,000 members. A copy of the
/// rest of the chain at each level takes about 10 s and about 4 GiB here.
/// Its memory grows with its time, about 2.6 GiB at 5 s, so a larger limit
/// would need an input that the copy cannot hold in memory.
#[test]
fn a_deep_chain_of_two_descriptors_is_not_copied_at_each_level() {
    let mut value = serde_json::json!({"NULL": false});
    for _ in 0..500 {
        let mut members: serde_json::Map<String, serde_json::Value> = (0..40)
            .map(|i| (format!("f{i}"), serde_json::json!({"S": "v"})))
            .collect();
        members.insert("a".to_owned(), value);
        // `json!` would copy `members`, the chain so far, at each level.
        let mut level = serde_json::Map::new();
        level.insert("S".to_owned(), "x".into());
        level.insert("M".to_owned(), members.into());
        value = level.into();
    }
    // The 500 levels need more than the default stack of a test thread.
    let fault = within(Duration::from_secs(5), "the 500 levels", move || {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(move || super::fault(&value))
            .unwrap()
            .join()
            .unwrap()
    });
    assert_eq!(fault.as_deref(), Some(NULL));
}

/// A payload of the wrong JSON type is not a fault of the later pass; a fault
/// of the content is (us-east-1, 2026-12-30, each sent twice).
#[test]
fn a_payload_of_the_wrong_json_type_is_not_a_fault() {
    for value in [
        r#"{"BOOL":"yes"}"#,
        r#"{"S":5}"#,
        r#"{"N":5}"#,
        r#"{"B":"@@@"}"#,
        r#"{"L":{}}"#,
    ] {
        let value: serde_json::Value = serde_json::from_str(value).unwrap();
        assert_eq!(super::fault(&value), None, "{value}");
    }
}
