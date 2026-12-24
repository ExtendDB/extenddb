// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use serde::Deserialize;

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

/// `ExpressionAttributeValues` maps and the service's answer (us-east-1,
/// 2026-12-24, each sent twice with the same answer, on UpdateItem, PutItem,
/// DeleteItem, Query, Scan and TransactWriteItems alike).
#[test]
fn a_map_with_an_unreadable_value_names_the_fault_with_its_key() {
    let cases = [
        (r#"{":b":{"NULL":false}}"#, NULL.to_owned()),
        (r#"{":v":{"M":{"e":{"NULL":false}}}}"#, NULL.to_owned()),
        (r#"{":v":{"L":[{"NULL":false}]}}"#, NULL.to_owned()),
        (r#"{":b":{"NULL":false},":a":{"S":"x"}}"#, NULL.to_owned()),
        (r#"{":b":{"SS":[]}}"#, SS_EMPTY.to_owned()),
        (r#"{":b":{"NULL":false},":a":{}}"#, keyed(NULL, ":b")),
        (r#"{":a":{},":b":{"NULL":false}}"#, keyed(NULL, ":b")),
        (
            r#"{":v":{"M":{"b":{},"e":{"NULL":false}}}}"#,
            keyed(NULL, ":v"),
        ),
        (
            r#"{":v":{"M":{"e":{"NULL":false},"b":{}}}}"#,
            keyed(NULL, ":v"),
        ),
        (r#"{":b":{"SS":[]},":a":{}}"#, keyed(SS_EMPTY, ":b")),
        (r#"{":a":{}}"#, keyed(EMPTY, ":a")),
        (r#"{":v":{"M":{"b":{}}}}"#, keyed(EMPTY, ":v")),
        (r#"{":v":{"L":[{},{"NULL":false}]}}"#, keyed(EMPTY, ":v")),
        (
            r#"{":a":{"M":{"x":{}}},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{},":c":{"NULL":false},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (
            r#"{":a":{"S":"x","N":"1"},":b":{"NULL":false}}"#,
            keyed(NULL, ":b"),
        ),
        (r#"{":a":{},":b":{"S":"x","N":"1"}}"#, keyed(SEVERAL, ":b")),
        (
            r#"{":a":{},":b":{"N":"abc"}}"#,
            keyed(
                "The parameter cannot be converted to a numeric value: abc",
                ":b",
            ),
        ),
        (r#"{":v":{"SS":["a",null]}}"#, keyed(NULL_MEMBER, ":v")),
        (
            r#"{":v":{"SS":["a",null]},":e":{}}"#,
            keyed(NULL_MEMBER, ":v"),
        ),
        (r#"{":a":null,":b":{"NULL":false}}"#, keyed(NULL, ":b")),
        (
            r#"{":b":{"NULL":false},":a":{"S":null}}"#,
            keyed(NULL, ":b"),
        ),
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
    ];
    for (values, expected) in cases {
        assert_eq!(read(values), expected, "{values}");
    }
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
