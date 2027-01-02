// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::WriteReadPrefix;

const NULL: &str = "One or more parameter values were invalid: Null attribute value types must have the value of true";
const EMPTY_NAME: &str =
    "ExpressionAttributeNames contains invalid value: Empty attribute name for key #c";

const PUT: &[&str] = &["Item"];
const UPDATE: &[&str] = &["Key", "AttributeUpdates"];
const DELETE: &[&str] = &["Key"];

fn answer(body: &Value, text: &str) -> String {
    let items = if body.get("Item").is_some() {
        PUT
    } else if body.get("AttributeUpdates").is_some() {
        UPDATE
    } else {
        DELETE
    };
    answer_for(body, items, text)
}

fn answer_for(body: &Value, items: &[&str], text: &str) -> String {
    match WriteReadPrefix::of(body, items)
        .apply(DynamoDbError::ValidationException(text.to_owned()))
    {
        DynamoDbError::ValidationException(msg) => msg,
        other => panic!("{other:?}"),
    }
}

fn prefixed(text: &str) -> String {
    format!("1 validation error detected: {text}")
}

/// Bodies of the three writes and the service's answer (us-east-1,
/// 2026-12-24, each sent twice with the same answer).
#[test]
fn value_refusals_get_the_prefix_unless_a_value_is_unreadable() {
    let nf = json!({"NULL": false});
    for body in [
        json!({"Item": {"pk": {"S": "k"}, "a": nf}}),
        json!({"Item": {"pk": {"S": "k"}, "a": {"L": [nf]}}}),
        json!({"Key": {"pk": nf}}),
        json!({"Expected": {"a": {"Value": nf}}}),
        json!({"Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [nf]}}}),
        json!({"AttributeUpdates": {"c": {"Action": "PUT", "Value": nf}}}),
        json!({"ExpressionAttributeValues": {":v": nf}}),
        json!({"ExpressionAttributeValues": {":b": nf, ":a": {"S": "x"}}}),
    ] {
        assert_eq!(answer(&body, NULL), prefixed(NULL), "{body}");
    }
    for body in [
        json!({"Item": {"pk": {"S": "k"}, "a": nf, "b": {}}}),
        json!({"Item": {"pk": {"S": "k"}, "b": {}, "a": nf}}),
        json!({"Item": {"pk": {"S": "k"}, "a": nf}, "Expected": {"x": {"Value": {}}}}),
        json!({"Item": {"pk": {"S": "k"}, "a": nf}, "ExpressionAttributeValues": {":e": {}}}),
        json!({"Key": {"pk": nf}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": {}}}}),
        json!({
            "AttributeUpdates": {"c": {"Action": "PUT", "Value": nf}},
            "Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}},
        }),
    ] {
        assert_eq!(answer(&body, NULL), NULL, "{body}");
    }
    for text in [
        "One or more parameter values were invalid: An string set  may not be empty",
        "One or more parameter values were invalid: An number set  may not be empty",
        "One or more parameter values were invalid: Binary sets should not be empty",
        r#"One or more parameter values were invalid: Input collection ["a", "a"] contains duplicates."#,
    ] {
        let body = json!({"Item": {"pk": {"S": "k"}}});
        assert_eq!(answer(&body, text), prefixed(text));
    }
}

#[test]
fn a_null_set_member_and_other_refusals_stay_bare() {
    let body = json!({"Item": {"pk": {"S": "k"}}});
    for text in [
        "One or more parameter values were invalid: An string set may not have a null string as a member",
        "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is empty, must contain exactly one of the supported datatypes for key :a",
        "1 validation error detected: x",
        // The members as sent: a `BS` with a member that only the second
        // reading decodes (measured 2026-11-22 and 2027-01-02).
        "One or more parameter values were invalid: Input collection [//Q=, YQ==, //Q=]of type BS contains duplicates.",
    ] {
        assert_eq!(answer(&body, text), text);
    }
}

#[test]
fn an_empty_name_gets_the_prefix_unless_a_name_is_null() {
    for names in [json!({"#c": ""}), json!({"#b": "x", "#c": ""})] {
        let body = json!({"ExpressionAttributeNames": names});
        assert_eq!(answer(&body, EMPTY_NAME), prefixed(EMPTY_NAME));
    }
    for names in [json!({"#c": "", "#b": null}), json!({"#b": null, "#c": ""})] {
        let body = json!({"ExpressionAttributeNames": names});
        assert_eq!(answer(&body, EMPTY_NAME), EMPTY_NAME);
    }
}

fn keyed(text: &str, key: &str) -> String {
    format!("ExpressionAttributeValues contains invalid value: {text} for key {key}")
}

/// A member the operation does not define is not read, and a JSON null as an
/// `Expected` or `AttributeUpdates` `Value` does not count (us-east-1,
/// 2026-12-24, each sent twice).
#[test]
fn only_the_members_of_the_operation_count() {
    let nf = json!({"NULL": false});
    for (body, items) in [
        (json!({"Item": {"a": nf}, "Key": {"pk": {}}}), PUT),
        (
            json!({"Item": {"a": nf}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": {}}}}),
            PUT,
        ),
        (json!({"Key": {"pk": nf}, "Item": {"b": {}}}), DELETE),
        (json!({"Key": {"pk": nf}, "Item": {"b": {}}}), UPDATE),
        (
            json!({"Item": {"i": nf}, "Expected": {"e": {"Value": null}}}),
            PUT,
        ),
        (
            json!({"Key": {"pk": nf}, "Expected": {"e": {"Value": null}}}),
            UPDATE,
        ),
        (
            json!({"Key": {"pk": nf}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": null}}}),
            UPDATE,
        ),
        (
            json!({"Key": {"pk": nf}, "Expected": {"e": {"Value": null}}}),
            DELETE,
        ),
    ] {
        assert_eq!(answer_for(&body, items, NULL), prefixed(NULL), "{body}");
    }
    let body = json!({"Key": {"pk": nf}, "Expected": {"e": {"ComparisonOperator": "EQ", "AttributeValueList": [null]}}});
    assert_eq!(answer_for(&body, UPDATE, NULL), NULL);
}

/// In the later pass neither prefix is sent, and a keyed value fault comes
/// ahead of an empty name (us-east-1, 2026-12-24, each sent twice).
#[test]
fn the_later_pass_sends_both_refusals_bare_and_keys_the_value_first() {
    let nf = json!({"NULL": false});
    let names = json!({"#c": "", "#d": null});
    let body = json!({"Item": {"a": nf}, "ExpressionAttributeNames": names});
    assert_eq!(answer_for(&body, PUT, NULL), NULL);
    // The item is read ahead of the names, whatever the body order.
    assert_eq!(answer_for(&body, PUT, EMPTY_NAME), NULL);
    let body = json!({
        "Item": {"pk": {"S": "k"}, "i": {}},
        "ExpressionAttributeNames": {"#c": ""},
        "ExpressionAttributeValues": {":v": nf},
    });
    let empty =
        "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
    assert_eq!(answer_for(&body, PUT, EMPTY_NAME), empty);
    // Item attributes in the order the service visits them (#2784).
    let body = json!({"Item": {"pk": {"S": "k"}, "b": {}, "a": nf}});
    assert_eq!(answer_for(&body, PUT, empty), NULL);
    let body =
        json!({"Item": {"pk": {"S": "k"}, "z": null}, "ExpressionAttributeNames": {"#c": ""}});
    assert_eq!(
        answer_for(&body, PUT, EMPTY_NAME),
        "The supplied Item contains a null AttributeValue: z is null"
    );
    let body = json!({"Key": {"pk": nf}, "ExpressionAttributeNames": names});
    assert_eq!(answer_for(&body, UPDATE, NULL), NULL);
    let body = json!({
        "ExpressionAttributeNames": {"#c": ""},
        "ExpressionAttributeValues": {":a": {"S": "x", "Q": 1}},
    });
    assert_eq!(answer_for(&body, UPDATE, EMPTY_NAME), EMPTY_NAME);
    for (value, text) in [
        (
            json!({}),
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
        (
            json!({"S": null}),
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
        (
            json!(null),
            "The supplied Item contains a null AttributeValue",
        ),
        (
            json!({"M": {"e": {}}}),
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
    ] {
        let body = json!({
            "ExpressionAttributeNames": {"#c": ""},
            "ExpressionAttributeValues": {":v": value},
        });
        assert_eq!(
            answer_for(&body, DELETE, EMPTY_NAME),
            keyed(text, ":v"),
            "{body}"
        );
    }
    let body = json!({
        "ExpressionAttributeNames": {"#c": "", "#d": null},
        "ExpressionAttributeValues": {":v": nf},
    });
    assert_eq!(answer_for(&body, UPDATE, EMPTY_NAME), keyed(NULL, ":v"));
    assert_eq!(answer_for(&body, UPDATE, NULL), keyed(NULL, ":v"));
}

/// A JSON null as an `Expected` entry, or as an `AttributeUpdates` entry of
/// `UpdateItem`, starts the later pass (us-east-1, 2026-12-30, each sent
/// twice).
#[test]
fn a_null_entry_starts_the_later_pass() {
    let nf = json!({"NULL": false});
    for (body, items) in [
        (
            json!({"Item": {"pk": {"S": "k"}, "a": nf}, "Expected": {"e": null}}),
            PUT,
        ),
        (json!({"Key": {"pk": nf}, "Expected": {"e": null}}), DELETE),
        (json!({"Key": {"pk": nf}, "Expected": {"e": null}}), UPDATE),
        (
            json!({"Key": {"pk": nf}, "AttributeUpdates": {"c": null}}),
            UPDATE,
        ),
    ] {
        assert_eq!(answer_for(&body, items, NULL), NULL, "{body}");
    }
    let body = json!({"Item": {"pk": {"S": "k"}, "a": nf}, "AttributeUpdates": {"c": null}});
    assert_eq!(answer_for(&body, PUT, NULL), prefixed(NULL));
}

/// The `Expected` entries are taken in the order the service visits them
/// (us-east-1, 2026-12-30, each sent twice).
#[test]
fn the_later_pass_takes_expected_in_the_order_the_service_visits_it() {
    let body = json!({"Key": {"pk": {"S": "k"}}, "Expected": {
        "a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"NS": [null]}]},
        "zz": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]},
        "u": {"Value": {"S": null}},
    }});
    let empty =
        "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
    let ns_null = "One or more parameter values were invalid: Numeric sets may not contain null";
    assert_eq!(answer_for(&body, DELETE, ns_null), empty);
}

/// `ExpressionAttributeValues` is taken in the order the service visits it
/// (us-east-1, 2026-12-30, each sent twice).
#[test]
fn the_later_pass_takes_the_values_in_the_order_the_service_visits_them() {
    let body = json!({
        "Key": {"pk": {"S": "k"}},
        "ExpressionAttributeNames": {"#c": "", "#d": null},
        "ExpressionAttributeValues": {":a": {"SS": []}, ":c": {"NULL": false}},
    });
    let ss_empty = "One or more parameter values were invalid: An string set  may not be empty";
    for text in [EMPTY_NAME, ss_empty] {
        assert_eq!(answer_for(&body, UPDATE, text), keyed(NULL, ":c"));
    }
}

/// A value of the wrong JSON type is not a fault of the later pass
/// (us-east-1, 2026-12-30, each sent twice).
#[test]
fn a_value_of_the_wrong_json_type_is_not_the_later_pass_fault() {
    let empty =
        "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes";
    let body = json!({"Item": {"pk": {"S": "k"}, "y": {}, "x": {"BOOL": "yes"}}});
    assert_eq!(answer_for(&body, PUT, empty), empty);
    for value in [json!({"BOOL": "yes"}), json!({"S": 5}), json!({"B": "@@@"})] {
        let body = json!({
            "Item": {"pk": {"S": "k"}, "x": value},
            "ExpressionAttributeValues": {":a": {}},
        });
        assert_eq!(
            answer_for(&body, PUT, &keyed(empty, ":a")),
            keyed(empty, ":a"),
            "{body}"
        );
    }
}
