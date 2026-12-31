// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CreateTable` with two index faults, read from the request body as the
//! handler reads it. DynamoDB answered each row in us-east-1 on 2026-12-29,
//! twice each; `tests/test_create_table_index_fault_order.py` sends the same
//! rows and more over the wire.

use serde_json::{Value, json};

use super::validate_create_table;
use crate::limits::LimitsConfig;
use crate::types::CreateTableInput;

const INVALID: &str = "One or more parameter values were invalid: ";

/// An on-demand table keyed on `pk` and `sk`, with `pk`, `sk`, `g`, `h` and
/// `l` defined, and `members` added.
fn request(members: Value) -> Value {
    let defs: Vec<Value> = ["pk", "sk", "g", "h", "l"]
        .iter()
        .map(|n| json!({"AttributeName": n, "AttributeType": "S"}))
        .collect();
    let mut body = json!({
        "TableName": "index-fault-order",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        "AttributeDefinitions": defs,
    });
    let Value::Object(members) = members else {
        unreachable!("members is an object")
    };
    body.as_object_mut().expect("an object").extend(members);
    body
}

fn index(name: &str, keys: &[(&str, &str)], projection: &str) -> Value {
    let keys: Vec<Value> = keys
        .iter()
        .map(|(n, t)| json!({"AttributeName": n, "KeyType": t}))
        .collect();
    json!({"IndexName": name, "KeySchema": keys, "Projection": {"ProjectionType": projection}})
}

fn answer(body: &Value) -> String {
    let input: CreateTableInput = serde_json::from_value(body.clone()).expect("the body reads");
    validate_create_table(&input, &LimitsConfig::default())
        .expect_err("the request is refused")
        .to_string()
}

/// The error's text ends with `expected`, after the error class.
fn assert_answer(body: &Value, expected: &str) {
    let message = answer(body);
    assert!(message.ends_with(expected), "{message}");
}

fn include() -> String {
    format!("{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified")
}

const LSI: &[(&str, &str)] = &[("pk", "HASH"), ("l", "RANGE")];
const GSI: &[(&str, &str)] = &[("g", "HASH")];
const G_RANGE: &[(&str, &str)] = &[("g", "RANGE")];

#[test]
fn an_lsi_fault_comes_before_a_gsi_key_schema_fault() {
    let body = request(json!({
        "LocalSecondaryIndexes": [index("lsi1", LSI, "INCLUDE")],
        "GlobalSecondaryIndexes": [index("gsi1", G_RANGE, "KEYS_ONLY")],
    }));
    assert_answer(&body, &include());
}

#[test]
fn a_gsi_projection_comes_before_a_later_gsi_key_schema_fault() {
    let body = request(json!({
        "GlobalSecondaryIndexes": [
            index("gsiA", GSI, "INCLUDE"),
            index("gsiB", G_RANGE, "KEYS_ONLY"),
        ],
    }));
    assert_answer(&body, &include());
}

#[test]
fn an_lsi_projection_comes_before_a_later_lsi_key_schema_fault() {
    let body = request(json!({
        "LocalSecondaryIndexes": [
            index("lsiA", LSI, "INCLUDE"),
            index("lsiB", &[("pk", "HASH"), ("l", "HASH")], "KEYS_ONLY"),
        ],
    }));
    assert_answer(&body, &include());
}

#[test]
fn a_repeated_lsi_name_comes_before_a_gsi_fault_and_its_projection() {
    let gsi_shape = request(json!({
        "LocalSecondaryIndexes": [index("dup", LSI, "KEYS_ONLY"), index("dup", LSI, "KEYS_ONLY")],
        "GlobalSecondaryIndexes": [index("gsi1", G_RANGE, "KEYS_ONLY")],
    }));
    let own_projection = request(json!({
        "LocalSecondaryIndexes": [index("dup", LSI, "KEYS_ONLY"), index("dup", LSI, "INCLUDE")],
    }));
    for body in [gsi_shape, own_projection] {
        assert_answer(&body, &format!("{INVALID}Duplicate index name: dup"));
    }
}

#[test]
fn a_name_shared_with_an_lsi_comes_before_the_gsi_projection() {
    let body = request(json!({
        "LocalSecondaryIndexes": [index("dup", LSI, "KEYS_ONLY")],
        "GlobalSecondaryIndexes": [index("dup", GSI, "INCLUDE")],
    }));
    assert_answer(&body, &format!("{INVALID}Duplicate index name: dup"));
}

#[test]
fn the_lsi_count_comes_before_an_lsi_key_schema_fault() {
    let mut lsis = vec![index("lsi0", &[("pk", "HASH"), ("l", "HASH")], "KEYS_ONLY")];
    lsis.extend((1..6).map(|i| index(&format!("lsi{i}"), LSI, "KEYS_ONLY")));
    let message = answer(&request(json!({"LocalSecondaryIndexes": lsis})));
    // The service's text is `Number of LocalSecondaryIndexes exceeds
    // per-table limit of 5`; the count text differs (#1041).
    assert!(
        message.contains("LocalSecondaryIndexes") && message.contains("limit of 5"),
        "{message}"
    );
}

#[test]
fn a_table_without_a_range_key_comes_before_an_lsi_key_schema_fault() {
    let mut body = request(json!({
        "LocalSecondaryIndexes": [index("lsi1", &[("pk", "HASH"), ("l", "HASH")], "KEYS_ONLY")],
    }));
    body["KeySchema"] = json!([{"AttributeName": "pk", "KeyType": "HASH"}]);
    body["AttributeDefinitions"] = json!([
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "l", "AttributeType": "S"},
    ]);
    assert_answer(
        &body,
        "Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex",
    );
}

#[test]
fn on_demand_gsi_throughput_is_answered_at_the_start_of_its_index() {
    let mut with_throughput = index("gsiB", G_RANGE, "KEYS_ONLY");
    with_throughput["ProvisionedThroughput"] =
        json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    let after_lsi = request(json!({
        "LocalSecondaryIndexes": [index("lsi1", LSI, "INCLUDE")],
        "GlobalSecondaryIndexes": [with_throughput.clone()],
    }));
    assert_answer(&after_lsi, &include());
    let after_earlier_gsi = request(json!({
        "GlobalSecondaryIndexes": [index("gsiA", GSI, "INCLUDE"), with_throughput.clone()],
    }));
    assert_answer(&after_earlier_gsi, &include());
    let before_its_key_schema = request(json!({"GlobalSecondaryIndexes": [with_throughput]}));
    assert_answer(
        &before_its_key_schema,
        &format!(
            "{INVALID}ProvisionedThroughput should not be specified for index: gsiB when \
             BillingMode is PAY_PER_REQUEST"
        ),
    );
}

#[test]
fn an_empty_gsi_key_schema_comes_first() {
    // The service's text is the member constraint on
    // `globalSecondaryIndexes.<n>.member.keySchema` (#1041).
    let empty = format!("{INVALID}No defined key schema for index: gsiB");
    let rows = [
        (
            "an LSI projection",
            request(json!({
                "LocalSecondaryIndexes": [index("lsi1", LSI, "INCLUDE")],
                "GlobalSecondaryIndexes": [index("gsiB", &[], "KEYS_ONLY")],
            })),
        ),
        (
            "an earlier GSI projection",
            request(json!({
                "GlobalSecondaryIndexes": [index("gsiA", GSI, "INCLUDE"), index("gsiB", &[], "KEYS_ONLY")],
            })),
        ),
        (
            "an earlier GSI key schema",
            request(json!({
                "GlobalSecondaryIndexes": [
                    index("gsiA", G_RANGE, "KEYS_ONLY"),
                    index("gsiB", &[], "KEYS_ONLY"),
                ],
            })),
        ),
    ];
    for (what, body) in rows {
        let message = answer(&body);
        assert!(message.ends_with(&empty), "{what}: {message}");
    }
}
