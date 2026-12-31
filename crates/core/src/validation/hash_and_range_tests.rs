// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CreateTable` with a secondary index key schema whose HASH and RANGE
//! elements name one attribute, and a table key schema of two HASH elements.
//! DynamoDB answered each row in us-east-1 on 2026-12-24, twice with the same
//! answer.

use serde_json::{Value, json};

use super::{validate_create_table, validate_recorded_table};
use crate::limits::LimitsConfig;
use crate::types::CreateTableInput;

const SAME_NAME: &str =
    "Both the Hash Key and the Range Key element in the KeySchema have the same name";

fn key(name: &str, key_type: &str) -> Value {
    json!({"AttributeName": name, "KeyType": key_type})
}

fn index(name: &str, keys: &Value) -> Value {
    json!({"IndexName": name, "KeySchema": keys, "Projection": {"ProjectionType": "ALL"}})
}

fn answer(keys: &Value, defs: &[&str], members: &Value) -> String {
    answer_with(keys, defs, members, validate_create_table)
}

fn answer_with(
    keys: &Value,
    defs: &[&str],
    members: &Value,
    validate: fn(&CreateTableInput, &LimitsConfig) -> Result<(), crate::error::DynamoDbError>,
) -> String {
    let defs: Vec<Value> = defs
        .iter()
        .map(|name| json!({"AttributeName": name, "AttributeType": "S"}))
        .collect();
    let mut body = json!({
        "TableName": "hash-and-range",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": keys,
        "AttributeDefinitions": defs,
    });
    body.as_object_mut()
        .expect("an object")
        .extend(members.as_object().expect("an object").clone());
    let input: CreateTableInput = serde_json::from_value(body).expect("the body reads");
    match validate(&input, &LimitsConfig::default()) {
        Ok(()) => "accepted".to_owned(),
        Err(e) => e.to_string(),
    }
}

#[test]
fn a_table_key_of_two_hash_elements_gets_the_service_text() {
    let message = answer(
        &json!([key("pk", "HASH"), key("sk", "HASH")]),
        &["pk", "sk"],
        &json!({}),
    );
    assert!(
        message.ends_with("Invalid KeySchema: The second KeySchemaElement is not a RANGE key type"),
        "{message}"
    );
}

#[test]
fn an_index_hash_and_range_on_one_name_is_refused() {
    let pk = json!([key("pk", "HASH")]);
    let pk_sk = json!([key("pk", "HASH"), key("sk", "RANGE")]);
    let gg = json!([key("g", "HASH"), key("g", "RANGE")]);
    let pp = json!([key("pk", "HASH"), key("pk", "RANGE")]);
    let rows = [
        (
            "gsi",
            &pk,
            &["pk", "g"][..],
            json!({"GlobalSecondaryIndexes": [index("idx", &gg)]}),
        ),
        (
            "gsi_range_first",
            &pk,
            &["pk", "g"][..],
            json!({"GlobalSecondaryIndexes": [index("idx", &json!([key("g", "RANGE"), key("g", "HASH")]))]}),
        ),
        (
            "gsi_name_not_defined",
            &pk,
            &["pk", "x"][..],
            json!({"GlobalSecondaryIndexes": [index("idx", &gg)]}),
        ),
        (
            "gsi_before_a_shape_fault",
            &pk,
            &["pk", "g", "h"][..],
            json!({"GlobalSecondaryIndexes": [index("ix1", &gg), index("ix2", &json!([key("h", "RANGE")]))]}),
        ),
        (
            "lsi",
            &pk_sk,
            &["pk", "sk"][..],
            json!({"LocalSecondaryIndexes": [index("idx", &pp)]}),
        ),
        (
            "lsi_range_first",
            &pk_sk,
            &["pk", "sk"][..],
            json!({"LocalSecondaryIndexes": [index("idx", &json!([key("pk", "RANGE"), key("pk", "HASH")]))]}),
        ),
        (
            "lsi_on_another_hash_key",
            &pk_sk,
            &["pk", "sk", "l"][..],
            json!({"LocalSecondaryIndexes": [index("idx", &json!([key("l", "HASH"), key("l", "RANGE")]))]}),
        ),
    ];
    for (label, keys, defs, members) in rows {
        let message = answer(keys, defs, &members);
        assert!(message.ends_with(SAME_NAME), "{label}: {message}");
    }
}

#[test]
fn an_earlier_index_with_an_undefined_key_answers_first() {
    let undefined = "Some index key attributes are not defined in AttributeDefinitions";
    let gsis = json!({"GlobalSecondaryIndexes": [
        index("ix1", &json!([key("h", "HASH")])),
        index("ix2", &json!([key("g", "HASH"), key("g", "RANGE")])),
    ]});
    let message = answer(&json!([key("pk", "HASH")]), &["pk", "x"], &gsis);
    assert!(message.contains(undefined), "gsi: {message}");
    let lsis = json!({"LocalSecondaryIndexes": [
        index("ix1", &json!([key("pk", "HASH"), key("l", "RANGE")])),
        index("ix2", &json!([key("pk", "HASH"), key("pk", "RANGE")])),
    ]});
    let message = answer(
        &json!([key("pk", "HASH"), key("sk", "RANGE")]),
        &["pk", "sk"],
        &lsis,
    );
    assert!(message.contains(undefined), "lsi: {message}");
}

#[test]
fn a_table_without_a_range_key_answers_ahead_of_the_lsi_rule() {
    let pp = json!([key("pk", "HASH"), key("pk", "RANGE")]);
    let message = answer(
        &json!([key("pk", "HASH")]),
        &["pk", "x"],
        &json!({"LocalSecondaryIndexes": [index("idx", &pp)]}),
    );
    assert!(
        message.contains("Table KeySchema does not have a range key"),
        "{message}"
    );
}

/// A restore skips the rule, as it skips the repeated-name rule, so a table
/// that an earlier release created with such an index still restores.
#[test]
fn a_recorded_table_keeps_its_index() {
    let gsis = json!({"GlobalSecondaryIndexes": [index("idx", &json!([key("g", "HASH"), key("g", "RANGE")]))]});
    let lsis = json!({"LocalSecondaryIndexes": [index("idx", &json!([key("pk", "HASH"), key("pk", "RANGE")]))]});
    let pk = json!([key("pk", "HASH")]);
    let pk_sk = json!([key("pk", "HASH"), key("sk", "RANGE")]);
    assert_eq!(
        answer_with(&pk, &["pk", "g"], &gsis, validate_recorded_table),
        "accepted"
    );
    assert_eq!(
        answer_with(&pk_sk, &["pk", "sk"], &lsis, validate_recorded_table),
        "accepted"
    );
}

/// Faults the service answers ahead of the rule (measured 2026-12-24, twice
/// each). Each row holds one index whose HASH and RANGE elements name one
/// attribute.
#[test]
fn the_service_answers_these_faults_ahead_of_the_rule() {
    let pk = json!([key("pk", "HASH")]);
    let pk_sk = json!([key("pk", "HASH"), key("sk", "RANGE")]);
    let gg = index("idx", &json!([key("g", "HASH"), key("g", "RANGE")]));
    let pp = json!([key("pk", "HASH"), key("pk", "RANGE")]);
    let lsi_l = index("lsi", &json!([key("pk", "HASH"), key("l", "RANGE")]));
    let mut include_lsi = lsi_l.clone();
    include_lsi["Projection"] = json!({"ProjectionType": "INCLUDE"});
    let mut include_gsi = index("ix1", &json!([key("h", "HASH")]));
    include_gsi["Projection"] = json!({"ProjectionType": "INCLUDE"});
    let one = json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    let mut gg_with_throughput = gg.clone();
    gg_with_throughput["ProvisionedThroughput"] = one;
    let six: Vec<Value> = std::iter::once(index("lx0", &pp))
        .chain("abcde".chars().map(|n| {
            index(
                &format!("lx{n}"),
                &json!([key("pk", "HASH"), key(&n.to_string(), "RANGE")]),
            )
        }))
        .collect();
    let no_range = "Table KeySchema does not have a range key";
    let undefined = "Some index key attributes are not defined in AttributeDefinitions";
    let include = "ProjectionType is INCLUDE, but NonKeyAttributes is not specified";
    let count = "LocalSecondaryIndexes count exceeds limit of 5";
    let rows = [
        // The faults of the LSIs, ahead of a GSI rule.
        (
            "gsi_lsi_no_range",
            &pk,
            &["pk", "g", "l"][..],
            json!({"GlobalSecondaryIndexes": [gg], "LocalSecondaryIndexes": [lsi_l]}),
            no_range,
        ),
        (
            "gsi_lsi_undefined",
            &pk_sk,
            &["pk", "sk", "g"][..],
            json!({"GlobalSecondaryIndexes": [gg], "LocalSecondaryIndexes": [lsi_l]}),
            undefined,
        ),
        (
            "gsi_on_demand_throughput_lsi_undefined",
            &pk_sk,
            &["pk", "sk", "g"][..],
            json!({"GlobalSecondaryIndexes": [gg_with_throughput], "LocalSecondaryIndexes": [lsi_l]}),
            undefined,
        ),
        (
            "gsi_lsi_include",
            &pk_sk,
            &["pk", "sk", "g", "l"][..],
            json!({"GlobalSecondaryIndexes": [gg], "LocalSecondaryIndexes": [include_lsi]}),
            include,
        ),
        (
            "gsi_two_lsis_of_one_name",
            &pk_sk,
            &["pk", "sk", "g", "l"][..],
            json!({"GlobalSecondaryIndexes": [gg], "LocalSecondaryIndexes": [lsi_l, index("lsi", &pk_sk)]}),
            "Duplicate index name: lsi",
        ),
        // The projection of an earlier index.
        (
            "gsi_after_gsi_include",
            &pk,
            &["pk", "g", "h"][..],
            json!({"GlobalSecondaryIndexes": [include_gsi, gg]}),
            include,
        ),
        (
            "lsi_after_lsi_include",
            &pk_sk,
            &["pk", "sk", "l"][..],
            json!({"LocalSecondaryIndexes": [include_lsi, index("ix2", &pp)]}),
            include,
        ),
        // The LSI count, ahead of the range key check too.
        (
            "first_of_six_lsis",
            &pk_sk,
            &["pk", "sk", "a", "b", "c", "d", "e"][..],
            json!({"LocalSecondaryIndexes": six}),
            count,
        ),
        (
            "first_of_six_lsis_no_range",
            &pk,
            &["pk", "a", "b", "c", "d", "e"][..],
            json!({"LocalSecondaryIndexes": six}),
            count,
        ),
        // The table key definitions, ahead of an LSI rule.
        (
            "lsi_table_key_undefined",
            &pk_sk,
            &["sk", "x"][..],
            json!({"LocalSecondaryIndexes": [index("idx", &pp)]}),
            "Keys: [sk, pk]",
        ),
        // The GSI billing check, the table key definitions and the definition
        // count, ahead of a GSI rule.
        (
            "gsi_on_demand_throughput",
            &pk,
            &["pk", "g"][..],
            json!({"GlobalSecondaryIndexes": [gg_with_throughput]}),
            "ProvisionedThroughput should not be specified for index: idx",
        ),
        (
            "gsi_table_key_undefined",
            &pk,
            &["g", "x"][..],
            json!({"GlobalSecondaryIndexes": [gg]}),
            "Keys: [pk]",
        ),
        (
            "gsi_one_definition",
            &pk,
            &["pk"][..],
            json!({"GlobalSecondaryIndexes": [gg]}),
            "Some index key attribute have no definition",
        ),
    ];
    for (label, keys, defs, members, want) in rows {
        let message = answer(keys, defs, &members);
        assert!(message.contains(want), "{label}: {message}");
    }
}

/// A later LSI's undefined key answers after an earlier LSI's rule.
#[test]
fn a_later_lsi_answers_after_the_rule() {
    let pp = json!([key("pk", "HASH"), key("pk", "RANGE")]);
    let members = json!({"LocalSecondaryIndexes": [
        index("ix1", &pp),
        index("ix2", &json!([key("pk", "HASH"), key("l", "RANGE")])),
    ]});
    let message = answer(
        &json!([key("pk", "HASH"), key("sk", "RANGE")]),
        &["pk", "sk"],
        &members,
    );
    assert!(message.ends_with(SAME_NAME), "{message}");
}

/// An LSI whose HASH and RANGE elements name one attribute answers ahead of
/// every fault of a GSI key schema (measured 2026-12-24, twice each), and the
/// GSI billing check reads only the GSIs up to the one that answers. The last
/// three rows pin the order of the checks that run before a GSI's rule.
#[test]
fn an_lsi_rule_answers_ahead_of_gsi_faults() {
    let pk = json!([key("pk", "HASH")]);
    let pk_sk = json!([key("pk", "HASH"), key("sk", "RANGE")]);
    let pp = json!([key("pk", "HASH"), key("pk", "RANGE")]);
    let lsi_pp = json!([index("lsi", &pp)]);
    let one = json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    let gsi_with = |name: &str, keys: &Value| {
        let mut gsi = index(name, keys);
        gsi["ProvisionedThroughput"] = one.clone();
        gsi
    };
    let provisioned = |gsis: Vec<Value>| {
        json!({
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": one,
            "GlobalSecondaryIndexes": gsis,
            "LocalSecondaryIndexes": lsi_pp,
        })
    };
    let beside_lsi = |keys: Value| json!({"GlobalSecondaryIndexes": [index("ix1", &keys)], "LocalSecondaryIndexes": lsi_pp});
    let hash_range_h = json!([key("h", "HASH"), key("h", "RANGE")]);
    let hash_only = json!([key("h", "HASH")]);
    let rows = [
        (
            "gsi_range_only",
            &pk_sk,
            beside_lsi(json!([key("h", "RANGE")])),
        ),
        (
            "gsi_range_only_provisioned",
            &pk_sk,
            provisioned(vec![gsi_with("ix1", &json!([key("h", "RANGE")]))]),
        ),
        (
            "gsi_range_then_hash",
            &pk_sk,
            beside_lsi(json!([key("h", "RANGE"), key("x", "HASH")])),
        ),
        (
            "gsi_hash_twice",
            &pk_sk,
            beside_lsi(json!([key("h", "HASH"), key("h", "HASH")])),
        ),
        (
            "gsi_five_hash",
            &pk_sk,
            beside_lsi(json!(["a", "b", "c", "d", "e"].map(|n| key(n, "HASH")))),
        ),
        // A GSI listed before the one with a throughput on an on-demand table.
        (
            "gsi_rule_before_a_later_gsi_throughput",
            &pk,
            json!({"GlobalSecondaryIndexes": [index("ix1", &hash_range_h), gsi_with("ix2", &hash_only)]}),
        ),
        // A later GSI's undefined key answers after an earlier GSI's rule.
        (
            "gsi_rule_before_a_later_undefined_key",
            &pk,
            json!({"GlobalSecondaryIndexes": [index("ix1", &hash_range_h), index("ix2", &hash_only)]}),
        ),
        // Two LSIs of one name answer after the LSI rule.
        (
            "lsi_rule_before_duplicate_lsi_names",
            &pk_sk,
            json!({"LocalSecondaryIndexes": [index("lsi", &pp), index("lsi", &json!([key("pk", "HASH"), key("l", "RANGE")]))]}),
        ),
    ];
    for (label, keys, members) in rows {
        let defs: &[&str] = if label == "gsi_rule_before_a_later_undefined_key" {
            &["pk", "g"]
        } else {
            &["pk", "sk", "h", "g"]
        };
        let message = answer(keys, defs, &members);
        assert!(message.ends_with(SAME_NAME), "{label}: {message}");
    }
}

/// The checks that answer ahead of an LSI faults and a GSI rule, one row each
/// (measured 2026-12-24). The GSI definition count and two LSIs of one name
/// answer after the LSI faults.
#[test]
fn lsi_faults_answer_ahead_of_the_gsi_count_and_lsi_names() {
    let gg = index("idx", &json!([key("g", "HASH"), key("g", "RANGE")]));
    let lsi_l = index("lsi", &json!([key("pk", "HASH"), key("l", "RANGE")]));
    let no_range = answer(
        &json!([key("pk", "HASH")]),
        &["pk"],
        &json!({"GlobalSecondaryIndexes": [gg], "LocalSecondaryIndexes": [lsi_l]}),
    );
    assert!(
        no_range.contains("Table KeySchema does not have a range key"),
        "{no_range}"
    );
    let undefined = answer(
        &json!([key("pk", "HASH"), key("sk", "RANGE")]),
        &["pk", "sk", "g"],
        &json!({"GlobalSecondaryIndexes": [gg], "LocalSecondaryIndexes": [lsi_l, lsi_l]}),
    );
    assert!(
        undefined.contains("Some index key attributes are not defined in AttributeDefinitions"),
        "{undefined}"
    );
}
