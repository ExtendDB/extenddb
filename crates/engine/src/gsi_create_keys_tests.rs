// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The key schema rules of an `UpdateTable` index `Create`, through
//! [`crate::gsi_updates::validate_gsi_updates`]. Every expected sentence was
//! measured against Amazon DynamoDB on 2026-12-09, except the rows of
//! `the_repeated_name_rule_and_the_length_rule_answer_in_request_order`, which
//! were measured on 2026-12-10 (see the module docs).

use std::sync::mpsc;
use std::time::Duration;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{DeleteGsiAction, GlobalSecondaryIndexUpdate, UpdateTableInput};
use serde_json::{Value, json};

use crate::gsi_updates::validate_gsi_updates;

fn keys(names: impl IntoIterator<Item = String>) -> Value {
    Value::Array(
        names
            .into_iter()
            .map(|n| json!({ "AttributeName": n, "KeyType": "HASH" }))
            .collect(),
    )
}

fn defs(names: impl IntoIterator<Item = String>) -> Value {
    Value::Array(
        names
            .into_iter()
            .map(|n| json!({ "AttributeName": n, "AttributeType": "S" }))
            .collect(),
    )
}

fn names(prefix: &str, range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|i| format!("{prefix}{i:07}")).collect()
}

fn create(name: &str, key_schema: Value) -> Value {
    json!({ "Create": {
        "IndexName": name,
        "KeySchema": key_schema,
        "Projection": { "ProjectionType": "ALL" },
    }})
}

fn request(updates: Value, definitions: Option<Value>) -> UpdateTableInput {
    let mut body = json!({ "TableName": "t", "GlobalSecondaryIndexUpdates": updates });
    if let Some(d) = definitions {
        body["AttributeDefinitions"] = d;
    }
    serde_json::from_value(body).unwrap()
}

fn message(result: Result<(), DynamoDbError>) -> String {
    match result.expect_err("refused") {
        DynamoDbError::ValidationException(m) => m,
        other => panic!("{other:?}"),
    }
}

fn too_long(names: &[String]) -> String {
    let elements = names
        .iter()
        .map(|n| format!("KeySchemaElement(attributeName={n}, keyType=HASH)"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "1 validation error detected: Value '[{elements}]' at 'keySchema' failed to satisfy \
         constraint: Member must have length less than or equal to 8"
    )
}

/// More than 8 elements answer the length sentence whether every key, no key
/// or some other attribute is defined, at the issue's 50,000 elements too; 8
/// defined elements pass.
#[test]
fn a_key_schema_over_eight_elements_is_refused_when_definitions_are_present() {
    for n in [9, 50, 50_000] {
        let k = names("a", 0..n);
        for d in [names("a", 0..n), Vec::new(), names("a", n..n + 1)] {
            let r = request(json!([create("gix", keys(k.clone()))]), Some(defs(d)));
            assert_eq!(message(validate_gsi_updates(&r)), too_long(&k), "{n} keys");
        }
    }
    let eight = names("a", 0..8);
    let r = request(
        json!([create("gix", keys(eight.clone()))]),
        Some(defs(eight)),
    );
    validate_gsi_updates(&r).expect("8 defined elements pass");
}

/// Without `AttributeDefinitions` the length is not checked: the answer names
/// the index whose key attributes have no definitions.
#[test]
fn without_definitions_the_length_is_not_checked() {
    let r = request(json!([create("gix", keys(names("a", 0..9)))]), None);
    assert_eq!(
        message(validate_gsi_updates(&r)),
        "One or more parameter values were invalid: AttributeDefinitions is not specified \
         for index: gix"
    );
}

/// The name, the throughput and an earlier element's undefined key answer
/// before a 9-element schema.
#[test]
fn earlier_rules_and_elements_answer_before_the_length() {
    let k = names("b", 0..9);
    let mut short = create("ab", keys(k.clone()));
    let r = request(json!([short.clone()]), Some(defs(k.clone())));
    assert!(message(validate_gsi_updates(&r)).contains("member.create.indexName"));
    short["Create"]["IndexName"] = json!("gix");
    short["Create"]["ProvisionedThroughput"] =
        json!({ "ReadCapacityUnits": 0, "WriteCapacityUnits": 0 });
    let r = request(json!([short]), Some(defs(k.clone())));
    assert!(message(validate_gsi_updates(&r)).ends_with("for index: gix"));
    let first = create("g1x", keys(["zz".to_owned()]));
    let r = request(
        json!([first, create("g2x", keys(k.clone()))]),
        Some(defs(k.clone())),
    );
    assert!(
        message(validate_gsi_updates(&r)).contains("Keys: [zz]"),
        "the first element's undefined key"
    );
    let r = request(
        json!([
            create("g1x", keys(names("b", 0..1))),
            create("g2x", keys(k.clone()))
        ]),
        Some(defs(k.clone())),
    );
    assert_eq!(message(validate_gsi_updates(&r)), too_long(&k));
}

/// The order of the repeated-name rule and the length rule, as the service
/// answers it: a repeated name in an earlier `Create` answers before the
/// length of a later one; a 9-element `Create` that comes first, or that
/// itself names an attribute twice, answers the length sentence.
#[test]
fn the_repeated_name_rule_and_the_length_rule_answer_in_request_order() {
    let nine = names("a", 0..9);
    let mut defined = nine.clone();
    defined.push("g".to_owned());
    let repeat = || create("g1x", keys(["g".to_owned(), "g".to_owned()]));
    let long = || create("g2x", keys(nine.clone()));
    let mut twice = nine.clone();
    twice[1] = twice[0].clone();

    let rows = [
        (
            "a repeating Create before a 9-element one",
            vec![repeat(), long()],
            defined.clone(),
            extenddb_core::validation::DUPLICATE_KEY_ATTRIBUTE.to_owned(),
        ),
        (
            "a 9-element Create before a repeating one",
            vec![long(), repeat()],
            defined.clone(),
            too_long(&nine),
        ),
        (
            "one 9-element Create that names a0000000 twice",
            vec![create("gix", keys(twice.clone()))],
            nine.clone(),
            too_long(&twice),
        ),
    ];
    for (what, updates, definitions, expected) in rows {
        let r = request(Value::Array(updates), Some(defs(definitions)));
        assert_eq!(message(validate_gsi_updates(&r)), expected, "{what}");
    }
}

/// The definition check costs one probe per key element: 2,000 `Create`
/// actions of 8 elements each, keyed on the last 16,000 of 150,000
/// definitions, are checked well inside the deadline. A scan of the whole
/// list per key makes 2.4 billion string compares here.
#[test]
fn the_definition_check_is_linear_in_the_request() {
    let (creates, definitions) = (2_000, 150_000);
    let start = definitions - 8 * creates;
    let updates = Value::Array(
        (0..creates)
            .map(|i| {
                create(
                    &format!("g{i:07}"),
                    keys(names("a", start + 8 * i..start + 8 * i + 8)),
                )
            })
            .collect(),
    );
    let r = request(updates, Some(defs(names("a", 0..definitions))));
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(validate_gsi_updates(&r).is_ok());
    });
    let passed = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the definition check finished within 5 s");
    assert!(passed, "every key is defined");
}

/// The member rules of a later element (index name of any action, a Create's
/// throughput, an empty Create key schema) answer before an earlier
/// element's 9-element key schema.
#[test]
fn a_later_elements_member_rules_answer_before_the_length() {
    let k = names("a", 0..9);
    let len9 = create("gix", keys(k.clone()));
    let long = "a".repeat(256);
    let mut tp0 = create("g2x", keys(names("a", 0..1)));
    tp0["Create"]["ProvisionedThroughput"] =
        json!({ "ReadCapacityUnits": 0, "WriteCapacityUnits": 0 });
    let warm = json!({ "ReadUnitsPerSecond": 12000 });
    let rows: [(Value, &str); 8] = [
        (
            create("ab", keys(names("b", 0..1))),
            "2.member.create.indexName",
        ),
        (
            json!({ "Delete": { "IndexName": "ab" } }),
            "2.member.delete.indexName",
        ),
        (
            json!({ "Update": { "IndexName": "ab", "WarmThroughput": warm } }),
            "2.member.update.indexName",
        ),
        (
            create(&long, keys(names("b", 0..1))),
            "2.member.create.indexName",
        ),
        (
            json!({ "Delete": { "IndexName": long } }),
            "2.member.delete.indexName",
        ),
        (
            create("g x!", keys(names("b", 0..1))),
            "2.member.create.indexName",
        ),
        (tp0, "for index: g2x"),
        (create("g2x", json!([])), "KeySchema must not be empty"),
    ];
    for (second, expected) in rows {
        let r = request(json!([len9.clone(), second]), Some(defs(k.clone())));
        let m = message(validate_gsi_updates(&r));
        assert!(m.contains(expected), "{expected}: {m}");
    }
}

#[test]
fn an_empty_key_schema_is_refused() {
    let r = request(
        json!([create("gix", json!([]))]),
        Some(defs(names("a", 0..1))),
    );
    assert_eq!(
        message(validate_gsi_updates(&r)),
        "One or more parameter values were invalid: KeySchema must not be empty for GSI \
         creation"
    );
}

/// The sentence lists every key of the index and every definition, each list
/// in the order of core's `key_definitions.rs`, comma and space separated.
#[test]
fn an_undefined_key_lists_every_key_and_every_definition() {
    let r = request(
        json!([create(
            "gix",
            keys(["a0000001".to_owned(), "zz".to_owned()])
        )]),
        Some(defs([
            "b".to_owned(),
            "a0000001".to_owned(),
            "c".to_owned(),
        ])),
    );
    assert_eq!(
        message(validate_gsi_updates(&r)),
        "One or more parameter values were invalid: Some index key attributes are not \
         defined in AttributeDefinitions. Keys: [a0000001, zz], AttributeDefinitions: \
         [a0000001, b, c]"
    );
}

/// The per-index rule costs one probe per name: 200,000 Deletes of distinct
/// indexes are checked well inside the deadline, where a scan of the names
/// seen so far makes 2 * 10^10 string compares.
#[test]
fn the_per_index_rule_is_linear_in_the_elements() {
    let mut r = request(json!([]), None);
    r.global_secondary_index_updates = Some(
        (0..200_000)
            .map(|i| GlobalSecondaryIndexUpdate {
                create: None,
                update: None,
                delete: Some(DeleteGsiAction {
                    index_name: format!("g{i:07}"),
                }),
            })
            .collect(),
    );
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx.send(validate_gsi_updates(&r).is_ok());
    });
    let passed = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the per-index rule finished within 5 s");
    assert!(passed, "every name is distinct and valid");
}
