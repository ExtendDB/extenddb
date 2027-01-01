// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The key schema rules of an `UpdateTable` index `Create`, through
//! [`crate::gsi_updates::validate_gsi_updates`]. Every expected sentence was
//! measured against Amazon DynamoDB on 2026-12-09, except the rows of
//! `the_repeated_name_rule_and_the_length_rule_answer_in_request_order`, which
//! were measured on 2026-12-10 (see the module docs), and the key type rows
//! from `schema` on, which were measured on 2026-12-28.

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

/// Four HASH elements, then RANGE elements: a valid key schema of up to 8.
fn hash_then_range(names: impl IntoIterator<Item = String>) -> Value {
    Value::Array(
        names
            .into_iter()
            .enumerate()
            .map(|(i, n)| json!({ "AttributeName": n, "KeyType": if i < 4 { "HASH" } else { "RANGE" } }))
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
        json!([create("gix", hash_then_range(eight.clone()))]),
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
                    hash_then_range(names("a", start + 8 * i..start + 8 * i + 8)),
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

/// A key schema written as `"h1 H, r1 R"`.
fn schema(spec: &str) -> Value {
    Value::Array(
        spec.split(", ")
            .map(|e| {
                let (name, key_type) = e.split_once(' ').unwrap();
                let key_type = if key_type == "H" { "HASH" } else { "RANGE" };
                json!({ "AttributeName": name, "KeyType": key_type })
            })
            .collect(),
    )
}

fn defined(spec: &str) -> Option<Value> {
    Some(defs(spec.split(' ').map(str::to_owned)))
}

const NOT_HASH: &str = "Invalid KeySchema: The first KeySchemaElement is not a HASH key type";
const PRECEDE: &str = "One or more parameter values were invalid: All HASH key attributes must \
     precede RANGE key attributes in the KeySchema";
const HASH_MAX: &str = "One or more parameter values were invalid: The KeySchema exceeds the \
     maximum allowed number of HASH key attributes";
const RANGE_MAX: &str = "One or more parameter values were invalid: The KeySchema exceeds the \
     maximum allowed number of RANGE key attributes";

/// The key types of a `Create`, as the service answers them (measured
/// 2026-12-28, twice per row, on a table name that does not exist). The
/// elements are walked in order and the first fault answers.
#[test]
fn a_created_index_key_schema_is_refused_by_its_key_types() {
    let rows: &[(&str, &str, &str)] = &[
        ("g R", "g", NOT_HASH),
        ("b R, a H", "a b", NOT_HASH),
        ("r1 R, r2 R", "r1 r2", NOT_HASH),
        ("r1 R, r2 R, r3 R, r4 R, r5 R", "r1 r2 r3 r4 r5", NOT_HASH),
        (
            "r R, h1 H, h2 H, h3 H, h4 H, h5 H",
            "r h1 h2 h3 h4 h5",
            NOT_HASH,
        ),
        ("h1 H, r1 R, h2 H", "h1 r1 h2", PRECEDE),
        ("h1 H, r1 R, r2 R, h2 H", "h1 r1 r2 h2", PRECEDE),
        (
            "h1 H, r1 R, h2 H, h3 H, h4 H, h5 H",
            "h1 r1 h2 h3 h4 h5",
            PRECEDE,
        ),
        (
            "h1 H, h2 H, h3 H, h4 H, r1 R, h5 H",
            "h1 h2 h3 h4 r1 h5",
            PRECEDE,
        ),
        (
            "h1 H, r1 R, r2 R, r3 R, r4 R, h2 H, r5 R",
            "h1 r1 r2 r3 r4 r5 h2",
            PRECEDE,
        ),
        ("h1 H, h2 H, h3 H, h4 H, h5 H", "h1 h2 h3 h4 h5", HASH_MAX),
        (
            "h1 H, h2 H, h3 H, h4 H, h5 H, r1 R, r2 R, r3 R",
            "h1 h2 h3 h4 h5 r1 r2 r3",
            HASH_MAX,
        ),
        (
            "h1 H, h2 H, h3 H, h4 H, h5 H, r1 R, h6 H",
            "h1 h2 h3 h4 h5 r1 h6",
            HASH_MAX,
        ),
        (
            "h1 H, r1 R, r2 R, r3 R, r4 R, r5 R",
            "h1 r1 r2 r3 r4 r5",
            RANGE_MAX,
        ),
        (
            "h1 H, r1 R, r2 R, r3 R, r4 R, r5 R, h2 H",
            "h1 r1 r2 r3 r4 r5 h2",
            RANGE_MAX,
        ),
    ];
    for (keys, definitions, expected) in rows {
        let input = request(
            json!([create("gsi1597", schema(keys))]),
            defined(definitions),
        );
        match validate_gsi_updates(&input) {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, *expected, "{keys}"),
            other => panic!("{keys}: {other:?}"),
        }
    }
    for keys in [
        "h1 H, h2 H, h3 H, h4 H",
        "h1 H, h2 H, h3 H, h4 H, r1 R, r2 R, r3 R, r4 R",
    ] {
        let definitions = keys.replace(" H", "").replace(" R", "").replace(',', "");
        let input = request(
            json!([create("gsi1597", schema(keys))]),
            defined(&definitions),
        );
        assert!(validate_gsi_updates(&input).is_ok(), "{keys}");
    }
}

/// The key types answer after every other rule of the `Create` and of the
/// elements before it, and before a later element's undefined key, two
/// actions and WarmThroughput rule (measured 2026-12-28, twice per row). A
/// later element's member rules answer first, as the last row shows.
#[test]
fn the_key_types_answer_after_the_other_rules_of_their_element() {
    const UNDEFINED: &str = "One or more parameter values were invalid: Some index key \
         attributes are not defined in AttributeDefinitions.";
    let one = |keys: &str, definitions: Option<Value>| {
        message(validate_gsi_updates(&request(
            json!([create("gsi1597", schema(keys))]),
            definitions,
        )))
    };
    assert!(one("g R", defined("x")).starts_with(UNDEFINED));
    assert!(one("h1 H, h2 H, h3 H, h4 H, h5 H", defined("x h1 h2 h3 h4")).starts_with(UNDEFINED));
    assert!(one("h1 H, r1 R, h2 H", defined("x h1 r1")).starts_with(UNDEFINED));
    for (keys, definitions) in [
        ("g R", Some(json!([]))),
        ("h1 H, h2 H, h3 H, h4 H, h5 H", defined("h1 h2 h3 h4")),
        ("g R, h H", defined("g")),
    ] {
        assert_eq!(
            one(keys, definitions),
            "Invalid KeySchema: Some index key attribute have no definition"
        );
    }
    assert_eq!(
        one("g R", None),
        "One or more parameter values were invalid: AttributeDefinitions is not specified for \
         index: gsi1597"
    );
    assert_eq!(
        one("g R, g R", defined("g x")),
        "The KeySchema contains multiple key attributes with the same name"
    );
    assert_eq!(
        one("a R, a H", defined("a b")),
        "Both the Hash Key and the Range Key element in the KeySchema have the same name"
    );
    assert_eq!(
        one("g R", defined("g g")),
        "Attribute Name is duplicated: g"
    );
    assert_eq!(
        one("h1 H, r1 R, h2 H", defined("h1 r1 h2 h1")),
        "Attribute Name is duplicated: h1"
    );

    let two = |second: Value, first_undefined: bool| {
        let first = if first_undefined {
            create("gsi2", schema("x H"))
        } else {
            create("gsi1597", schema("g R"))
        };
        message(validate_gsi_updates(&request(
            json!([first, second]),
            defined("g y"),
        )))
    };
    assert_eq!(two(create("gsi2", schema("x H")), false), NOT_HASH);
    assert!(two(create("gsi1597", schema("g R")), true).starts_with(UNDEFINED));
    let valid_first = json!([
        create("gsi2", schema("y H")),
        create("gsi1597", schema("g R"))
    ]);
    assert_eq!(
        message(validate_gsi_updates(&request(valid_first, defined("g y")))),
        NOT_HASH
    );
    let mut both = create("gsi2", schema("g H"));
    both["Delete"] = json!({ "IndexName": "gsi3" });
    assert_eq!(two(both, false), NOT_HASH);
    let warm = json!({ "Update": {
        "IndexName": "gsi3",
        "WarmThroughput": { "ReadUnitsPerSecond": 13000 },
        "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 },
    }});
    assert_eq!(two(warm, false), NOT_HASH);
    assert_eq!(
        two(json!({ "Delete": { "IndexName": "a" } }), false),
        "1 validation error detected: Value 'a' at 'globalSecondaryIndexUpdates.2.member.delete.\
         indexName' failed to satisfy constraint: Member must have length greater than or equal \
         to 3"
    );
}

/// The key types of a `Create` answer before the request's stream rules
/// (measured 2026-12-28, twice): `StreamEnabled` without a view type beside a
/// `Create` keyed `[g RANGE]` gets the key type sentence.
#[tokio::test]
async fn the_key_types_answer_before_the_stream_rules() {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let ctx = crate::test_context::catalog_context(&dir).await;
    let body = json!({
        "TableName": "missing",
        "AttributeDefinitions": defined("g").unwrap(),
        "GlobalSecondaryIndexUpdates": [create("gsi1597", schema("g R"))],
        "StreamSpecification": { "StreamEnabled": true },
    });
    let err = crate::handle_update_table(body, &ctx)
        .await
        .expect_err("refused");
    assert_eq!(
        (err.error_type(), err.message()),
        ("ValidationException", NOT_HASH)
    );
}
