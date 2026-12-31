// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use serde_json::{Value, json};

use crate::error::DynamoDbError;
use crate::limits::LimitsConfig;
use crate::validation::{DUPLICATE_KEY_ATTRIBUTE, validate_create_table};

const MISSING: &str =
    "One or more parameter values were invalid: ProvisionedThroughput is not specified for index: ";

fn gsi(name: &str, keys: Value, throughput: bool) -> Value {
    let mut index = json!({
        "IndexName": name,
        "KeySchema": keys,
        "Projection": { "ProjectionType": "KEYS_ONLY" },
    });
    if throughput {
        index["ProvisionedThroughput"] = json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
    }
    index
}

fn hash(name: &str) -> Value {
    json!([{ "AttributeName": name, "KeyType": "HASH" }])
}

fn table(gsis: Value) -> Value {
    json!({
        "TableName": "t1692",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": "g", "AttributeType": "S" },
            { "AttributeName": "h", "AttributeType": "S" },
        ],
        "BillingMode": "PROVISIONED",
        "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 },
        "GlobalSecondaryIndexes": gsis,
    })
}

fn message(body: Value) -> String {
    match validate_create_table(
        &serde_json::from_value(body).unwrap(),
        &LimitsConfig::default(),
    ) {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_first_gsi_without_throughput_is_named() {
    let both = table(json!([
        gsi("gsi1", hash("g"), false),
        gsi("gsi2", hash("h"), false)
    ]));
    assert_eq!(message(both), format!("{MISSING}gsi1"));
    let second = table(json!([
        gsi("gsi1", hash("g"), true),
        gsi("gsi2", hash("h"), false)
    ]));
    assert_eq!(message(second), format!("{MISSING}gsi2"));
}

#[test]
fn billing_mode_absent_is_provisioned() {
    let mut body = table(json!([
        gsi("gsi1", hash("g"), false),
        gsi("gsi2", hash("h"), true)
    ]));
    body.as_object_mut().unwrap().remove("BillingMode");
    assert_eq!(message(body), format!("{MISSING}gsi1"));
}

#[test]
fn an_on_demand_gsi_without_throughput_is_accepted() {
    let mut body = table(json!([
        gsi("gsi1", hash("g"), false),
        gsi("gsi2", hash("h"), false)
    ]));
    body["BillingMode"] = json!("PAY_PER_REQUEST");
    body.as_object_mut()
        .unwrap()
        .remove("ProvisionedThroughput");
    validate_create_table(
        &serde_json::from_value(body).unwrap(),
        &LimitsConfig::default(),
    )
    .unwrap();
}

fn repeated(name: &str) -> Value {
    json!([
        { "AttributeName": name, "KeyType": "HASH" },
        { "AttributeName": name, "KeyType": "HASH" },
    ])
}

#[test]
fn the_index_s_own_faults_come_after() {
    let range_only = json!([{ "AttributeName": "g", "KeyType": "RANGE" }]);
    for (what, keys) in [
        ("range only", range_only),
        ("undefined", hash("q")),
        ("repeated", repeated("g")),
    ] {
        let body = table(json!([
            gsi("gsi1", keys, false),
            gsi("gsi2", hash("h"), true)
        ]));
        assert_eq!(message(body), format!("{MISSING}gsi1"), "{what}");
    }
}

// The first three rows were measured on DynamoDB in us-east-1 on
// 2026-12-10, twice each, and are recorded in
// `tests/test_provisioned_gsi_throughput.py`. An index that names an
// attribute twice answers its own sentence when it comes before the GSI
// without throughput, and so does an LSI that does. The GSI that repeats a
// name in the two GSI rows has two HASH elements of one name, a valid GSI
// key shape, so those rows place the repeat against the throughput
// sentence only. The LSI row, `[pk HASH, pk HASH]`, breaks the LSI key
// schema rule too, because its second element is not RANGE, so that row
// also places the repeat before that rule (2 of 2 on 2026-12-16). When the
// GSI without throughput comes first and the repeat is in `gsi2`, the
// throughput sentence answers (`the_index_s_own_faults_come_after` covers
// the repeat in the GSI without throughput itself). The last row has no
// GSI without throughput, and `h` is defined but not used: the
// repeated-name sentence answers (measured on 2026-12-13, twice).
#[test]
fn a_repeated_name_is_answered_by_its_place_in_the_order() {
    let mut lsi = table(json!([gsi("gsi1", hash("g"), false)]));
    lsi["KeySchema"] = json!([
        { "AttributeName": "pk", "KeyType": "HASH" },
        { "AttributeName": "h", "KeyType": "RANGE" },
    ]);
    lsi["LocalSecondaryIndexes"] = json!([{
        "IndexName": "lsi1",
        "KeySchema": repeated("pk"),
        "Projection": { "ProjectionType": "KEYS_ONLY" },
    }]);
    let rows = [
        (
            "a repeat in an earlier GSI",
            table(json!([
                gsi("gsi1", repeated("g"), true),
                gsi("gsi2", hash("h"), false)
            ])),
            DUPLICATE_KEY_ATTRIBUTE.to_owned(),
        ),
        (
            "a repeat in a later GSI",
            table(json!([
                gsi("gsi1", hash("g"), false),
                gsi("gsi2", repeated("h"), true)
            ])),
            format!("{MISSING}gsi1"),
        ),
        (
            "a repeat in an LSI",
            lsi,
            DUPLICATE_KEY_ATTRIBUTE.to_owned(),
        ),
        (
            "a GSI with throughput that names an attribute twice",
            table(json!([gsi("gsi1", repeated("g"), true)])),
            DUPLICATE_KEY_ATTRIBUTE.to_owned(),
        ),
    ];
    for (what, body, expected) in rows {
        assert_eq!(message(body), expected, "{what}");
    }
}

#[test]
fn an_earlier_gsi_s_faults_come_first() {
    let range_only = json!([{ "AttributeName": "g", "KeyType": "RANGE" }]);
    let shape = message(table(json!([
        gsi("gsi1", range_only, true),
        gsi("gsi2", hash("h"), false)
    ])));
    assert!(shape.contains("KeySchema"), "{shape}");
    let undefined = message(table(json!([
        gsi("gsi1", hash("q"), true),
        gsi("gsi2", hash("h"), false)
    ])));
    assert!(undefined.contains("Keys: [q]"), "{undefined}");
}

#[test]
fn the_table_key_and_local_index_faults_come_first() {
    let mut undefined = table(json!([
        gsi("gsi1", hash("g"), false),
        gsi("gsi2", hash("h"), true)
    ]));
    undefined["KeySchema"] = hash("zz");
    assert!(message(undefined).contains("Keys: [zz]"));

    let mut no_range = table(json!([
        gsi("gsi1", hash("g"), false),
        gsi("gsi2", hash("h"), true)
    ]));
    no_range["LocalSecondaryIndexes"] = json!([{
        "IndexName": "lsi1",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }, { "AttributeName": "g", "KeyType": "RANGE" }],
        "Projection": { "ProjectionType": "INCLUDE" },
    }]);
    assert!(message(no_range.clone()).contains("does not have a range key"));

    no_range["KeySchema"] = json!([
        { "AttributeName": "pk", "KeyType": "HASH" },
        { "AttributeName": "h", "KeyType": "RANGE" },
    ]);
    assert!(message(no_range).contains("ProjectionType is INCLUDE"));
}

#[test]
fn an_empty_gsi_key_schema_keeps_its_answer() {
    let body = table(json!([
        gsi("gsi1", json!([]), false),
        gsi("gsi2", hash("h"), true)
    ]));
    assert!(message(body).contains("No defined key schema for index: gsi1"));
    // The empty key schema on another index than the one without throughput.
    let body = table(json!([
        gsi("gsi1", hash("g"), false),
        gsi("gsi2", json!([]), true)
    ]));
    assert!(message(body).contains("No defined key schema for index: gsi2"));
}

fn with_vector(vector: Value) -> Value {
    let mut body = table(json!([gsi("gsi1", hash("g"), false)]));
    body["VectorIndexes"] = json!([vector]);
    body
}

fn vector() -> Value {
    json!({
        "IndexName": "vidx",
        "Dimensions": 4,
        "DistanceFunction": "COSINE",
        "VectorAttribute": { "AttributeName": "emb" },
        "Projection": { "ProjectionType": "ALL" },
    })
}

#[test]
fn vector_index_member_constraints_come_first() {
    let mut zero = vector();
    zero["Dimensions"] = json!(0);
    assert!(message(with_vector(zero)).contains("'vectorIndexes.1.member.dimensions'"));
    let mut short = vector();
    short["IndexName"] = json!("ab");
    assert!(message(with_vector(short)).contains("'vectorIndexes.1.member.indexName'"));
    let mut bare = vector();
    bare.as_object_mut().unwrap().remove("Projection");
    assert!(message(with_vector(bare)).contains("'vectorIndexes.1.member.projection'"));
}

#[test]
fn an_empty_vector_attribute_name_comes_first() {
    let mut nameless = vector();
    nameless["VectorAttribute"] = json!({ "AttributeName": "" });
    assert_eq!(
        message(with_vector(nameless)),
        "VectorAttribute.AttributeName must not be empty"
    );
}

#[test]
fn an_earlier_gsi_s_projection_comes_first() {
    let mut include = gsi("gsi1", hash("g"), true);
    include["Projection"] = json!({ "ProjectionType": "INCLUDE" });
    let body = table(json!([include, gsi("gsi2", hash("h"), false)]));
    assert_eq!(
        message(body),
        "One or more parameter values were invalid: ProjectionType is INCLUDE, but \
         NonKeyAttributes is not specified"
    );
}

#[test]
fn an_undefined_table_key_comes_before_the_local_index_faults() {
    let mut body = table(json!([gsi("gsi1", hash("g"), false)]));
    body["KeySchema"] = json!([
        { "AttributeName": "pk", "KeyType": "HASH" },
        { "AttributeName": "sk", "KeyType": "RANGE" },
    ]);
    body["AttributeDefinitions"] = json!([
        { "AttributeName": "sk", "AttributeType": "S" },
        { "AttributeName": "g", "AttributeType": "S" },
        { "AttributeName": "l", "AttributeType": "S" },
    ]);
    body["LocalSecondaryIndexes"] = json!([{
        "IndexName": "lsi1",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }, { "AttributeName": "l", "KeyType": "RANGE" }],
        "Projection": { "ProjectionType": "INCLUDE" },
    }]);
    assert!(message(body).contains("Keys: [sk, pk]"));
}

#[test]
fn the_other_vector_index_rules_come_after() {
    let mut wide = vector();
    wide["Dimensions"] = json!(4097);
    assert_eq!(message(with_vector(wide)), format!("{MISSING}gsi1"));
    assert_eq!(message(with_vector(vector())), format!("{MISSING}gsi1"));
}

const SPECIFIED: &str = "One or more parameter values were invalid: ProvisionedThroughput \
                         should not be specified for index: ";

fn on_demand(gsis: Value) -> Value {
    let mut body = table(gsis);
    body["BillingMode"] = json!("PAY_PER_REQUEST");
    body.as_object_mut()
        .unwrap()
        .remove("ProvisionedThroughput");
    body
}

fn keys(elements: &[(&str, &str)]) -> Value {
    elements
        .iter()
        .map(|(name, kind)| json!({ "AttributeName": name, "KeyType": kind }))
        .collect()
}

fn with_local(mut body: Value, lsi_keys: Value, projection: &str) -> Value {
    body["KeySchema"] = keys(&[("pk", "HASH"), ("sk", "RANGE")]);
    body["AttributeDefinitions"]
        .as_array_mut()
        .unwrap()
        .extend([json!({ "AttributeName": "sk", "AttributeType": "S" })]);
    body["LocalSecondaryIndexes"] = json!([{
        "IndexName": "lsi1",
        "KeySchema": lsi_keys,
        "Projection": { "ProjectionType": projection },
    }]);
    body
}

// Measured in us-east-1 on 2026-12-28, each request twice: on an on-demand
// table, a GSI with throughput answers before its own key schema shape and
// an undefined key of its own, and before the shape of a GSI listed after
// it.
#[test]
fn an_on_demand_gsi_with_throughput_comes_before_its_own_shape() {
    let rows = [
        ("first key RANGE", keys(&[("g", "RANGE")])),
        (
            "HASH after RANGE",
            keys(&[("g", "HASH"), ("h", "RANGE"), ("pk", "HASH")]),
        ),
        (
            "five HASH",
            keys(&[
                ("g", "HASH"),
                ("h", "HASH"),
                ("pk", "HASH"),
                ("a", "HASH"),
                ("b", "HASH"),
            ]),
        ),
        (
            "five RANGE",
            keys(&[
                ("g", "HASH"),
                ("h", "RANGE"),
                ("pk", "RANGE"),
                ("a", "RANGE"),
                ("b", "RANGE"),
                ("c", "RANGE"),
            ]),
        ),
        ("undefined and first key RANGE", keys(&[("q", "RANGE")])),
        ("own key repeated", repeated("g")),
    ];
    for (what, gsi_keys) in rows {
        let body = on_demand(json!([gsi("gsi1", gsi_keys, true)]));
        assert_eq!(
            message(body),
            format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST"),
            "{what}"
        );
    }
    let later_shape = on_demand(json!([
        gsi("gsi1", hash("h"), true),
        gsi("gsi2", keys(&[("g", "RANGE")]), false)
    ]));
    assert_eq!(
        message(later_shape),
        format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST")
    );
    let mut stream = on_demand(json!([gsi("gsi1", keys(&[("g", "RANGE")]), true)]));
    stream["StreamSpecification"] = json!({ "StreamEnabled": true });
    assert_eq!(
        message(stream),
        format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST")
    );
}

// Measured in us-east-1 on 2026-12-28, each request twice: the index the
// sentence names is the first GSI that has a throughput, past index 0.
#[test]
fn an_on_demand_gsi_with_throughput_past_the_first_is_named() {
    let rows = [
        (
            "G1",
            gsi("gsiA", hash("h"), false),
            gsi("gsiB", keys(&[("g", "RANGE")]), true),
            "gsiB",
        ),
        (
            "G2",
            gsi("gsiA", hash("h"), false),
            gsi("gsiB", hash("g"), true),
            "gsiB",
        ),
        (
            "G3",
            gsi("gsiA", hash("h"), false),
            gsi("gsiB", repeated("g"), true),
            "gsiB",
        ),
        (
            "G4",
            gsi("gsiA", hash("h"), true),
            gsi("gsiB", hash("g"), true),
            "gsiA",
        ),
        (
            "G5",
            gsi("gsiA", hash("h"), true),
            gsi("gsiB", keys(&[("g", "RANGE")]), true),
            "gsiA",
        ),
    ];
    for (what, first, second, named) in rows {
        assert_eq!(
            message(on_demand(json!([first, second]))),
            format!("{SPECIFIED}{named} when BillingMode is PAY_PER_REQUEST"),
            "{what}"
        );
    }
}

// The same measurements: an undefined table key, the faults of an LSI and
// the faults of a GSI listed before answer first.
#[test]
fn an_on_demand_gsi_with_throughput_comes_after_the_earlier_faults() {
    let earlier_shape = on_demand(json!([
        gsi("gsi1", keys(&[("g", "RANGE")]), false),
        gsi("gsi2", hash("h"), true)
    ]));
    assert!(message(earlier_shape).contains("KeySchema"));
    let earlier_undefined = on_demand(json!([
        gsi("gsi1", hash("q"), false),
        gsi("gsi2", hash("h"), true)
    ]));
    assert!(message(earlier_undefined).contains("Keys: [q]"));
    let earlier_repeat = on_demand(json!([
        gsi("gsi1", repeated("g"), false),
        gsi("gsi2", hash("h"), true)
    ]));
    assert_eq!(message(earlier_repeat), DUPLICATE_KEY_ATTRIBUTE);
    let mut include = gsi("gsi1", hash("g"), false);
    include["Projection"] = json!({ "ProjectionType": "INCLUDE" });
    let earlier_projection = on_demand(json!([include, gsi("gsi2", hash("h"), true)]));
    assert!(message(earlier_projection).contains("ProjectionType is INCLUDE"));
    let mut undefined_table_key = on_demand(json!([gsi("gsi1", hash("g"), true)]));
    undefined_table_key["KeySchema"] = hash("zz");
    assert!(message(undefined_table_key).contains("Keys: [zz]"));

    let gsis = || on_demand(json!([gsi("gsi1", keys(&[("g", "RANGE")]), true)]));
    let rows = [
        (
            "LSI one element",
            with_local(gsis(), hash("pk"), "KEYS_ONLY"),
            "lsi1",
        ),
        (
            "LSI two HASH",
            with_local(gsis(), keys(&[("pk", "HASH"), ("h", "HASH")]), "KEYS_ONLY"),
            "second KeySchemaElement is not a RANGE",
        ),
        (
            "LSI other HASH",
            with_local(gsis(), keys(&[("g", "HASH"), ("h", "RANGE")]), "KEYS_ONLY"),
            "HASH key",
        ),
        (
            "LSI undefined key",
            with_local(gsis(), keys(&[("pk", "HASH"), ("q", "RANGE")]), "KEYS_ONLY"),
            "Keys: [q, pk]",
        ),
        (
            "LSI projection",
            with_local(gsis(), keys(&[("pk", "HASH"), ("h", "RANGE")]), "INCLUDE"),
            "ProjectionType is INCLUDE",
        ),
    ];
    for (what, body, expected) in rows {
        let answer = message(body);
        assert!(
            answer.contains(expected) && !answer.contains(SPECIFIED),
            "{what}: {answer}"
        );
    }
    let mut no_range = with_local(gsis(), keys(&[("pk", "HASH"), ("h", "RANGE")]), "KEYS_ONLY");
    no_range["KeySchema"] = hash("pk");
    assert!(message(no_range).contains("does not have a range key"));
}

// Measured in us-east-1 on 2026-12-28, each request twice: the sentence of
// the named index answers before that index's projection.
#[test]
fn an_on_demand_gsi_with_throughput_comes_before_its_own_projection() {
    let mut include = gsi("gsi1", hash("g"), true);
    include["Projection"] = json!({ "ProjectionType": "INCLUDE" });
    assert_eq!(
        message(on_demand(json!([include]))),
        format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST")
    );
}

// With an empty key schema on the request, the key schema checks run as
// before this rule and check the throughput of their own index only. The
// service answers the member constraint of the empty key schema for these
// bodies (#1109, #2814), so these rows pin ExtendDB's answer, not the
// service's.
#[test]
fn an_empty_key_schema_leaves_the_key_schema_checks_to_run_per_index() {
    let repeat_first = on_demand(json!([
        gsi("gsi1", repeated("g"), false),
        gsi("gsi2", hash("h"), true),
        gsi("gsi3", json!([]), false)
    ]));
    assert_eq!(message(repeat_first), DUPLICATE_KEY_ATTRIBUTE);
    let empty_second = on_demand(json!([
        gsi("gsi1", hash("g"), true),
        gsi("gsi2", json!([]), false)
    ]));
    assert!(message(empty_second).contains("No defined key schema for index: gsi2"));
}
