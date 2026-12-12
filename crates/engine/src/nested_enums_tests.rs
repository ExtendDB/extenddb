// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB's answers to `CreateTable` and `UpdateTable` requests with a
//! `ProjectionType` or `StreamViewType` outside its set (measured in
//! us-east-1 on 2026-11-13 and 2026-11-14, and beside a member of the wrong
//! JSON type on 2026-11-17).

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use crate::dispatch;
use crate::partiql::test_context::context;

const PROJECTION_SET: &str = "ALL, INCLUDE, KEYS_ONLY";
const VIEW_SET: &str = "OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, NEW_IMAGE";
const VIEW: &str = "streamSpecification.streamViewType";
const ONE: &str = "1 validation error detected: ";

/// One fault of a `ValidationException` that lists member faults.
fn clause(value: &str, path: &str, constraint: &str) -> String {
    format!("Value '{value}' at '{path}' failed to satisfy constraint: {constraint}")
}

/// The text of the `ValidationException`, or `None` for a
/// `SerializationException`.
fn refused(value: &str, path: &str, set: &str) -> Option<String> {
    let constraint = format!("Member must satisfy enum value set: [{set}]");
    Some(format!("{ONE}{}", clause(value, path, &constraint)))
}

/// The faults of `first`, then of `second`, each the text of a
/// `ValidationException` with one fault.
fn both(first: Option<String>, second: Option<String>) -> Option<String> {
    let fault = |text: Option<String>| text.expect("one fault").replacen(ONE, "", 1);
    let (first, second) = (fault(first), fault(second));
    Some(format!("2 validation errors detected: {first}; {second}"))
}

fn projection(value: &str, member: &str) -> Option<String> {
    let path = format!("{member}.projection.projectionType");
    refused(value, &path, PROJECTION_SET)
}

fn defs(names: &[&str]) -> Value {
    names
        .iter()
        .map(|n| json!({"AttributeName": n, "AttributeType": "S"}))
        .collect()
}

fn index(name: &str, attr: &str, projection: &str) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": [{"AttributeName": attr, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": projection},
    })
}

/// `base` with `members` set on top.
fn with(mut base: Value, members: Value) -> Value {
    for (member, value) in members.as_object().expect("members are an object") {
        base[member] = value.clone();
    }
    base
}

/// A `CreateTable` of an on-demand table keyed on `pk`, with `members`.
fn create(members: Value) -> (&'static str, Value) {
    let base = json!({
        "TableName": "new",
        "AttributeDefinitions": defs(&["pk", "g"]),
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
    });
    ("CreateTable", with(base, members))
}

/// An `UpdateTable` of a table that does not exist, with `members`.
fn update(members: Value) -> (&'static str, Value) {
    (
        "UpdateTable",
        with(json!({"TableName": "missing"}), members),
    )
}

fn stream(enabled: bool, view: &str) -> Value {
    json!({"StreamSpecification": {"StreamEnabled": enabled, "StreamViewType": view}})
}

fn rows() -> Vec<((&'static str, Value), Option<String>)> {
    let bad_gsi = || json!({"GlobalSecondaryIndexes": [index("gsi", "g", "EVERY_ATTRIBUTE")]});
    let bad_create = || {
        json!({
            "AttributeDefinitions": defs(&["g"]),
            "GlobalSecondaryIndexUpdates": [{"Create": index("gsi", "g", "ALL_ATTRIBUTES")}],
        })
    };
    // A table keyed on pk and sk, with an LSI on l.
    let bad_lsi = || {
        json!({
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "lsi",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "INCLUDES"},
            }],
        })
    };
    let gsi_fault = projection("EVERY_ATTRIBUTE", "globalSecondaryIndexes.1.member");
    let create_fault = projection(
        "ALL_ATTRIBUTES",
        "globalSecondaryIndexUpdates.1.member.create",
    );
    let mut rows = vec![
        (
            create(bad_gsi()),
            projection("EVERY_ATTRIBUTE", "globalSecondaryIndexes.1.member"),
        ),
        (
            create(json!({
                "AttributeDefinitions": defs(&["pk", "g", "l"]),
                "GlobalSecondaryIndexes": [
                    index("gsi", "g", "ALL"),
                    index("gsi2", "l", "keys_only"),
                ],
            })),
            projection("keys_only", "globalSecondaryIndexes.2.member"),
        ),
        (
            create(with(
                bad_lsi(),
                json!({"AttributeDefinitions": defs(&["pk", "sk", "l"])}),
            )),
            projection("INCLUDES", "localSecondaryIndexes.1.member"),
        ),
        (
            update(bad_create()),
            projection(
                "ALL_ATTRIBUTES",
                "globalSecondaryIndexUpdates.1.member.create",
            ),
        ),
        (
            create(stream(false, "NEW_IMAGES")),
            refused("NEW_IMAGES", VIEW, VIEW_SET),
        ),
        (
            create(stream(true, "NEW_IMAGES")),
            refused("NEW_IMAGES", VIEW, VIEW_SET),
        ),
    ];
    for view in ["NEW_AND_OLD_IMAGE", "keys_only", "", "TOTAL"] {
        rows.push((update(stream(true, view)), refused(view, VIEW, VIEW_SET)));
    }
    // Two members outside their sets (measured 2026-11-17). The service lists
    // the GSIs, then the stream view type, then the LSIs, and on UpdateTable
    // the `Create` entries, then the stream view type.
    rows.extend([
        (
            create(json!({
                "AttributeDefinitions": defs(&["pk", "g", "l"]),
                "GlobalSecondaryIndexes": [
                    index("gsi", "g", "EVERY_ATTRIBUTE"),
                    index("gsi2", "l", "keys_only"),
                ],
            })),
            both(
                gsi_fault.clone(),
                projection("keys_only", "globalSecondaryIndexes.2.member"),
            ),
        ),
        (
            create(with(bad_gsi(), stream(true, "NEW_IMAGES"))),
            both(gsi_fault.clone(), refused("NEW_IMAGES", VIEW, VIEW_SET)),
        ),
        (
            create(with(
                bad_lsi(),
                with(
                    bad_gsi(),
                    json!({"AttributeDefinitions": defs(&["pk", "sk", "g", "l"])}),
                ),
            )),
            both(
                gsi_fault.clone(),
                projection("INCLUDES", "localSecondaryIndexes.1.member"),
            ),
        ),
        (
            update(with(bad_create(), stream(true, "NEW_IMAGES"))),
            both(create_fault.clone(), refused("NEW_IMAGES", VIEW, VIEW_SET)),
        ),
        (
            update(json!({
                "AttributeDefinitions": defs(&["g", "l"]),
                "GlobalSecondaryIndexUpdates": [
                    {"Create": index("gsi", "g", "ALL_ATTRIBUTES")},
                    {"Create": index("gsi2", "l", "keys_only")},
                ],
            })),
            both(
                create_fault,
                projection("keys_only", "globalSecondaryIndexUpdates.2.member.create"),
            ),
        ),
        // The stream view type comes ahead of the LSIs (measured 2026-11-17
        // in bodies with four faults, and 2026-11-30 with these two).
        (
            create({
                let mut body = with(bad_lsi(), stream(true, "new_image"));
                body["LocalSecondaryIndexes"][0]["Projection"]["ProjectionType"] =
                    json!("keys_only");
                with(
                    body,
                    json!({"AttributeDefinitions": defs(&["pk", "sk", "l"])}),
                )
            }),
            both(
                refused("new_image", VIEW, VIEW_SET),
                projection("keys_only", "localSecondaryIndexes.1.member"),
            ),
        ),
    ]);
    // The service lists the first ten faults, and its count says 10
    // (measured 2026-12-02 with twelve).
    let names: Vec<String> = (1..=12).map(|i| format!("g{i}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let creates: Vec<Value> = (1..=12)
        .map(|i| json!({"Create": index(&format!("gsi{i}"), names[i - 1], &format!("P{i}"))}))
        .collect();
    let constraint = format!("Member must satisfy enum value set: [{PROJECTION_SET}]");
    let ten: Vec<String> = (1..=10)
        .map(|i| {
            let path =
                format!("globalSecondaryIndexUpdates.{i}.member.create.projection.projectionType");
            clause(&format!("P{i}"), &path, &constraint)
        })
        .collect();
    rows.push((
        update(
            json!({"AttributeDefinitions": defs(&names), "GlobalSecondaryIndexUpdates": creates}),
        ),
        Some(format!("10 validation errors detected: {}", ten.join("; "))),
    ));
    // The service skips a member that the model of its structure does not
    // have, with all that the member holds, so the refusal of the value
    // stands. The last two rows hold members that the model has, and their
    // wrong JSON type answers first (measured 2026-12-07).
    let gsi_all = |members: Value| json!({"GlobalSecondaryIndexes": [with(index("gsi", "g", "all"), members)]});
    let all = projection("all", "globalSecondaryIndexes.1.member");
    let view_fault = refused("x", VIEW, VIEW_SET);
    let mut lsi_all = with(
        bad_lsi(),
        json!({"AttributeDefinitions": defs(&["pk", "sk", "l"])}),
    );
    lsi_all["LocalSecondaryIndexes"][0]["Projection"]["ProjectionType"] = json!("all");
    lsi_all["LocalSecondaryIndexes"][0]["ProvisionedThroughput"] = json!([1]);
    let projection_x =
        json!({"Projection": {"ProjectionType": "all", "XFoo": {"KeySchema": ["x"]}}});
    rows.extend([
        (
            create(with(
                gsi_all(json!({})),
                json!({"XFoo": {"KeySchema": ["x"]}}),
            )),
            all.clone(),
        ),
        (
            create(with(
                gsi_all(json!({})),
                json!({"Extra": {"Projection": [1]}}),
            )),
            all.clone(),
        ),
        (
            create(with(
                gsi_all(json!({})),
                json!({"Tags": [{"Key": "k", "Value": "v", "Update": 1}]}),
            )),
            all.clone(),
        ),
        (create(gsi_all(json!({"Delete": 1}))), all.clone()),
        (create(gsi_all(projection_x)), all),
        (
            create(lsi_all),
            projection("all", "localSecondaryIndexes.1.member"),
        ),
        (
            update(json!({
                "AttributeDefinitions": defs(&["g"]),
                "GlobalSecondaryIndexUpdates": [{"Create": with(
                    index("gsi", "g", "all"),
                    json!({"Extra": {"ProvisionedThroughput": [1]}}),
                )}],
            })),
            projection("all", "globalSecondaryIndexUpdates.1.member.create"),
        ),
        (
            update(json!({"StreamSpecification": {
                "StreamEnabled": true, "StreamViewType": "x", "Projection": 5,
            }})),
            view_fault.clone(),
        ),
        (
            update(with(stream(true, "x"), json!({"KeySchema": ["x"]}))),
            view_fault.clone(),
        ),
        (
            update(with(
                stream(true, "x"),
                json!({"ReplicaUpdates": [{"Create": {
                    "RegionName": "us-west-2", "ProvisionedThroughput": [1],
                }}]}),
            )),
            view_fault.clone(),
        ),
        (
            update(with(
                stream(true, "x"),
                json!({"AttributeDefinitions": [
                    {"AttributeName": "g", "AttributeType": "S", "KeyType": {}},
                ]}),
            )),
            view_fault,
        ),
        (
            update(with(
                stream(true, "x"),
                json!({"TableThroughputMode": {"PROVISIONED": null}}),
            )),
            None,
        ),
        (
            update(with(
                stream(true, "x"),
                json!({"ReplicaUpdates": [{"Create": [1]}]}),
            )),
            None,
        ),
    ]);
    // The public model reads each of these members as a structure, a list of
    // structures or an enum, written here with the wrong JSON type beside a
    // refused value. DynamoDB is expected to answer SerializationException,
    // as it does to the two rows above and the rows below. These rows are
    // not measured.
    let vector = |members: Value| {
        let index = json!({
            "IndexName": "v",
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "VectorAttribute": {"AttributeName": "vec"},
            "Projection": {"ProjectionType": "ALL"},
        });
        with(index, members)
    };
    let projection_object = || json!({"Projection": {"ProjectionType": {"ALL": null}}});
    let vector_attribute = || json!({"VectorAttribute": ["vec"]});
    for members in [
        json!({"GlobalTableWitnessUpdates": [{"Create": 5}]}),
        json!({"GlobalTableWitnessUpdates": [{"Delete": [1]}]}),
        json!({"GlobalTableWitnessUpdates": [5]}),
        json!({"MultiRegionConsistency": {"STRONG": null}}),
        json!({"GlobalTableSettingsReplicationMode": {"ENABLED": null}}),
        json!({"ReplicaUpdates": [{"Create": {
            "RegionName": "us-west-2", "ProvisionedThroughputOverride": [1],
        }}]}),
        json!({"ReplicaUpdates": [{"Create": {
            "RegionName": "us-west-2", "TableClassOverride": {"STANDARD": null},
        }}]}),
        json!({"ReplicaUpdates": [{"Update": {
            "RegionName": "us-west-2",
            "GlobalSecondaryIndexes": [{"IndexName": "g", "OnDemandThroughputOverride": [1]}],
        }}]}),
        json!({"VectorIndexUpdates": [{"Delete": ["v"]}]}),
        json!({"VectorIndexUpdates": [{"Create": vector(projection_object())}]}),
        json!({"VectorIndexUpdates": [{"Create": vector(vector_attribute())}]}),
        json!({"MultiRegionConsistency": ["STRONG"]}),
        json!({"MultiRegionConsistency": 5}),
        json!({"GlobalTableSettingsReplicationMode": ["ENABLED"]}),
        json!({"GlobalTableWitnessUpdates": {"Create": {"RegionName": "us-west-2"}}}),
        json!({"GlobalTableWitnessUpdates": "x"}),
        json!({"ReplicaUpdates": [{"Create": {
            "RegionName": "us-west-2", "TableClassOverride": ["STANDARD"],
        }}]}),
        json!({"ReplicaUpdates": [{"Update": {
            "RegionName": "us-west-2", "GlobalSecondaryIndexes": {"IndexName": "g"},
        }}]}),
        json!({"SSESpecification": {"Enabled": true, "SSEType": ["KMS"]}}),
    ] {
        rows.push((update(with(stream(true, "x"), members)), None));
    }
    for members in [
        json!({"VectorIndexes": [vector(projection_object())]}),
        json!({"VectorIndexes": [vector(vector_attribute())]}),
        json!({"VectorIndexes": [vector(json!({"SearchSchema": [
            {"AttributeName": "s", "SearchSchemaElementType": {"HASH": null}},
        ]}))]}),
        json!({"GlobalTableSettingsReplicationMode": {"ENABLED": null}}),
        json!({"GlobalTableSettingsReplicationMode": ["ENABLED"]}),
        json!({"SSESpecification": {"Enabled": true, "SSEType": ["KMS"]}}),
    ] {
        rows.push((create(with(gsi_all(json!({})), members)), None));
    }
    // A member of the wrong JSON type answers first. `ReplicaUpdates` holds
    // objects (measured 2026-11-25). Beside a refused value, so is a
    // structure written as a JSON array and an enum written as an object
    // (measured 2026-11-18, and on UpdateTable 2026-12-02).
    let any_projection = |projection: Value| {
        json!({
            "IndexName": "gsi2",
            "KeySchema": [{"AttributeName": "l", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": projection},
        })
    };
    let view_x = || stream(true, "x");
    for (operation, body) in [
        create(with(bad_gsi(), json!({"AttributeDefinitions": "x"}))),
        create(with(bad_gsi(), json!({"Tags": "x"}))),
        update(with(bad_create(), json!({"AttributeDefinitions": "x"}))),
        update(with(bad_create(), json!({"ReplicaUpdates": "x"}))),
        update(json!({"ReplicaUpdates": ["x"]})),
        create(with(bad_gsi(), json!({"Tags": [["k", "v"]]}))),
        create(with(bad_gsi(), json!({"KeySchema": [["pk", "HASH"]]}))),
        create(with(bad_gsi(), json!({"SSESpecification": [true]}))),
        create(with(
            bad_gsi(),
            json!({"StreamSpecification": [true, "NEW_IMAGE"]}),
        )),
        create(with(bad_gsi(), json!({"ProvisionedThroughput": [5, 5]}))),
        create(json!({
            "AttributeDefinitions": defs(&["pk", "g", "l"]),
            "GlobalSecondaryIndexes": [
                index("gsi", "g", "EVERY_ATTRIBUTE"),
                any_projection(json!({"ALL": null})),
            ],
        })),
        create(with(
            stream(true, "NEW_IMAGES"),
            json!({"Tags": [["k", "v"]]}),
        )),
        update(with(bad_create(), json!({"ProvisionedThroughput": [5, 5]}))),
        update(with(view_x(), json!({"ProvisionedThroughput": [1, 1]}))),
        update(with(
            bad_create(),
            json!({"AttributeDefinitions": [["g", "S"]]}),
        )),
        update(with(view_x(), json!({"SSESpecification": [true]}))),
        update(with(
            view_x(),
            json!({"BillingMode": {"PROVISIONED": null}}),
        )),
        update(with(
            view_x(),
            json!({
                "AttributeDefinitions": defs(&["l"]),
                "GlobalSecondaryIndexUpdates": [{"Create": any_projection(json!({"ALL": null}))}],
            }),
        )),
    ] {
        rows.push(((operation, body), None));
    }
    rows
}

/// Every row is refused before the engine reads or writes a table, so the
/// context's empty catalog is not read.
#[tokio::test]
async fn refused_enum_members() {
    let ctx = context(None).await;
    for ((operation, body), expected) in rows() {
        let shown = body.to_string();
        match (dispatch(operation, body, &ctx, "").await, expected) {
            (Err(DynamoDbError::ValidationException(m)), Some(expected)) => {
                assert_eq!(m, expected, "{operation} {shown}");
            }
            (Err(DynamoDbError::SerializationException(_)), None) => {}
            (Err(other), _) => panic!("{operation} answered {other:?} to {shown}"),
            (Ok(_), _) => panic!("{operation} accepted {shown}"),
        }
    }
}
