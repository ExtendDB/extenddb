// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB's answers to `CreateTable` and `UpdateTable` requests with a
//! `ProjectionType` or `StreamViewType` outside its set (measured in
//! us-east-1 on 2026-11-13 and 2026-11-14, and beside a member of the wrong
//! JSON type on 2026-11-17), and with a `TableClass` or an
//! `SSESpecification` the service refuses (measured on 2026-11-13,
//! 2026-11-14, 2026-11-18, 2026-12-14, 2026-12-18 and 2026-12-19).

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use crate::dispatch;
use crate::partiql::test_context::context;

const PROJECTION_SET: &str = "ALL, INCLUDE, KEYS_ONLY";
const VIEW_SET: &str = "OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, NEW_IMAGE";
const VIEW: &str = "streamSpecification.streamViewType";
const SSE_SET: &str = "AES256, KMS";
const SSE_TYPE: &str = "sSESpecification.sSEType";
const TABLE_CLASS: &str = "Invalid table-class parameter provided. Please try again with a \
                           valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].";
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

/// The service's sentence for an `SSESpecification` whose members do not go
/// together.
fn invalid(reason: &str) -> Option<String> {
    Some(format!(
        "One or more parameter values were invalid: {reason}"
    ))
}

fn too_long(value: &str, path: &str, max: usize) -> Option<String> {
    let constraint = format!("Member must have length less than or equal to {max}");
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

/// A `CreateTable` of the issue's table, keyed on `pk` alone, with
/// `members`.
fn plain(members: Value) -> (&'static str, Value) {
    create(with(
        json!({"AttributeDefinitions": defs(&["pk"])}),
        members,
    ))
}

fn sse(spec: Value) -> (&'static str, Value) {
    plain(json!({"SSESpecification": spec}))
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
    let sse_bogus = refused("BOGUS", SSE_TYPE, SSE_SET);
    let kms_key = |key: &str| json!({"Enabled": true, "KMSMasterKeyId": key});
    let key_2049 = "k".repeat(2049);
    let key_fault = too_long(&key_2049, "sSESpecification.kMSMasterKeyId", 2048);
    let empty_key = Some(format!(
        "{ONE}{}",
        clause(
            "",
            "sSESpecification.kMSMasterKeyId",
            "Member must have length greater than or equal to 1"
        )
    ));
    let name_256 = "t".repeat(256);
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
        // A `TableClass` or an `SSESpecification` the service refuses.
        (
            sse(json!({"Enabled": true, "SSEType": "AES256"})),
            invalid("SSEType AES256 is not supported"),
        ),
        (
            sse(json!({"Enabled": false, "SSEType": "KMS"})),
            invalid("SSEType can not be specified if Enabled is false"),
        ),
        (
            sse(kms_key("alias/no-such-key")),
            invalid("SSEType KMS is required if KMSMasterKeyId is specified"),
        ),
        (
            sse(json!({"Enabled": false, "KMSMasterKeyId": "alias/no-such-key"})),
            invalid("KMSMasterKeyId can not be specified if Enabled is false"),
        ),
        (
            sse(json!({"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": key_2049})),
            key_fault.clone(),
        ),
        // The service lists the key's length ahead of the SSEType.
        (
            sse(json!({"Enabled": true, "SSEType": "BOGUS", "KMSMasterKeyId": key_2049})),
            both(key_fault.clone(), sse_bogus.clone()),
        ),
        // The service counts the key's length in characters.
        (
            sse(kms_key(&"k".repeat(2048))),
            invalid("SSEType KMS is required if KMSMasterKeyId is specified"),
        ),
        (
            sse(kms_key(&"\u{1F600}".repeat(1025))),
            invalid("SSEType KMS is required if KMSMasterKeyId is specified"),
        ),
        // An empty key fails the minimum length, which the service lists
        // ahead of the SSEType (measured 2026-12-14).
        (sse(kms_key("")), empty_key.clone()),
        (
            sse(json!({"Enabled": false, "KMSMasterKeyId": ""})),
            empty_key.clone(),
        ),
        (
            sse(json!({"Enabled": true, "SSEType": "BOGUS", "KMSMasterKeyId": ""})),
            both(empty_key.clone(), sse_bogus.clone()),
        ),
        (
            sse(json!({"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": ""})),
            empty_key.clone(),
        ),
        (
            create(with(
                bad_gsi(),
                json!({"SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}}),
            )),
            both(gsi_fault.clone(), sse_bogus.clone()),
        ),
        (
            plain(with(
                stream(true, "NEW_IMAGES"),
                json!({"SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}}),
            )),
            both(sse_bogus.clone(), refused("NEW_IMAGES", VIEW, VIEW_SET)),
        ),
        (
            create(with(
                bad_gsi(),
                json!({"SSESpecification": {"Enabled": true, "SSEType": "AES256"}}),
            )),
            gsi_fault.clone(),
        ),
        (
            plain(json!({"TableClass": "STANDARD_IA"})),
            Some(TABLE_CLASS.to_owned()),
        ),
        (
            plain(json!({"BillingMode": "ON_DEMAND", "TableClass": "PAY_PER_REQUEST"})),
            Some(TABLE_CLASS.to_owned()),
        ),
        (
            create(with(bad_gsi(), json!({"TableClass": "BOGUS"}))),
            Some(TABLE_CLASS.to_owned()),
        ),
        (
            plain(json!({"TableName": name_256, "TableClass": "BOGUS"})),
            too_long(&name_256, "tableName", 255),
        ),
        (plain(json!({"TableClass": "BOGUS", "Tags": "x"})), None),
        (
            update(json!({"TableClass": "STANDARD_IA"})),
            Some(TABLE_CLASS.to_owned()),
        ),
        (
            update(json!({"BillingMode": "ALSO_BOGUS", "TableClass": "BOGUS"})),
            Some(TABLE_CLASS.to_owned()),
        ),
        (
            update(json!({"TableClass": "BOGUS", "AttributeDefinitions": "x"})),
            None,
        ),
        // UpdateTable checks the table name first too (measured 2026-12-02).
        (
            update(json!({"TableName": name_256, "TableClass": "BOGUS"})),
            too_long(&name_256, "tableName", 255),
        ),
        (
            update(json!({"TableName": "ab", "TableClass": "BOGUS"})),
            Some(format!(
                "{ONE}{}",
                clause(
                    "ab",
                    "tableName",
                    "Member must have length greater than or equal to 3"
                )
            )),
        ),
        (
            update(json!({"TableName": "tr04 bad!", "TableClass": "BOGUS"})),
            Some(format!(
                "{ONE}{}",
                clause(
                    "tr04 bad!",
                    "tableName",
                    "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
                )
            )),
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
    for sse_type in ["BOGUS", "AES"] {
        rows.push((
            sse(json!({"Enabled": true, "SSEType": sse_type})),
            refused(sse_type, SSE_TYPE, SSE_SET),
        ));
    }
    // UpdateTable lists the SSE faults ahead of the stream view type and the
    // index faults (measured 2026-11-25).
    rows.extend([
        (
            update(with(
                stream(true, "BOGUS"),
                json!({"SSESpecification": {"Enabled": true, "SSEType": "BOGUS"}}),
            )),
            both(sse_bogus.clone(), refused("BOGUS", VIEW, VIEW_SET)),
        ),
        (
            update(json!({
                "GlobalSecondaryIndexUpdates": [{"Create": index("gsi1", "g", "BOGUS")}],
                "AttributeDefinitions": defs(&["g"]),
                "SSESpecification": {"Enabled": true, "SSEType": "BOGUS"},
            })),
            both(
                sse_bogus.clone(),
                projection("BOGUS", "globalSecondaryIndexUpdates.1.member.create"),
            ),
        ),
    ]);
    for (spec, expected) in [
        (
            json!({"Enabled": true, "SSEType": "AES256"}),
            invalid("SSEType AES256 is not supported"),
        ),
        (json!({"Enabled": true, "SSEType": "BOGUS"}), sse_bogus),
        (
            kms_key("alias/no-such-key"),
            invalid("SSEType KMS is required if KMSMasterKeyId is specified"),
        ),
        // Without Enabled, an SSEType or a KMSMasterKeyId reads as Enabled
        // true.
        (
            json!({"SSEType": "AES256"}),
            invalid("SSEType AES256 is not supported"),
        ),
        (
            json!({"KMSMasterKeyId": "alias/no-such-key"}),
            invalid("SSEType KMS is required if KMSMasterKeyId is specified"),
        ),
        // A null Enabled counts as absent (measured 2026-12-02).
        (
            json!({"Enabled": null, "SSEType": "AES256"}),
            invalid("SSEType AES256 is not supported"),
        ),
        // An empty key fails the minimum length, and AES256 with a key gets
        // its own sentence, with or without Enabled (measured 2027-01-02).
        (
            json!({"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": ""}),
            empty_key,
        ),
        (
            json!({"Enabled": true, "SSEType": "AES256", "KMSMasterKeyId": "alias/x"}),
            invalid("KMSMasterKeyId is only supported for KMS encryption type"),
        ),
        (
            json!({"SSEType": "AES256", "KMSMasterKeyId": "alias/x"}),
            invalid("KMSMasterKeyId is only supported for KMS encryption type"),
        ),
    ] {
        rows.push((update(json!({"SSESpecification": spec})), expected));
    }
    // The service refuses a specification beside another change.
    let only =
        invalid("Server-Side Encryption modification must be the only operation in the request");
    let units = json!({"ReadCapacityUnits": 5, "WriteCapacityUnits": 5});
    for companion in [
        json!({"DeletionProtectionEnabled": false}),
        json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        stream(true, "NEW_IMAGE"),
        json!({
            "AttributeDefinitions": defs(&["pk"]),
            "GlobalSecondaryIndexUpdates": [{"Create": index("gsi1", "pk", "ALL")}],
        }),
        json!({"ProvisionedThroughput": units}),
        json!({"OnDemandThroughput": {"MaxReadRequestUnits": 100}}),
        json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": units}),
        json!({"BillingMode": "PAY_PER_REQUEST"}),
        // A vector index Create or Delete (measured 2027-01-02).
        json!({"VectorIndexUpdates": [{"Create": vector(json!({
            "IndexName": "vec1",
            "VectorAttribute": {"AttributeName": "embedding"},
        }))}]}),
        json!({"VectorIndexUpdates": [{"Delete": {"IndexName": "vec1"}}]}),
    ] {
        let kms = json!({"SSESpecification": {"Enabled": true, "SSEType": "KMS"}});
        rows.push((update(with(companion, kms)), only.clone()));
    }
    // The sentences come before the index rules and the stream rules, and
    // the "only operation" sentence after the index rules (measured
    // 2027-01-02).
    let undefined_key = json!({
        "AttributeDefinitions": defs(&["pk"]),
        "GlobalSecondaryIndexUpdates": [{"Create": index("gsi1", "gk", "ALL")}],
    });
    let aes256_spec = json!({"SSESpecification": {"Enabled": true, "SSEType": "AES256"}});
    let kms_spec = json!({"SSESpecification": {"Enabled": true, "SSEType": "KMS"}});
    rows.extend([
        (
            update(with(undefined_key.clone(), aes256_spec.clone())),
            invalid("SSEType AES256 is not supported"),
        ),
        (
            update(with(undefined_key, kms_spec)),
            invalid(
                "Some index key attributes are not defined in AttributeDefinitions. \
                 Keys: [gk], AttributeDefinitions: [pk]",
            ),
        ),
        (
            update(with(
                json!({"StreamSpecification": {"StreamEnabled": true}}),
                aes256_spec.clone(),
            )),
            invalid("SSEType AES256 is not supported"),
        ),
        (
            update(with(stream(false, "NEW_IMAGE"), aes256_spec)),
            invalid("SSEType AES256 is not supported"),
        ),
    ]);
    // An Enabled written as a string reads as a boolean, in any ASCII case,
    // and another string is refused. The service reads these strings so on
    // UpdateTable (measured 2026-12-02, and "true", "yes" and "false" on
    // 2026-11-25). On CreateTable it refused "on" on 2026-12-14, and read
    // "TRUE" and "true" as true and "no" as false on 2026-12-18. The other
    // CreateTable rows assume the UpdateTable read.
    let disabled = invalid("SSEType can not be specified if Enabled is false");
    let aes256 = invalid("SSEType AES256 is not supported");
    for (enabled, sse_type, expected) in [
        ("false", "KMS", disabled.clone()),
        ("FALSE", "KMS", disabled.clone()),
        ("False", "KMS", disabled.clone()),
        ("no", "KMS", disabled.clone()),
        ("f", "KMS", disabled.clone()),
        ("0", "KMS", disabled.clone()),
        ("N", "KMS", disabled),
        ("TRUE", "AES256", aes256.clone()),
        ("true", "AES256", aes256.clone()),
        ("t", "AES256", aes256.clone()),
        ("1", "AES256", aes256),
        ("", "KMS", None),
        ("on", "KMS", None),
        ("maybe", "KMS", None),
    ] {
        let spec = json!({"Enabled": enabled, "SSEType": sse_type});
        rows.push((update(json!({"SSESpecification": spec})), expected.clone()));
        rows.push((sse(spec), expected));
    }
    // Where these checks meet the table name, tag, enum, stream and capacity
    // checks of CreateTable (measured 2026-12-14, each body twice). An
    // Enabled string that the service does not read answers ahead of each,
    // and a refused tag answers ahead of the table class and the member
    // faults.
    let tags = json!([{"Key": "k!", "Value": "v"}]);
    let tag_fault = Some("The Tag Key provided is invalid, Key: k!".to_owned());
    for members in [
        json!({"TableName": "ab"}),
        json!({"Tags": tags}),
        json!({"BillingMode": "BOGUS"}),
        json!({"StreamSpecification": {}}),
        json!({"TableClass": "BOGUS"}),
    ] {
        let spec = json!({"SSESpecification": {"Enabled": "on", "SSEType": "KMS"}});
        rows.push((plain(with(members, spec)), None));
    }
    let (operation, mut nameless) = sse(json!({"Enabled": "on", "SSEType": "KMS"}));
    nameless
        .as_object_mut()
        .expect("a body")
        .remove("TableName");
    rows.push(((operation, nameless), None));
    let aes256 = json!({"Enabled": true, "SSEType": "AES256"});
    let capacity = json!({"ReadCapacityUnits": 40_001, "WriteCapacityUnits": 1});
    rows.extend([
        (
            plain(json!({"TableClass": "BOGUS", "Tags": tags})),
            tag_fault.clone(),
        ),
        (
            plain(json!({
                "SSESpecification": {"Enabled": true, "SSEType": "BOGUS"},
                "Tags": tags,
            })),
            tag_fault,
        ),
        // A tag key prefixed `aws:` answers first (measured 2026-12-18), and
        // the provisioned-capacity maximum after.
        (
            plain(json!({
                "SSESpecification": aes256,
                "Tags": [{"Key": "aws:foo", "Value": "v"}],
            })),
            Some("Tag Key cannot be prefixed with aws:, Key: aws:foo".to_owned()),
        ),
        (
            plain(json!({
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": capacity,
                "SSESpecification": aes256,
            })),
            invalid("SSEType AES256 is not supported"),
        ),
    ]);
    // Measured 2026-12-18, each body twice. AES256 with a KMSMasterKeyId gets
    // its own sentence, also beside an Enabled string read as true, and a null
    // key is absent.
    let alias = "alias/aws/dynamodb";
    let aes256_key = json!({"Enabled": true, "SSEType": "AES256", "KMSMasterKeyId": alias});
    let key_fault = invalid("KMSMasterKeyId is only supported for KMS encryption type");
    rows.extend([
        (sse(aes256_key.clone()), key_fault.clone()),
        (sse(with(aes256_key, json!({"Enabled": "true"}))), key_fault),
        (
            sse(with(aes256.clone(), json!({"KMSMasterKeyId": null}))),
            invalid("SSEType AES256 is not supported"),
        ),
    ]);
    // The sentences come after the throughput checks of the table and ahead
    // of the key schema, attribute definition, index, GSI throughput and
    // stream checks.
    let mut lsi_all = with(
        bad_lsi(),
        json!({"AttributeDefinitions": defs(&["pk", "sk"])}),
    );
    lsi_all["LocalSecondaryIndexes"][0]["Projection"]["ProjectionType"] = json!("ALL");
    let two_hash = json!([
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "HASH"},
    ]);
    for (members, spec, reason) in [
        (
            json!({"AttributeDefinitions": defs(&["pk", "g"])}),
            aes256.clone(),
            "SSEType AES256 is not supported",
        ),
        (
            json!({"KeySchema": [{"AttributeName": "x", "KeyType": "HASH"}]}),
            json!({"Enabled": true, "KMSMasterKeyId": alias}),
            "SSEType KMS is required if KMSMasterKeyId is specified",
        ),
        (
            json!({"AttributeDefinitions": defs(&["pk", "sk"]), "KeySchema": two_hash}),
            json!({"Enabled": false, "SSEType": "KMS"}),
            "SSEType can not be specified if Enabled is false",
        ),
        (lsi_all, aes256.clone(), "SSEType AES256 is not supported"),
        (
            json!({"GlobalSecondaryIndexes": [index("gsi", "g", "ALL")]}),
            json!({"Enabled": false, "KMSMasterKeyId": alias}),
            "KMSMasterKeyId can not be specified if Enabled is false",
        ),
        (
            json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
            aes256.clone(),
            "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode \
             is PAY_PER_REQUEST",
        ),
        (
            json!({
                "AttributeDefinitions": defs(&["pk", "g"]),
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
                "GlobalSecondaryIndexes": [index("gsi", "g", "ALL")],
            }),
            aes256.clone(),
            "SSEType AES256 is not supported",
        ),
        (
            json!({
                "AttributeDefinitions": defs(&["pk", "g"]),
                "GlobalSecondaryIndexes": [with(
                    index("gsi", "g", "ALL"),
                    json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
                )],
            }),
            aes256.clone(),
            "SSEType AES256 is not supported",
        ),
        (
            json!({"StreamSpecification": {"StreamEnabled": true}}),
            aes256.clone(),
            "SSEType AES256 is not supported",
        ),
    ] {
        let members = with(members, json!({"SSESpecification": spec}));
        rows.push((plain(members), invalid(reason)));
    }
    // A TableClass outside its set, in any case, answers ahead of a KeyType
    // or AttributeType outside its set and of a missing StreamEnabled or
    // KeySchema, and after a missing TableName.
    let class = |members: Value| with(members, json!({"TableClass": "BOGUS"}));
    let attribute_x = |name: &str| json!([{"AttributeName": name, "AttributeType": "X"}]);
    let hashy = |name: &str| json!([{"AttributeName": name, "KeyType": "HASHY"}]);
    // A GSI keyed on an element with no AttributeName, with `members`.
    let no_name = |members: Value| {
        let gsi = json!({
            "IndexName": "ggg",
            "KeySchema": [{"KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        });
        with(gsi, members)
    };
    let (operation, mut keyless) = plain(class(json!({})));
    let mut nameless = keyless.clone();
    keyless.as_object_mut().expect("a body").remove("KeySchema");
    nameless
        .as_object_mut()
        .expect("a body")
        .remove("TableName");
    let missing_name = "The parameter 'TableName' is required but was not present in the request";
    for (request, expected) in [
        (
            plain(class(json!({"AttributeDefinitions": attribute_x("pk")}))),
            TABLE_CLASS,
        ),
        (
            update(class(json!({"AttributeDefinitions": attribute_x("g")}))),
            TABLE_CLASS,
        ),
        (plain(class(json!({"KeySchema": hashy("pk")}))), TABLE_CLASS),
        (
            update(class(json!({
                "AttributeDefinitions": defs(&["g"]),
                "GlobalSecondaryIndexUpdates": [
                    {"Create": with(index("gsi", "g", "ALL"), json!({"KeySchema": hashy("g")}))},
                ],
            }))),
            TABLE_CLASS,
        ),
        (
            plain(class(json!({"StreamSpecification": {}}))),
            TABLE_CLASS,
        ),
        (
            update(class(json!({"StreamSpecification": {}}))),
            TABLE_CLASS,
        ),
        ((operation, keyless), TABLE_CLASS),
        ((operation, nameless), missing_name),
        (create(json!({"TableClass": "standard"})), TABLE_CLASS),
        (update(json!({"TableClass": "standard"})), TABLE_CLASS),
        // Measured 2026-12-19: a key schema element with no AttributeName,
        // a throughput over its bound, NonKeyAttributes, a string that the
        // service reads as a boolean in Enabled, DeletionProtectionEnabled
        // or StreamEnabled, and a number with a fraction in a throughput
        // member.
        (
            update(json!({
                "TableClass": "BOGUS",
                "GlobalSecondaryIndexUpdates": [{"Create": no_name(json!({}))}],
            })),
            TABLE_CLASS,
        ),
        (
            plain(json!({"KeySchema": [{"KeyType": "HASH"}], "TableClass": "BOGUS"})),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {
                    "ReadCapacityUnits": 5, "WriteCapacityUnits": 1_000_000_000_001_i64,
                },
                "TableClass": "BOGUS",
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "TableClass": "BOGUS",
                "AttributeDefinitions": defs(&["g"]),
                "GlobalSecondaryIndexUpdates": [{"Create": with(
                    index("ggg", "g", "INCLUDE"),
                    json!({"Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}}),
                )}],
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "TableClass": "BOGUS",
                "AttributeDefinitions": defs(&["g"]),
                "GlobalSecondaryIndexUpdates": [{"Create": with(
                    index("ggg", "g", "INCLUDE"),
                    json!({"Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a", null]}}),
                )}],
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({"TableClass": "BOGUS", "SSESpecification": {"Enabled": "true"}})),
            TABLE_CLASS,
        ),
        (
            plain(json!({
                "TableClass": "BOGUS",
                "SSESpecification": {"Enabled": "true", "SSEType": "KMS"},
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({"TableClass": "BOGUS", "DeletionProtectionEnabled": "true"})),
            TABLE_CLASS,
        ),
        (
            update(
                json!({"TableClass": "BOGUS", "StreamSpecification": {"StreamEnabled": "true"}}),
            ),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "TableClass": "BOGUS",
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 1.5, "WriteCapacityUnits": 1},
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "TableClass": "BOGUS",
                "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 1.5, "WriteCapacityUnits": 2.5},
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "TableClass": "BOGUS",
                "OnDemandThroughput": {"MaxReadRequestUnits": 1.5},
            })),
            TABLE_CLASS,
        ),
        (
            update(json!({
                "TableClass": "BOGUS",
                "GlobalSecondaryIndexUpdates": [{"Update": {
                    "IndexName": "ggg",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 1.5, "WriteCapacityUnits": 1},
                }}],
            })),
            TABLE_CLASS,
        ),
    ] {
        rows.push((request, Some(expected.to_owned())));
    }
    // Nor does it hide an SSESpecification of the wrong JSON type, in either
    // member order.
    for spec in [
        json!("x"),
        json!([true]),
        json!({"Enabled": true, "SSEType": {}}),
    ] {
        rows.push((plain(class(json!({"SSESpecification": spec}))), None));
    }
    rows.push((
        plain(json!({"TableClass": "BOGUS", "SSESpecification": "x"})),
        None,
    ));
    rows.push((update(class(json!({"SSESpecification": "x"}))), None));
    // A member of the wrong JSON type answers first in either member order,
    // also after a missing member or a KeyType outside its set, which stop
    // the typed read. So does one in a member that the typed read takes as
    // any JSON value or does not read (measured 2026-12-19).
    let read_x = || json!({"ReadCapacityUnits": "x", "WriteCapacityUnits": 1});
    for request in [
        update(json!({
            "TableClass": "BOGUS",
            "GlobalSecondaryIndexUpdates": [{"Create": no_name(json!({}))}],
            "DeletionProtectionEnabled": {},
        })),
        update(json!({
            "DeletionProtectionEnabled": {},
            "TableClass": "BOGUS",
            "GlobalSecondaryIndexUpdates": [{"Create": no_name(json!({}))}],
        })),
        update(json!({"DeletionProtectionEnabled": [1], "TableClass": "BOGUS"})),
        update(json!({"TableClass": "BOGUS", "DeletionProtectionEnabled": [1]})),
        update(json!({"TableClass": "BOGUS", "ProvisionedThroughput": read_x()})),
        update(json!({"TableClass": "BOGUS", "StreamSpecification": {"StreamEnabled": [1]}})),
        update(json!({
            "TableClass": "BOGUS",
            "GlobalSecondaryIndexUpdates": [
                {"Create": no_name(json!({"ProvisionedThroughput": read_x()}))},
            ],
        })),
        update(json!({
            "TableClass": "BOGUS",
            "GlobalSecondaryIndexUpdates": [
                {"Create": no_name(json!({}))},
                {"Update": {"IndexName": "ggg", "ProvisionedThroughput": read_x()}},
            ],
        })),
        update(json!({
            "TableClass": "BOGUS",
            "AttributeDefinitions": defs(&["g"]),
            "GlobalSecondaryIndexUpdates": [
                {"Create": with(index("ggg", "g", "ALL"), json!({"KeySchema": hashy("g")}))},
            ],
            "DeletionProtectionEnabled": [1],
        })),
        update(json!({
            "TableClass": "BOGUS",
            "AttributeDefinitions": [
                {"AttributeName": "g"},
                {"AttributeName": 5, "AttributeType": "S"},
            ],
        })),
        update(json!({
            "TableClass": "BOGUS",
            "GlobalSecondaryIndexUpdates": [{"Create": no_name(json!({
                "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": [5]},
            }))}],
        })),
        plain(json!({
            "KeySchema": [{"KeyType": "HASH"}],
            "TableClass": "BOGUS",
            "DeletionProtectionEnabled": [1],
        })),
        create(json!({
            "TableClass": "BOGUS",
            "GlobalSecondaryIndexes": [no_name(json!({"ProvisionedThroughput": read_x()}))],
        })),
        update(json!({"TableClass": "BOGUS", "SSESpecification": {"Enabled": 1}})),
        update(json!({"TableClass": "BOGUS", "ReplicaUpdates": [{"Create": {"RegionName": 5}}]})),
        plain(json!({
            "TableClass": "BOGUS",
            "SSESpecification": {"Enabled": true, "SSEType": "KMS", "KMSMasterKeyId": 5},
        })),
        plain(json!({"TableClass": "BOGUS", "ResourcePolicy": 5})),
        plain(json!({"TableClass": "BOGUS", "GlobalTableSourceArn": 5})),
        update(json!({"TableClass": "BOGUS", "DisassociationProtectionEnabled": [1]})),
        update(json!({
            "TableClass": "BOGUS",
            "ReplicaUpdates": [{"Disassociate": {"RegionName": 5}}],
        })),
        // A TableName that is not a string answers ahead of a BillingMode
        // fault.
        (
            "UpdateTable",
            json!({"TableName": 5, "TableClass": "BOGUS", "BillingMode": "BOGUS"}),
        ),
    ] {
        rows.push((request, None));
    }
    // Beside a BillingMode fault too (measured 2026-11-18, and on UpdateTable
    // 2026-12-02).
    let billing = || json!({"BillingMode": "BOGUS", "TableClass": "BOGUS"});
    rows.push((plain(with(billing(), json!({"Tags": "x"}))), None));
    let defs_x = json!({"AttributeDefinitions": "x"});
    rows.push((update(with(billing(), defs_x)), None));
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

/// The table stores an Enabled written as a string as the boolean the checks
/// read, so CreateTable and DescribeTable report the same encryption. Another
/// string gets the service's text, also beside a TableClass outside its set
/// and in StreamEnabled and DeletionProtectionEnabled (measured 2026-12-14
/// and 2026-12-19).
#[tokio::test]
async fn sse_enabled_string_is_stored_as_read() {
    let dir = tempfile::TempDir::new().unwrap();
    let ctx = crate::test_context::catalog_context(&dir).await;
    for (name, spec, sse_type) in [
        (
            "sse-true",
            json!({"Enabled": "TRUE", "SSEType": "KMS"}),
            Some("KMS"),
        ),
        ("sse-no", json!({"Enabled": "no"}), None),
    ] {
        let (operation, mut body) = sse(spec);
        body["TableName"] = json!(name);
        let created = dispatch(operation, body, &ctx, "")
            .await
            .expect("CreateTable");
        let table = dispatch("DescribeTable", json!({"TableName": name}), &ctx, "")
            .await
            .expect("DescribeTable");
        for described in [&created.body["TableDescription"], &table.body["Table"]] {
            let sse = described["SSEDescription"].get("SSEType");
            assert_eq!(sse.and_then(Value::as_str), sse_type, "{described}");
        }
    }
    for (operation, body) in [
        sse(json!({"Enabled": "on", "SSEType": "KMS"})),
        plain(json!({
            "TableClass": "BOGUS",
            "SSESpecification": {"Enabled": "on", "SSEType": "KMS"},
        })),
        plain(json!({"TableClass": "BOGUS", "SSESpecification": {"Enabled": "on"}})),
        plain(json!({"TableClass": "BOGUS", "SSESpecification": {"Enabled": ""}})),
        update(json!({"TableClass": "BOGUS", "SSESpecification": {"Enabled": "on"}})),
        update(json!({"TableClass": "BOGUS", "StreamSpecification": {"StreamEnabled": "on"}})),
        update(json!({"TableClass": "BOGUS", "DeletionProtectionEnabled": "on"})),
    ] {
        let shown = body.to_string();
        match dispatch(operation, body, &ctx, "").await.map(|r| r.body) {
            Err(DynamoDbError::SerializationException(m)) => {
                assert_eq!(m, "Unexpected token received from parser", "{shown}");
            }
            other => panic!("{operation} answered {other:?} to {shown}"),
        }
    }
}

/// UpdateTable refuses an SSESpecification member of the wrong JSON type, and
/// an Enabled string it does not read as a boolean, with the service's text
/// (measured 2026-11-25 for the first two rows and 2026-12-02 for the others,
/// each body twice). The service sends no message for a list.
#[tokio::test]
async fn sse_member_type_texts() {
    let ctx = context(None).await;
    let number = "NUMBER_VALUE cannot be converted to Boolean";
    for (spec, message) in [
        (json!("x"), "Unexpected field type"),
        (
            json!({"Enabled": true, "SSEType": 5}),
            "NUMBER_VALUE cannot be converted to String",
        ),
        (json!({"Enabled": 1, "SSEType": "KMS"}), number),
        (json!({"Enabled": 1}), number),
        (json!({"Enabled": 1, "SSEType": "AES256"}), number),
        (json!({"Enabled": 0, "SSEType": "KMS"}), number),
        (json!({"Enabled": [true], "SSEType": "KMS"}), ""),
        (
            json!({"Enabled": {}, "SSEType": "KMS"}),
            "Start of structure or map found where not expected",
        ),
        (
            json!({"Enabled": "on", "SSEType": "KMS"}),
            "Unexpected token received from parser",
        ),
    ] {
        let (operation, body) = update(json!({"SSESpecification": spec}));
        let shown = body.to_string();
        match dispatch(operation, body, &ctx, "").await.map(|r| r.body) {
            Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, message, "{shown}"),
            other => panic!("UpdateTable answered {other:?} to {shown}"),
        }
    }
}
