// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB's answers to a structure written as a JSON array and an enum
//! written as a JSON object in `CreateTable`, `UpdateTable`, `TagResource`
//! and `RestoreTableFromBackup` bodies, which the typed read takes (#1106,
//! measured in us-east-1 on 2026-12-24, each request twice with the same
//! answer). The service refuses them while it reads the body, ahead of the
//! table name, the ARN and the table lookup. It gives no message for an
//! array and `Start of structure or map found where not expected` for an
//! object.

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use crate::dispatch;
use crate::partiql::test_context::context;

const OBJECT: &str = "Start of structure or map found where not expected";

const NUMBER: &str = "NUMBER_VALUE cannot be converted to String";

/// The `TableName` of the issue's on-demand table keyed on `pk`, with
/// `members` set on top.
fn create(members: Value) -> (&'static str, Value) {
    let mut body = json!({
        "TableName": "new",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "BillingMode": "PAY_PER_REQUEST",
    });
    for (member, value) in members.as_object().expect("members are an object") {
        body[member] = value.clone();
    }
    ("CreateTable", body)
}

fn gsi(projection: Value) -> Value {
    json!({"GlobalSecondaryIndexes": [{
        "IndexName": "gsi",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "Projection": projection,
    }]})
}

/// Each request and the message of its `SerializationException`.
fn rows() -> Vec<((&'static str, Value), &'static str)> {
    let missing = "arn:aws:dynamodb:us-east-1:000000000000:table/missing";
    let mut rows = vec![
        (create(json!({"Tags": [["k", "v"]]})), ""),
        (
            create(json!({"Tags": [{"Key": "a", "Value": "b"}, ["k", "v"]]})),
            "",
        ),
        (create(json!({"Tags": [null, ["k", "v"]]})), ""),
        (
            create(json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": [5, 5]})),
            "",
        ),
        (create(json!({"KeySchema": [["pk", "HASH"]]})), ""),
        (create(json!({"AttributeDefinitions": [["pk", "S"]]})), ""),
        (
            create(json!({"StreamSpecification": [true, "NEW_IMAGE"]})),
            "",
        ),
        (create(json!({"SSESpecification": [true]})), ""),
        (create(json!({"OnDemandThroughput": [5, 5]})), ""),
        (create(json!({"WarmThroughput": [12000, 4000]})), ""),
        (create(gsi(json!(["ALL"]))), ""),
        (
            create(gsi(json!({"ProjectionType": {"ALL": null}}))),
            OBJECT,
        ),
        (
            create(json!({"BillingMode": {"PAY_PER_REQUEST": null}})),
            OBJECT,
        ),
        (create(json!({"TableClass": {"STANDARD": null}})), OBJECT),
        (
            create(json!({"DeletionProtectionEnabled": {"x": null}})),
            OBJECT,
        ),
        (
            create(json!({"KeySchema": [{"AttributeName": "pk", "KeyType": {"HASH": null}}]})),
            OBJECT,
        ),
        (
            create(json!({"StreamSpecification": {
                "StreamEnabled": true,
                "StreamViewType": {"NEW_IMAGE": null},
            }})),
            OBJECT,
        ),
        // Ahead of a TableName of a bad length, which the engine checks.
        (create(json!({"TableName": "ab", "Tags": [["k", "v"]]})), ""),
        // Ahead of a missing KeySchema.
        (create(json!({"KeySchema": null, "Tags": [["k", "v"]]})), ""),
        // Ahead of a TableClass outside its set and a missing table.
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "ProvisionedThroughput": [5, 5]}),
            ),
            "",
        ),
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "BillingMode": {"PROVISIONED": null}}),
            ),
            OBJECT,
        ),
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "GlobalSecondaryIndexUpdates": [{"Delete": ["x"]}]}),
            ),
            "",
        ),
        (
            (
                "UpdateTable",
                json!({"TableName": "missing", "StreamSpecification": [true, "NEW_IMAGE"]}),
            ),
            "",
        ),
        (
            (
                "TagResource",
                json!({"ResourceArn": missing, "Tags": [["k", "v"]]}),
            ),
            "",
        ),
    ];
    rows.extend(more_rows());
    rows
}

fn update(members: Value) -> (&'static str, Value) {
    let mut body = json!({"TableName": "missing"});
    for (member, value) in members.as_object().expect("members are an object") {
        body[member] = value.clone();
    }
    ("UpdateTable", body)
}

fn lsi(projection: Value) -> Value {
    json!({
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        "LocalSecondaryIndexes": [{
            "IndexName": "lsi",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            "Projection": projection,
        }],
    })
}

/// The forms inside index lists, the other structure members, a null entry
/// ahead of the form, empty arrays, and the boolean members as objects.
fn more_rows() -> Vec<((&'static str, Value), &'static str)> {
    let entry = |members: Value| {
        let mut entry = json!({
            "IndexName": "gsi",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        });
        for (member, value) in members.as_object().expect("members are an object") {
            entry[member] = value.clone();
        }
        entry
    };
    vec![
        (create(lsi(json!(["ALL"]))), ""),
        (create(json!({"LocalSecondaryIndexes": [["lsi"]]})), ""),
        (
            create(
                json!({"GlobalSecondaryIndexes": [entry(json!({"ProvisionedThroughput": [1, 1]}))]}),
            ),
            "",
        ),
        (
            create(
                json!({"GlobalSecondaryIndexes": [entry(json!({"OnDemandThroughput": [1, 1]}))]}),
            ),
            "",
        ),
        (
            create(
                json!({"GlobalSecondaryIndexes": [null, entry(json!({"Projection": ["ALL"]}))]}),
            ),
            "",
        ),
        (
            create(json!({"GlobalSecondaryIndexes": [
                null,
                entry(json!({"Projection": {"ProjectionType": {"ALL": null}}})),
            ]})),
            OBJECT,
        ),
        (
            create(
                json!({"KeySchema": [null, {"AttributeName": "pk", "KeyType": {"HASH": null}}]}),
            ),
            OBJECT,
        ),
        // The fault inside the first entry answers, ahead of an array entry.
        (
            create(json!({"GlobalSecondaryIndexes": [
                entry(json!({"Projection": {"ProjectionType": {"ALL": null}}})),
                ["x"],
            ]})),
            OBJECT,
        ),
        (create(json!({"ProvisionedThroughput": []})), ""),
        (create(json!({"SSESpecification": []})), ""),
        (create(json!({"Tags": [[]]})), ""),
        (
            create(json!({"SSESpecification": {"Enabled": {"x": null}}})),
            OBJECT,
        ),
        (
            create(json!({"StreamSpecification": {"StreamEnabled": {"x": null}}})),
            OBJECT,
        ),
        (update(json!({"SSESpecification": [true]})), ""),
        (update(json!({"OnDemandThroughput": [1, 1]})), ""),
        (update(json!({"WarmThroughput": [1, 1]})), ""),
        (update(json!({"ReplicaUpdates": [["r"]]})), ""),
        (
            update(
                json!({"GlobalSecondaryIndexUpdates": [{"Create": entry(json!({"Projection": ["ALL"]}))}]}),
            ),
            "",
        ),
        (
            update(json!({"GlobalSecondaryIndexUpdates": [{"Update": ["gsi"]}]})),
            "",
        ),
        (
            update(json!({"GlobalSecondaryIndexUpdates": [
                null,
                {"Update": {"IndexName": "gsi", "ProvisionedThroughput": [1, 1]}},
            ]})),
            "",
        ),
        (
            (
                "TagResource",
                json!({
                    "ResourceArn": "arn:aws:dynamodb:us-east-1:000000000000:table/missing",
                    "Tags": [null, {"Key": "a", "Value": "b"}, ["k", "v"]],
                }),
            ),
            "",
        ),
    ]
}

/// Every row is refused before the engine reads or writes a table, so the
/// context's empty catalog is not read.
#[tokio::test]
async fn read_through_members_are_refused_while_the_body_is_read() {
    let ctx = context(None).await;
    for ((operation, body), expected) in rows() {
        let shown = body.to_string();
        match dispatch(operation, body, &ctx, "").await {
            Err(DynamoDbError::SerializationException(m)) => {
                assert_eq!(m, expected, "{operation} {shown}");
            }
            Err(other) => panic!("{operation} answered {other:?} to {shown}"),
            Ok(_) => panic!("{operation} accepted {shown}"),
        }
    }
}

/// The first member of the wrong JSON type answers, in body order: an array
/// in place of a list element before a string in place of a list gets no
/// message, and the string first keeps the typed read's answer.
#[tokio::test]
async fn the_first_member_of_the_wrong_type_answers() {
    let ctx = context(None).await;
    let body = |first: (&str, Value), second: (&str, Value)| {
        let mut body = serde_json::Map::new();
        body.insert("TableName".to_owned(), json!("new"));
        body.insert(first.0.to_owned(), first.1);
        body.insert(second.0.to_owned(), second.1);
        body.insert("BillingMode".to_owned(), json!("PAY_PER_REQUEST"));
        Value::Object(body)
    };
    let array = || ("AttributeDefinitions", json!([["pk", "S"]]));
    let text = || ("KeySchema", json!("x"));
    // A tag whose Key or Value is a number ahead of a tag written as an
    // array: the number answers, with the typed read's text (#1012).
    let key = json!([{"Key": 5, "Value": "v"}, ["k", "v"]]);
    let value = json!([{"Key": "k", "Value": 5}, ["k", "v"]]);
    for (body, no_message) in [
        (body(array(), text()), true),
        (body(text(), array()), false),
        (body(("Tags", key), ("Bogus", json!(null))), false),
        (body(("Tags", value), ("Bogus", json!(null))), false),
    ] {
        let shown = body.to_string();
        match dispatch("CreateTable", body, &ctx, "")
            .await
            .map(|r| r.body)
        {
            Err(DynamoDbError::SerializationException(m)) => {
                assert_eq!(m.is_empty(), no_message, "{shown}: {m}");
            }
            other => panic!("CreateTable answered {other:?} to {shown}"),
        }
    }
}

/// A tag written as an array is not stored, by TagResource on a table that
/// exists or by CreateTable, which then creates no table.
#[tokio::test]
async fn a_tag_written_as_an_array_is_not_stored() {
    let dir = tempfile::TempDir::new().unwrap();
    let ctx = crate::test_context::catalog_context(&dir).await;
    let (operation, body) = create(json!({"TableName": "tagged"}));
    let created = dispatch(operation, body, &ctx, "")
        .await
        .expect("CreateTable");
    let arn = created.body["TableDescription"]["TableArn"].clone();
    let tag = json!({"ResourceArn": arn, "Tags": [["k", "v"]]});
    match dispatch("TagResource", tag, &ctx, "").await.map(|r| r.body) {
        Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, ""),
        other => panic!("TagResource answered {other:?}"),
    }
    let listed = dispatch("ListTagsOfResource", json!({"ResourceArn": arn}), &ctx, "")
        .await
        .expect("ListTagsOfResource");
    assert_eq!(listed.body["Tags"], json!([]), "{}", listed.body);

    let (operation, body) = create(json!({"TableName": "array-tags", "Tags": [["k", "v"]]}));
    assert!(dispatch(operation, body, &ctx, "").await.is_err());
    let described = dispatch(
        "DescribeTable",
        json!({"TableName": "array-tags"}),
        &ctx,
        "",
    )
    .await
    .map(|r| r.body);
    assert!(
        matches!(described, Err(DynamoDbError::ResourceNotFoundException(_))),
        "{described:?}"
    );
}

/// The overrides that the restore's parse reads, at any depth, ahead of a
/// `BackupArn` that is not valid and a target name of a bad length.
#[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
#[tokio::test]
async fn restore_overrides_read_through() {
    let ctx = context(None).await;
    let arn = "arn:aws:dynamodb:us-east-1:000000000000:table/t/backup/01766000000000-abcdefab";
    let index = |members: Value| {
        let mut entry = json!({
            "IndexName": "gsi",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        });
        for (member, value) in members.as_object().expect("members are an object") {
            entry[member] = value.clone();
        }
        json!([entry])
    };
    for (member, value, expected) in [
        ("ProvisionedThroughputOverride", json!([1, 1]), ""),
        ("OnDemandThroughputOverride", json!([1, 1]), ""),
        ("SSESpecificationOverride", json!([true]), ""),
        ("GlobalSecondaryIndexOverride", json!([["gsi"]]), ""),
        ("GlobalSecondaryIndexOverride", json!([null, ["gsi"]]), ""),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"Projection": ["ALL"]})),
            "",
        ),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"KeySchema": [["pk", "HASH"]]})),
            "",
        ),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"Projection": {"ProjectionType": {"ALL": null}}})),
            OBJECT,
        ),
        ("BillingModeOverride", json!({"PROVISIONED": null}), OBJECT),
        (
            "BillingModeOverride",
            json!({"PAY_PER_REQUEST": null}),
            OBJECT,
        ),
        ("LocalSecondaryIndexOverride", json!([["i"]]), ""),
        (
            "LocalSecondaryIndexOverride",
            json!([{"IndexName": "i", "Projection": ["ALL"]}]),
            "",
        ),
        ("VectorIndexOverride", json!([["v"]]), ""),
        (
            "GlobalSecondaryIndexOverride",
            index(json!({"ProvisionedThroughput": [1, 1]})),
            "",
        ),
        (
            "GlobalSecondaryIndexOverride",
            json!([null, {"IndexName": "gsi", "Projection": ["ALL"]}]),
            "",
        ),
        ("ProvisionedThroughputOverride", json!([]), ""),
    ] {
        for (backup, target) in [("not-an-arn", "a*"), (arn, "ab"), (arn, "valid-name")] {
            let body = json!({"BackupArn": backup, "TargetTableName": target, member: value});
            let shown = body.to_string();
            match dispatch("RestoreTableFromBackup", body, &ctx, "")
                .await
                .map(|r| r.body)
            {
                Err(DynamoDbError::SerializationException(m)) => {
                    assert_eq!(m, expected, "{shown}");
                }
                other => panic!("{shown} answered {other:?}"),
            }
        }
    }
    let plain = json!({
        "BackupArn": arn,
        "TargetTableName": "valid-name",
        "BillingModeOverride": "PROVISIONED",
        "ProvisionedThroughputOverride": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
        "GlobalSecondaryIndexOverride": index(json!({})),
    });
    assert!(crate::check_read_through_members("RestoreTableFromBackup", &plain).is_ok());
    // A TargetTableName of the wrong JSON type ahead of an object override
    // answers first; the override first answers for the object (measured
    // 2026-12-30).
    let mut first = serde_json::Map::new();
    first.insert("TargetTableName".to_owned(), json!(5));
    first.insert("BackupArn".to_owned(), json!(arn));
    first.insert(
        "BillingModeOverride".to_owned(),
        json!({"PROVISIONED": null}),
    );
    match crate::check_read_through_members("RestoreTableFromBackup", &Value::Object(first)) {
        Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, NUMBER),
        other => panic!("answered {other:?}"),
    }
    let mut second = serde_json::Map::new();
    second.insert(
        "BillingModeOverride".to_owned(),
        json!({"PROVISIONED": null}),
    );
    second.insert("TargetTableName".to_owned(), json!(5));
    match crate::check_read_through_members("RestoreTableFromBackup", &Value::Object(second)) {
        Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, OBJECT),
        other => panic!("answered {other:?}"),
    }
}

/// A member of the wrong JSON type that the typed read does not check, ahead
/// of a member it reads through, answers first and nothing is written
/// (measured 2026-12-30, each request twice, on a table that exists and on
/// one that does not).
#[tokio::test]
async fn a_fault_the_typed_read_skips_still_refuses_the_request() {
    let dir = tempfile::TempDir::new().unwrap();
    let ctx = crate::test_context::catalog_context(&dir).await;
    let (operation, body) = create(json!({"TableName": "plain"}));
    let _created = dispatch(operation, body, &ctx, "")
        .await
        .expect("CreateTable");
    let stream = || json!([true, "NEW_IMAGE"]);
    let tags = || json!([["k", "v"]]);
    let mut rows = vec![
        (
            create(json!({"GlobalTableSettingsReplicationMode": 5, "Tags": tags()})),
            NUMBER,
        ),
        (
            create(
                json!({"GlobalTableSettingsReplicationMode": [1], "StreamSpecification": stream()}),
            ),
            "",
        ),
        (
            create(json!({"GlobalTableSettingsReplicationMode": true, "Tags": tags()})),
            "TRUE_VALUE cannot be converted to String",
        ),
        (
            create(json!({"GlobalTableSourceArn": 5, "Tags": tags()})),
            NUMBER,
        ),
        (create(json!({"ResourcePolicy": 5, "Tags": tags()})), NUMBER),
        (
            create(json!({"SSESpecification": "x", "Tags": tags()})),
            "Unexpected field type",
        ),
        (
            create(json!({
                "ProvisionedThroughput": {"ReadCapacityUnits": "x", "WriteCapacityUnits": 1},
                "StreamSpecification": stream(),
            })),
            "STRING_VALUE cannot be converted to Long",
        ),
        (
            create(json!({"DeletionProtectionEnabled": 5.5, "StreamSpecification": stream()})),
            "DECIMAL_VALUE cannot be converted to Boolean",
        ),
        (
            create(json!({"Tags": ["x"], "StreamSpecification": stream()})),
            "Unexpected value type in payload",
        ),
        (
            create(json!({"Tags": {}, "StreamSpecification": stream()})),
            OBJECT,
        ),
        (create(json!({"VectorIndexes": [["v"]]})), ""),
    ];
    for table in ["plain", "missing"] {
        let update = |members: Value| {
            let mut body = json!({"TableName": table});
            for (member, value) in members.as_object().expect("members are an object") {
                body[member] = value.clone();
            }
            ("UpdateTable", body)
        };
        rows.extend([
            (
                update(json!({"MultiRegionConsistency": 5, "StreamSpecification": stream()})),
                NUMBER,
            ),
            (
                update(json!({"GlobalTableWitnessUpdates": "x", "StreamSpecification": stream()})),
                "Unexpected field type",
            ),
            (
                update(json!({"DisassociationProtectionEnabled": "nope", "StreamSpecification": stream()})),
                "Unexpected token received from parser",
            ),
            (
                update(json!({"ReplicaUpdates": [5], "StreamSpecification": stream()})),
                "Unexpected value type in payload",
            ),
            (
                update(json!({
                    "BillingMode": {"PROVISIONED": null},
                    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
                })),
                OBJECT,
            ),
            (
                update(json!({"StreamSpecification": {
                    "StreamEnabled": true,
                    "StreamViewType": {"NEW_IMAGE": null},
                }})),
                OBJECT,
            ),
        ]);
    }
    for ((operation, body), expected) in rows {
        let shown = body.to_string();
        match dispatch(operation, body, &ctx, "").await.map(|r| r.body) {
            Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, expected, "{shown}"),
            other => panic!("{operation} answered {other:?} to {shown}"),
        }
    }
    let listed = dispatch("ListTables", json!({}), &ctx, "")
        .await
        .expect("ListTables");
    assert_eq!(listed.body["TableNames"], json!(["plain"]));
    let described = dispatch("DescribeTable", json!({"TableName": "plain"}), &ctx, "")
        .await
        .expect("DescribeTable");
    let table = &described.body["Table"];
    assert_eq!(
        table["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST",
        "{table}"
    );
    assert!(table.get("StreamSpecification").is_none(), "{table}");
}

/// A null `Tags` entry gets the service's tag refusal in its place among the
/// tag checks, ahead of a `TableClass` outside its set, while a null index
/// entry leaves the `TableClass` answer (measured 2026-12-30, each twice).
#[tokio::test]
async fn a_null_tag_is_refused_among_the_tag_checks() {
    let ctx = context(None).await;
    let null = "Tag cannot be null";
    let class = "Invalid table-class parameter provided. Please try again with a valid \
                 table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].";
    for (body, expected) in [
        (create(json!({"Tags": [null], "TableClass": "BAD"})), null),
        (create(json!({"TableClass": "BAD", "Tags": [null]})), null),
        (create(json!({"Tags": [null]})), null),
        (
            create(json!({"Tags": [null, {"Key": "k!", "Value": "v"}]})),
            null,
        ),
        (
            create(json!({"Tags": [{"Key": "k!", "Value": "v"}, null]})),
            "The Tag Key provided is invalid, Key: k!",
        ),
        (
            create(json!({"Tags": [{"Key": "k", "Value": "v"}, {"Key": "k", "Value": "v"}, null]})),
            "Duplicate Tag Keys provided as input: Duplicate Tag Key found k",
        ),
        (
            create(json!({"TableClass": "BAD", "GlobalSecondaryIndexes": [null]})),
            class,
        ),
        (
            create(json!({"Tags": [{"Key": "k"}, null], "TableClass": "BAD"})),
            "The Tag Value provided is invalid, Value: null",
        ),
        (
            create(json!({"Tags": [{"Value": "v"}, null], "TableClass": "BAD"})),
            "The Tag Key provided is invalid, Key: null",
        ),
        (
            create(json!({"TableClass": "BAD", "Tags": [{"Key": "k"}]})),
            "The Tag Value provided is invalid, Value: null",
        ),
    ] {
        let (operation, body) = body;
        let shown = body.to_string();
        match dispatch(operation, body, &ctx, "").await.map(|r| r.body) {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, expected, "{shown}"),
            other => panic!("CreateTable answered {other:?} to {shown}"),
        }
    }
    // A missing TableName and a later member of the wrong JSON type answer
    // ahead of the null.
    let mut nameless = create(json!({"Tags": [null]})).1;
    nameless.as_object_mut().unwrap().remove("TableName");
    match dispatch("CreateTable", nameless, &ctx, "")
        .await
        .map(|r| r.body)
    {
        Err(DynamoDbError::ValidationException(m)) => assert_eq!(
            m,
            "The parameter 'TableName' is required but was not present in the request"
        ),
        other => panic!("CreateTable answered {other:?}"),
    }
    let (_, later) = create(json!({"Tags": [null], "LocalSecondaryIndexes": "x"}));
    let answer = dispatch("CreateTable", later, &ctx, "")
        .await
        .map(|r| r.body);
    assert!(
        matches!(answer, Err(DynamoDbError::SerializationException(_))),
        "{answer:?}"
    );
    // A member the typed read skips, of the wrong JSON type, answers ahead of
    // the null tag in either order (measured 2026-12-31).
    for skipped in [
        json!({"GlobalTableSettingsReplicationMode": 5, "Tags": [null]}),
        json!({"Tags": [null], "GlobalTableSettingsReplicationMode": 5}),
        json!({"SSESpecification": "x", "Tags": [null]}),
    ] {
        let (_, body) = create(skipped);
        let answer = dispatch("CreateTable", body, &ctx, "")
            .await
            .map(|r| r.body);
        assert!(
            matches!(answer, Err(DynamoDbError::SerializationException(_))),
            "{answer:?}"
        );
    }
    // TagResource answers it ahead of the table lookup.
    let missing = "arn:aws:dynamodb:us-east-1:000000000000:table/missing";
    for (tags, expected) in [
        (json!([null]), null),
        (
            json!([{"Key": "k!", "Value": "v"}, null]),
            "The Tag Key provided is invalid, Key: k!",
        ),
        (
            json!([{"Key": "k"}]),
            "The Tag Value provided is invalid, Value: null",
        ),
        (
            json!([{"Value": "v"}]),
            "The Tag Key provided is invalid, Key: null",
        ),
    ] {
        let body = json!({"ResourceArn": missing, "Tags": tags});
        match dispatch("TagResource", body, &ctx, "")
            .await
            .map(|r| r.body)
        {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, expected),
            other => panic!("TagResource answered {other:?}"),
        }
    }
}

/// A later `Tags` entry of the wrong JSON type answers with the
/// `SerializationException` ahead of the tag checks of the entries before it,
/// on a missing table ARN (measured 2026-12-31, each twice).
#[tokio::test]
async fn tag_resource_answers_a_wrong_type_entry_ahead_of_the_tag_checks() {
    let ctx = context(None).await;
    let missing = "arn:aws:dynamodb:us-east-1:000000000000:table/missing";
    let unexpected = "Unexpected value type in payload";
    for (tags, expected) in [
        (json!([null, {"Key": 5, "Value": "v"}]), NUMBER),
        (json!([null, {"Key": "k", "Value": 5}]), NUMBER),
        (json!([null, "x"]), unexpected),
        (json!([null, true]), unexpected),
        (json!([{"Key": "k"}, {"Key": 5, "Value": "v"}]), NUMBER),
        (json!([{"Key": "k"}, {"Key": "j", "Value": 5}]), NUMBER),
        (json!([{"Key": "k"}, "x"]), unexpected),
        (json!([{"Value": 5}]), NUMBER),
        (json!([{"Key": "a", "Value": "1"}, {"Value": 5}]), NUMBER),
        (json!([{"Value": {}}]), OBJECT),
    ] {
        let shown = tags.to_string();
        let body = json!({"ResourceArn": missing, "Tags": tags});
        match dispatch("TagResource", body, &ctx, "")
            .await
            .map(|r| r.body)
        {
            Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, expected, "{shown}"),
            other => panic!("TagResource answered {other:?} to {shown}"),
        }
    }
}
