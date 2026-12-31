// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB's answers to `CreateTable` and `UpdateTable` requests with more
//! than one member constraint fault, or with a fault beside a member of the
//! wrong JSON type or a table name of a bad length (measured in us-east-1 on
//! 2026-12-24, each request twice with the same answer). The rows are in
//! `testdata/table-member-faults.json`. A `SerializationException` row
//! checks the type alone: its text is #1012.

#[cfg(feature = "partiql")]
use extenddb_core::error::DynamoDbError;
use serde_json::Value;

use super::member_order;
#[cfg(feature = "partiql")]
use crate::dispatch;
// The context comes from `partiql::test_context`, so the tests that dispatch
// run only with the `partiql` feature, which is on by default.
#[cfg(feature = "partiql")]
use crate::partiql::test_context::context;

/// Every row is refused before the engine reads or writes a table, so the
/// context's empty catalog is not read.
#[cfg(feature = "partiql")]
#[tokio::test]
async fn member_constraint_faults_answer_as_dynamodb_does() {
    let rows: Vec<Value> =
        serde_json::from_str(include_str!("../testdata/table-member-faults.json")).unwrap();
    let ctx = context(None).await;
    for row in rows {
        let name = row["row"].as_str().unwrap();
        let operation = row["operation"].as_str().unwrap();
        let answer = dispatch(operation, row["body"].clone(), &ctx, "").await;
        match (answer, row["type"].as_str().unwrap()) {
            (Err(DynamoDbError::ValidationException(m)), "ValidationException") => {
                assert_eq!(m, row["message"].as_str().unwrap(), "{name}");
            }
            (Err(DynamoDbError::SerializationException(_)), "SerializationException") => {}
            (Err(other), _) => panic!("{name}: {other:?}"),
            (Ok(_), _) => panic!("{name}: accepted"),
        }
    }
}

/// A key attribute name is counted in characters: 256 U+00E9 gets the length
/// clauses, and 128 U+1F600 (256 UTF-16 code units) gets none (measured in
/// us-east-1 on 2026-12-15, #1922).
#[test]
fn a_key_attribute_name_is_counted_in_characters() {
    let long = "Member must have length less than or equal to 255";
    let e256 = "\u{e9}".repeat(256);
    for (name, expected) in [
        ("\u{1F600}".repeat(128), vec![]),
        (
            e256.clone(),
            vec![
                (Some(e256.clone()), "keySchema.1.member.attributeName"),
                (Some(e256), "attributeDefinitions.1.member.attributeName"),
            ],
        ),
    ] {
        let mut body = serde_json::json!({
            "KeySchema": [{"AttributeName": name, "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": name, "AttributeType": "S"}],
        });
        let mut faults = crate::nested_enums::EnumFaults::default();
        faults.table_members(&mut body);
        faults.create_table_members(&mut body);
        let mut got = faults.0;
        got.sort_by_key(|(_, p, _)| p.clone());
        let mut expected: Vec<_> = expected
            .into_iter()
            .map(|(v, p)| (v, p.to_owned(), long.to_owned()))
            .collect();
        expected.sort_by_key(|(_, p, _)| p.clone());
        assert_eq!(got, expected, "{} characters", name.chars().count());
    }
}

/// A long list records at most ten faults of its own, and only ten are
/// listed, so a body of many bad elements keeps a small record.
#[test]
fn a_long_list_keeps_the_record_small() {
    let many = |element: Value| Value::Array(vec![element; 100_000]);
    let index = serde_json::json!({"Projection": {"ProjectionType": "X"}});
    let mut body = serde_json::json!({
        "BillingMode": "BOGUS",
        "KeySchema": many(serde_json::json!({})),
        "AttributeDefinitions": many(serde_json::json!({})),
        "GlobalSecondaryIndexes": many(index.clone()),
        "LocalSecondaryIndexes": many(index),
    });
    let faults = crate::nested_enums::EnumFaults::create_table(&mut body).unwrap();
    // Six list walks (the projection types and the other members of both
    // index lists, the keys and the definitions) each stop after the
    // element that brings their own count to ten, and an element adds at
    // most four faults.
    assert!(faults.0.len() <= 1 + 6 * (10 + 3), "{}", faults.0.len());
    let mut update = serde_json::json!({
        "TableName": "t",
        "GlobalSecondaryIndexUpdates": many(serde_json::json!({"Delete": {}})),
        "ReplicaUpdates": many(serde_json::json!({"Delete": {}})),
        "GlobalTableWitnessUpdates": many(serde_json::json!({"Create": {}})),
    });
    let faults = crate::nested_enums::EnumFaults::update_table(&mut update).unwrap();
    assert!(faults.0.len() <= 3 * 10, "{}", faults.0.len());
}

/// The request's members in a table of 32 buckets, a structure's in one of
/// 16, and the elements of a list in their order.
#[test]
fn member_order_follows_the_java_hash_map_of_each_structure() {
    let mut paths = [
        "localSecondaryIndexes.1.member.projection.projectionType",
        "attributeDefinitions.1.member.attributeType",
        "streamSpecification.streamEnabled",
        "streamSpecification.streamViewType",
        "keySchema.2.member.keyType",
        "keySchema.1.member.keyType",
        "keySchema.1.member.attributeName",
        "provisionedThroughput.readCapacityUnits",
        "provisionedThroughput.writeCapacityUnits",
        "tableThroughputMode",
        "sSESpecification.sSEType",
        "billingMode",
        "globalSecondaryIndexes.1.member.projection.projectionType",
        "globalSecondaryIndexes.1.member.indexName",
    ];
    paths.sort_by_key(|p| member_order(p));
    assert_eq!(
        paths,
        [
            "globalSecondaryIndexes.1.member.indexName",
            "globalSecondaryIndexes.1.member.projection.projectionType",
            "billingMode",
            "sSESpecification.sSEType",
            "tableThroughputMode",
            "keySchema.1.member.attributeName",
            "keySchema.1.member.keyType",
            "keySchema.2.member.keyType",
            "provisionedThroughput.writeCapacityUnits",
            "provisionedThroughput.readCapacityUnits",
            "streamSpecification.streamViewType",
            "streamSpecification.streamEnabled",
            "attributeDefinitions.1.member.attributeType",
            "localSecondaryIndexes.1.member.projection.projectionType",
        ]
    );
}

/// The name checks skip a table ARN, so a fault beside one is listed, as
/// the service answers (measured in us-east-1 on 2026-12-30, each request
/// twice).
#[cfg(feature = "partiql")]
#[tokio::test]
async fn an_update_table_by_arn_skips_the_name_checks() {
    let ctx = context(None).await;
    let body = serde_json::json!({
        "TableName": "arn:aws:dynamodb:us-east-1:000000000000:table/none",
        "BillingMode": "BOGUS",
    });
    let message = match dispatch("UpdateTable", body, &ctx, "").await {
        Err(DynamoDbError::ValidationException(message)) => message,
        Err(other) => panic!("{other:?}"),
        Ok(_) => panic!("accepted"),
    };
    assert_eq!(
        message,
        "1 validation error detected: Value 'BOGUS' at 'billingMode' failed to satisfy \
         constraint: Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]"
    );
}

/// An empty index name gets the length clause and the pattern clause. The
/// service lists the two in either order (measured in us-east-1 on
/// 2026-12-30, two of three answers with the length clause first), so the
/// rows do not hold this request.
#[test]
fn an_empty_index_name_gets_the_pattern_clause() {
    let mut body = serde_json::json!({
        "GlobalSecondaryIndexes": [{
            "IndexName": "",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }],
    });
    let mut faults = crate::nested_enums::EnumFaults::default();
    faults.create_table_members(&mut body);
    let path = "globalSecondaryIndexes.1.member.indexName";
    let mut got: Vec<_> = faults
        .0
        .iter()
        .map(|(_, p, c)| (p.as_str(), c.as_str()))
        .collect();
    got.sort_unstable();
    assert_eq!(
        got,
        [
            (path, "Member must have length greater than or equal to 3"),
            (
                path,
                "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
            ),
        ]
    );
}

/// `create` and `update` share a bucket of a `GlobalSecondaryIndexUpdates`
/// element, and every fault of the `Create` comes first (measured in
/// us-east-1 on 2026-12-30, each request twice).
#[test]
fn a_create_sorts_ahead_of_an_update_of_one_element() {
    let mut paths = [
        "globalSecondaryIndexUpdates.1.member.delete.indexName",
        "globalSecondaryIndexUpdates.1.member.update.indexName",
        "globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.readCapacityUnits",
        "globalSecondaryIndexUpdates.1.member.create.projection",
        "globalSecondaryIndexUpdates.1.member.create.keySchema",
    ];
    paths.sort_by_key(|p| member_order(p));
    assert_eq!(
        paths,
        [
            "globalSecondaryIndexUpdates.1.member.create.keySchema",
            "globalSecondaryIndexUpdates.1.member.create.projection",
            "globalSecondaryIndexUpdates.1.member.update.indexName",
            "globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.readCapacityUnits",
            "globalSecondaryIndexUpdates.1.member.delete.indexName",
        ]
    );
}
