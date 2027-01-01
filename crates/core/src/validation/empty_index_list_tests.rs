// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CreateTable` with an empty `GlobalSecondaryIndexes` or
//! `LocalSecondaryIndexes` list, read from the request body as the handler
//! reads it. DynamoDB refused each row of `rows` in us-east-1, the first six
//! on 2026-11-14, the next four on 2026-11-18 and the others on 2026-12-14.
//! The vector index rows and the empty GSI key schema are not measured beside
//! an empty list.

use serde_json::{Value, json};

use super::validate_create_table;
use crate::limits::LimitsConfig;
use crate::types::CreateTableInput;

/// An on-demand table keyed on `pk` and `sk`, with a string definition for
/// each name in `defs`, and `members` added.
fn request(defs: &[&str], members: Value) -> Value {
    let defs: Vec<Value> = defs
        .iter()
        .map(|name| json!({"AttributeName": name, "AttributeType": "S"}))
        .collect();
    let mut body = json!({
        "TableName": "empty-index-list",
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

fn answer(body: &Value) -> Result<(), String> {
    let input: CreateTableInput = serde_json::from_value(body.clone()).expect("the body reads");
    validate_create_table(&input, &LimitsConfig::default()).map_err(|e| e.to_string())
}

/// A local secondary index keyed on `pk` and `stamp`.
fn local(name: &str, projection: &str) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "stamp", "KeyType": "RANGE"},
        ],
        "Projection": {"ProjectionType": projection},
    })
}

/// Each row names the member DynamoDB names. A row with `None` has another
/// fault that DynamoDB answers first: it gets the answer of the same request
/// without `GlobalSecondaryIndexes`, which is a refusal.
#[test]
fn an_empty_index_list_gets_the_answer_dynamodb_gives() {
    let gsi = json!([{
        "IndexName": "by-label",
        "KeySchema": [{"AttributeName": "label", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
    }]);
    let lsi = json!([local("by-stamp", "ALL")]);
    let four = ["pk", "sk", "label", "stamp"];
    let two = ["pk", "sk"];
    let two_hash_keys = json!([
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "HASH"},
    ]);
    let with_stamp = ["pk", "sk", "stamp"];
    let with_label = ["pk", "sk", "label"];
    let one = json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    let mut gsi_with_throughput = gsi.clone();
    gsi_with_throughput[0]["ProvisionedThroughput"] = one.clone();
    let mut range_only_gsi = gsi.clone();
    range_only_gsi[0]["KeySchema"][0]["KeyType"] = json!("RANGE");
    let six: Vec<Value> = (1..=6)
        .map(|n| local(&format!("by-stamp-{n}"), "ALL"))
        .collect();
    let rows = [
        (
            request(&four, json!({"GlobalSecondaryIndexes": []})),
            Some("GlobalSecondaryIndexes"),
        ),
        (
            request(&four, json!({"LocalSecondaryIndexes": []})),
            Some("LocalSecondaryIndexes"),
        ),
        (
            request(
                &four,
                json!({"GlobalSecondaryIndexes": [], "LocalSecondaryIndexes": []}),
            ),
            Some("LocalSecondaryIndexes"),
        ),
        (
            request(
                &four,
                json!({"GlobalSecondaryIndexes": [], "LocalSecondaryIndexes": lsi}),
            ),
            Some("GlobalSecondaryIndexes"),
        ),
        (
            request(
                &four,
                json!({"GlobalSecondaryIndexes": gsi, "LocalSecondaryIndexes": []}),
            ),
            Some("LocalSecondaryIndexes"),
        ),
        (
            request(&two, json!({"GlobalSecondaryIndexes": []})),
            Some("GlobalSecondaryIndexes"),
        ),
        (
            request(
                &two,
                json!({"GlobalSecondaryIndexes": [], "BillingMode": "PROVISIONED"}),
            ),
            None,
        ),
        (
            request(
                &two,
                json!({"GlobalSecondaryIndexes": [], "KeySchema": two_hash_keys}),
            ),
            None,
        ),
        (
            request(&["pk"], json!({"GlobalSecondaryIndexes": []})),
            None,
        ),
        (
            request(
                &two,
                json!({"GlobalSecondaryIndexes": [], "LocalSecondaryIndexes": lsi}),
            ),
            None,
        ),
        // The table's throughput against its billing mode comes first.
        (
            request(
                &two,
                json!({"GlobalSecondaryIndexes": [], "ProvisionedThroughput": one}),
            ),
            None,
        ),
        (
            request(
                &two,
                json!({
                    "GlobalSecondaryIndexes": [],
                    "BillingMode": "PROVISIONED",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 1},
                }),
            ),
            None,
        ),
        // Each local secondary index fault comes before an empty
        // GlobalSecondaryIndexes list.
        (
            request(
                &["pk", "stamp"],
                json!({
                    "GlobalSecondaryIndexes": [],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "LocalSecondaryIndexes": lsi,
                }),
            ),
            None,
        ),
        (
            request(
                &with_stamp,
                json!({
                    "GlobalSecondaryIndexes": [],
                    "LocalSecondaryIndexes": [local("dup", "ALL"), local("dup", "ALL")],
                }),
            ),
            None,
        ),
        (
            request(
                &with_stamp,
                json!({
                    "GlobalSecondaryIndexes": [],
                    "LocalSecondaryIndexes": [local("by-stamp", "INCLUDE")],
                }),
            ),
            None,
        ),
        (
            request(
                &with_stamp,
                json!({"GlobalSecondaryIndexes": [], "LocalSecondaryIndexes": six}),
            ),
            None,
        ),
        // An empty LocalSecondaryIndexes list comes before each fault of a
        // global secondary index.
        (
            request(
                &two,
                json!({"LocalSecondaryIndexes": [], "GlobalSecondaryIndexes": gsi}),
            ),
            Some("LocalSecondaryIndexes"),
        ),
        (
            request(
                &with_label,
                json!({"LocalSecondaryIndexes": [], "GlobalSecondaryIndexes": range_only_gsi}),
            ),
            Some("LocalSecondaryIndexes"),
        ),
        (
            request(
                &with_label,
                json!({
                    "LocalSecondaryIndexes": [],
                    "GlobalSecondaryIndexes": gsi_with_throughput,
                }),
            ),
            Some("LocalSecondaryIndexes"),
        ),
        (
            request(
                &with_label,
                json!({
                    "LocalSecondaryIndexes": [],
                    "GlobalSecondaryIndexes": gsi,
                    "BillingMode": "PROVISIONED",
                    "ProvisionedThroughput": one,
                }),
            ),
            Some("LocalSecondaryIndexes"),
        ),
    ];
    // Each member constraint of a vector index comes before an empty list,
    // with the answer it gets without the list.
    let vector = json!({
        "IndexName": "by-embedding",
        "Dimensions": 4,
        "DistanceFunction": "COSINE",
        "VectorAttribute": {"AttributeName": "emb"},
        "Projection": {"ProjectionType": "ALL"},
    });
    let member = |path: &str, value: &str, constraint: &str| {
        format!(
            "1 validation error detected: Value {value} at \
             'vectorIndexes.1.member.{path}' failed to satisfy constraint: \
             Member must {constraint}"
        )
    };
    let vector_faults: Vec<(Value, String)> = [
        (
            "Dimensions",
            json!(0),
            member("dimensions", "'0'", "have value greater than or equal to 1"),
        ),
        (
            "Projection",
            Value::Null,
            member("projection", "null", "not be null"),
        ),
        (
            "IndexName",
            json!("ab"),
            member(
                "indexName",
                "'ab'",
                "have length greater than or equal to 3",
            ),
        ),
        (
            "VectorAttribute",
            json!({"AttributeName": ""}),
            "VectorAttribute.AttributeName must not be empty".to_owned(),
        ),
    ]
    .into_iter()
    .map(|(field, value, text)| {
        let mut index = vector.clone();
        index[field] = value;
        (index, text)
    })
    .collect();
    let vector_rows = vector_faults.iter().map(|(index, _)| {
        (
            request(
                &two,
                json!({"GlobalSecondaryIndexes": [], "VectorIndexes": [index]}),
            ),
            None,
        )
    });
    for (body, named) in rows.into_iter().chain(vector_rows) {
        let expected = match named {
            Some(member) => Err(format!(
                "One or more parameter values were invalid: List of {member} is empty"
            )),
            None => {
                let mut without = body.clone();
                without
                    .as_object_mut()
                    .expect("an object")
                    .remove("GlobalSecondaryIndexes");
                let refusal = answer(&without);
                assert!(refusal.is_err(), "{without}");
                refusal
            }
        };
        assert_eq!(answer(&body), expected, "{body}");
    }
    // These rows name their text, because the `None` form removes only
    // `GlobalSecondaryIndexes`: an empty `LocalSecondaryIndexes` list beside
    // each vector index fault, then a vector index fault beside a table or
    // local index fault, which it precedes as in `gsi_throughput`.
    let (zero, dimensions) = &vector_faults[0];
    let lsi_rows = vector_faults.iter().map(|(index, text)| {
        (
            request(
                &two,
                json!({"LocalSecondaryIndexes": [], "VectorIndexes": [index]}),
            ),
            text.clone(),
        )
    });
    let order_rows = [
        // An undefined table key beside a provisioned GSI with no
        // throughput: main answers the vector index fault here too.
        (
            request(
                &["pk"],
                json!({
                    "LocalSecondaryIndexes": [],
                    "GlobalSecondaryIndexes": gsi,
                    "BillingMode": "PROVISIONED",
                    "ProvisionedThroughput": one,
                    "VectorIndexes": [zero],
                }),
            ),
            dimensions.clone(),
        ),
        // An undefined table key beside an empty GlobalSecondaryIndexes
        // list: main answers the vector index fault here too.
        (
            request(
                &["pk"],
                json!({"GlobalSecondaryIndexes": [], "VectorIndexes": [zero]}),
            ),
            dimensions.clone(),
        ),
        // A hash-only table with a local secondary index.
        (
            request(
                &["pk", "stamp"],
                json!({
                    "GlobalSecondaryIndexes": [],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "LocalSecondaryIndexes": lsi,
                    "VectorIndexes": [zero],
                }),
            ),
            dimensions.clone(),
        ),
    ];
    for (body, text) in lsi_rows.chain(order_rows) {
        assert_eq!(answer(&body), Err(text), "{body}");
    }
    // An absent member is not a list: the sixth request passes without it.
    assert_eq!(answer(&request(&two, json!({}))), Ok(()));
}

/// An empty GSI `KeySchema` keeps the answer it gets without the empty
/// `LocalSecondaryIndexes` list. The service reports an empty key schema as
/// a member constraint, and `gsi_throughput` answers it before its own rule
/// for that reason. Its order beside an empty list is not measured.
#[test]
fn an_empty_gsi_key_schema_keeps_its_answer() {
    let gsi = json!([{
        "IndexName": "by-label",
        "KeySchema": [],
        "Projection": {"ProjectionType": "ALL"},
    }]);
    let body = request(
        &["pk", "sk"],
        json!({"LocalSecondaryIndexes": [], "GlobalSecondaryIndexes": gsi}),
    );
    let mut without = body.clone();
    without
        .as_object_mut()
        .expect("an object")
        .remove("LocalSecondaryIndexes");
    assert_eq!(answer(&body), answer(&without));
    assert!(
        answer(&body).is_err_and(|m| m.contains("No defined key schema for index: by-label")),
        "{body}"
    );
}
