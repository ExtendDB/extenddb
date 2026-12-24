// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CreateTable` with an empty `VectorIndexes` list, an unused definition,
//! more than 100 projected attributes or more than 20 global secondary and
//! vector indexes, beside the checks the service answers before or after
//! them. The service refused each row of `rows` in us-east-1 on 2026-12-17,
//! the index count rows on 2026-12-19.

use serde_json::{Value, json};

use super::{validate_create_table, validate_recorded_table};
use crate::limits::LimitsConfig;
use crate::types::CreateTableInput;

const BUDGET: &str = "One or more parameter values were invalid: Number of projected \
                      attributes in all indexes exceeds limit of 100, number of projected \
                      attributes:101";
const UNUSED: &str = "One or more parameter values were invalid: Some AttributeDefinitions are \
                      not used. AttributeDefinitions: [pk, spare], keys used: [pk]";
const EMPTY: &str = "One or more parameter values were invalid: List of VectorIndexes is empty";
const DIMENSIONS: &str = "One or more parameter values were invalid: Number of dimensions must \
                          be between 1 and 4096 inclusive.";
const INCLUDE: &str = "One or more parameter values were invalid: ProjectionType is INCLUDE, but \
                       NonKeyAttributes is not specified";
const SAME_DIMENSIONS: &str = "One or more parameter values were invalid: Conflicting attribute \
                               definition for 'emb'. All VectorIndexes on the same vector \
                               attribute must use the same dimensions.";
const GSI_COUNT: &str = "One or more parameter values were invalid: GlobalSecondaryIndex count \
                         exceeds the per-table limit of 20";
const VECTOR_COUNT: &str = "One or more parameter values were invalid: VectorIndex count exceeds \
                            the per-table limit of 5";

/// `gsis` `KEYS_ONLY` GSIs on `g` and `vectors` `KEYS_ONLY` vector indexes,
/// each on its own attribute. A count of 0 leaves its member out.
fn indexes(gsis: usize, vectors: usize) -> Value {
    let keys_only = json!({"ProjectionType": "KEYS_ONLY"});
    let mut members = json!({});
    if gsis > 0 {
        members["GlobalSecondaryIndexes"] = (0..gsis)
            .map(|i| gsi(&format!("gix{i:02}"), &keys_only))
            .collect();
    }
    if vectors > 0 {
        members["VectorIndexes"] = (0..vectors)
            .map(|i| vector(&format!("vix{i}"), &format!("e{i}"), 4, 0))
            .collect();
    }
    members
}

fn input(defs: &[&str], members: &Value) -> CreateTableInput {
    let defs: Vec<Value> = defs
        .iter()
        .map(|name| json!({"AttributeName": name, "AttributeType": "S"}))
        .collect();
    let mut body = json!({
        "TableName": "vector-create-order",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": defs,
    });
    let Value::Object(members) = members.clone() else {
        unreachable!("members is an object")
    };
    body.as_object_mut().expect("an object").extend(members);
    serde_json::from_value(body).expect("the body reads")
}

/// A vector index on `attr` with 4 dimensions. `names` > 0 projects
/// `INCLUDE` with that many names, which counts `names` + 1.
fn vector(name: &str, attr: &str, dims: u32, names: usize) -> Value {
    let projection = if names == 0 {
        json!({"ProjectionType": "KEYS_ONLY"})
    } else {
        let names: Vec<String> = (0..names).map(|i| format!("{name}-{i}")).collect();
        json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": names})
    };
    json!({
        "IndexName": name,
        "VectorAttribute": {"AttributeName": attr},
        "Dimensions": dims,
        "DistanceFunction": "COSINE",
        "Projection": projection,
    })
}

fn gsi(name: &str, projection: &Value) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": projection,
    })
}

/// Five vector indexes that count 20 each, and a GSI on `g` with one name:
/// 101 projected attributes.
fn over_budget() -> (Value, Value) {
    let vectors: Vec<Value> = (0..5)
        .map(|p| vector(&format!("vectors-{p}"), &format!("emb{p}"), 4, 19))
        .collect();
    let gsis = json!([gsi(
        "idx",
        &json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["g0"]})
    )]);
    (Value::Array(vectors), gsis)
}

#[test]
fn the_vector_index_create_checks_answer_in_the_order_dynamodb_gives() {
    let (vectors, gsis) = over_budget();
    let one = json!([vector("vix", "emb", 4, 0)]);
    let include_empty = json!({"ProjectionType": "INCLUDE"});
    let gsis_21: Vec<Value> = (0..21)
        .map(|i| {
            gsi(
                &format!("gix{i:02}"),
                &json!({"ProjectionType": "KEYS_ONLY"}),
            )
        })
        .collect();
    let different = json!([vector("vix0", "emb", 4, 0), vector("vix1", "emb", 8, 0)]);
    let mut dims_4097 = vectors.clone();
    dims_4097[4]["Dimensions"] = json!(4097);
    let mut provisioned_gsis = gsis.clone();
    provisioned_gsis[0]["ProvisionedThroughput"] =
        json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    let one_throughput = json!({"ReadCapacityUnits": 1, "WriteCapacityUnits": 1});
    let rows: [(&[&str], Value, &str); 19] = [
        // The vector indexes count in the limit of 20 GSIs, which answers
        // before the limit of 5 vector indexes.
        (&["pk", "g"], indexes(21, 0), GSI_COUNT),
        (&["pk", "g"], indexes(16, 5), GSI_COUNT),
        (&["pk", "g"], indexes(20, 5), GSI_COUNT),
        (&["pk", "g"], indexes(20, 1), GSI_COUNT),
        (&["pk", "g"], indexes(15, 6), GSI_COUNT),
        (&["pk", "g"], indexes(1, 6), VECTOR_COUNT),
        (&["pk", "spare"], json!({"VectorIndexes": []}), EMPTY),
        (
            &["pk", "g"],
            json!({"VectorIndexes": [], "GlobalSecondaryIndexes": gsis_21}),
            EMPTY,
        ),
        (
            &["pk", "g"],
            json!({"VectorIndexes": [], "GlobalSecondaryIndexes": [gsi("gix", &include_empty)]}),
            INCLUDE,
        ),
        (
            &["pk", "g"],
            json!({"VectorIndexes": vectors, "GlobalSecondaryIndexes": gsis}),
            BUDGET,
        ),
        (
            &["pk", "g", "spare"],
            json!({"VectorIndexes": vectors, "GlobalSecondaryIndexes": gsis}),
            BUDGET,
        ),
        (
            &["pk", "g"],
            json!({"VectorIndexes": dims_4097, "GlobalSecondaryIndexes": gsis}),
            DIMENSIONS,
        ),
        (
            &["pk", "g"],
            json!({
                "VectorIndexes": vectors, "GlobalSecondaryIndexes": provisioned_gsis,
                "BillingMode": "PROVISIONED", "ProvisionedThroughput": one_throughput,
            }),
            BUDGET,
        ),
        (
            &["pk", "g", "spare"],
            json!({"VectorIndexes": one, "GlobalSecondaryIndexes": [gsi("gix", &include_empty)]}),
            INCLUDE,
        ),
        (
            &["pk", "spare"],
            json!({"VectorIndexes": different}),
            SAME_DIMENSIONS,
        ),
        (
            &["pk", "g", "spare"],
            json!({"VectorIndexes": one, "GlobalSecondaryIndexes": gsis_21}),
            "One or more parameter values were invalid: Some AttributeDefinitions are not used. \
             AttributeDefinitions: [pk, g, spare], keys used: [g, pk]",
        ),
        (
            &["pk", "spare"],
            json!({"VectorIndexes": one, "StreamSpecification": {"StreamEnabled": true}}),
            UNUSED,
        ),
        (
            &["pk"],
            json!({
                "VectorIndexes": different, "BillingMode": "PROVISIONED",
                "ProvisionedThroughput": one_throughput,
            }),
            SAME_DIMENSIONS,
        ),
        (
            &["pk", "emb"],
            json!({"VectorIndexes": different}),
            SAME_DIMENSIONS,
        ),
    ];
    for (defs, members, want) in rows {
        let got = validate_create_table(&input(defs, &members), &LimitsConfig::default())
            .map_err(|e| e.to_string());
        assert_eq!(got, Err(want.to_owned()), "{members}");
    }
}

/// The keys used list an LSI key before a GSI key in one bucket (`Aa` and
/// `BB` have one Java hash, `q` and `a` share a bucket of 16). Five vector
/// indexes that project `ALL`, beside 96 GSI names, pass the budget and get
/// the stream text, with or without an `INLINE_FILTER` element on each.
#[test]
fn lsi_keys_come_before_gsi_keys_and_an_all_projection_adds_nothing() {
    let with_lsi_and_gsi = |lsi_key: &str, gsi_key: &str| {
        json!({
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "lix",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": lsi_key, "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gix",
                "KeySchema": [{"AttributeName": gsi_key, "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }],
            "VectorIndexes": [vector("vix", "emb", 4, 0)],
        })
    };
    let all_projections = |search_schema: Option<Value>| {
        let gsis: Vec<Value> = [20, 20, 20, 20, 16]
            .iter()
            .enumerate()
            .map(|(i, &n)| {
                let names: Vec<String> = (0..n).map(|j| format!("g{i}-{j}")).collect();
                gsi(
                    &format!("idx{i}"),
                    &json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": names}),
                )
            })
            .collect();
        let vectors: Vec<Value> = (0..5)
            .map(|p| {
                let mut v = vector(&format!("vectors-{p}"), &format!("emb{p}"), 4, 0);
                v["Projection"] = json!({"ProjectionType": "ALL"});
                if let Some(schema) = &search_schema {
                    v["SearchSchema"] = schema.clone();
                }
                v
            })
            .collect();
        json!({
            "VectorIndexes": vectors, "GlobalSecondaryIndexes": gsis,
            "StreamSpecification": {"StreamEnabled": true},
        })
    };
    let stream = "One or more parameter values were invalid: Table is being created with a \
                  stream enabled, UpdateViewType is required";
    let rows: [(&[&str], Value, &str); 4] = [
        (
            &["pk", "sk", "Aa", "BB", "spare"],
            with_lsi_and_gsi("Aa", "BB"),
            "One or more parameter values were invalid: Some AttributeDefinitions are not used. \
             AttributeDefinitions: [sk, Aa, BB, pk, spare], keys used: [Aa, BB, sk, pk]",
        ),
        (
            &["pk", "sk", "a", "q", "spare"],
            with_lsi_and_gsi("q", "a"),
            "One or more parameter values were invalid: Some AttributeDefinitions are not used. \
             AttributeDefinitions: [sk, a, q, pk, spare], keys used: [q, a, sk, pk]",
        ),
        (&["pk", "g"], all_projections(None), stream),
        (
            &["pk", "g", "tier"],
            all_projections(Some(
                json!([{"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}]),
            )),
            stream,
        ),
    ];
    for (defs, members, want) in rows {
        let got = validate_create_table(&input(defs, &members), &LimitsConfig::default())
            .map_err(|e| e.to_string());
        assert_eq!(got, Err(want.to_owned()), "{members}");
    }
}

/// What one vector index adds to the budget: each name once, its vector
/// attribute, its `INLINE_FILTER` elements and no `HASH` element (measured
/// 2026-12-17).
#[test]
fn a_vector_index_counts_each_name_once_and_no_hash_element() {
    use crate::types::{Projection, ProjectionType, SearchSchemaElement};
    let include = Projection {
        projection_type: ProjectionType::Include,
        non_key_attributes: Some(vec!["a".to_owned(), "tier".to_owned()]),
    };
    let element = |name: &str, element_type: &str| json!({"AttributeName": name, "SearchSchemaElementType": element_type});
    let rows = [
        (json!([]), "emb", 3),
        (json!([element("tenant", "HASH")]), "emb", 3),
        (json!([element("tier", "INLINE_FILTER")]), "emb", 3),
        (json!([element("zone", "INLINE_FILTER")]), "emb", 4),
        (json!([]), "a", 2),
    ];
    for (elements, attribute, want) in rows {
        let schema: Vec<SearchSchemaElement> =
            serde_json::from_value(elements.clone()).expect("the elements read");
        let got =
            super::vector_index_projected_attributes(Some(&include), attribute, Some(&schema));
        assert_eq!(got, want, "{attribute} {elements}");
    }
}

/// A recorded table counts as 1.2.0 counted, without its vector indexes, so
/// the backup of a table 1.2.0 created restores: one over the budget, and one
/// with 20 GSIs and 5 vector indexes.
#[test]
fn a_restore_leaves_the_vector_indexes_out_of_the_budget() {
    let (vectors, gsis) = over_budget();
    let over_budget = json!({"VectorIndexes": vectors, "GlobalSecondaryIndexes": gsis});
    for members in [over_budget, indexes(20, 5)] {
        let table = input(&["pk", "g"], &members);
        validate_create_table(&table, &LimitsConfig::default())
            .expect_err("refused at CreateTable");
        validate_recorded_table(&table, &LimitsConfig::default())
            .expect("a recorded table restores");
    }
}

/// The GSI count text gives the configured limit, and a table of GSIs and
/// vector indexes at the limit is accepted (15 and 5, measured in us-east-1
/// on 2026-12-19).
#[test]
fn the_gsi_count_gives_the_configured_limit() {
    for (limit, gsis, vectors, want) in [
        (20, 15, 5, None),
        (2, 1, 1, None),
        (
            2,
            2,
            1,
            Some(GSI_COUNT.replace("limit of 20", "limit of 2")),
        ),
    ] {
        let limits = LimitsConfig {
            max_gsis_per_table: limit,
            ..LimitsConfig::default()
        };
        let got = validate_create_table(&input(&["pk", "g"], &indexes(gsis, vectors)), &limits);
        assert_eq!(
            got.err().map(|e| e.to_string()),
            want,
            "{gsis} GSIs and {vectors} vector indexes at a limit of {limit}"
        );
    }
}
