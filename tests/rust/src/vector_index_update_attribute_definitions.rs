// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `AttributeDefinitions` sent with an `UpdateTable` that creates a vector index.
//!
//! Measured in us-east-1 on 2026-12-16, each request on two tables, against a
//! table with `AttributeDefinitions` `pk` S, `Price` N, `zone` S and `Country` S,
//! a GSI keyed on `zone`, and a vector index `vix1` whose `SearchSchema` names
//! `Country` and `Price`. The service merges the request's definitions into the
//! table's and keeps the ones a key schema or a search schema names:
//!
//! * definitions the new index's search schema names are added, in the answer
//!   and in every `DescribeTable` after it;
//! * a definition no index names is dropped;
//! * a definition already stored with the same type changes nothing, and a
//!   redeclared table key keeps its stored type.
//! * deleting the index drops the definitions only it named, in the delete
//!   answer and after it.
//!
//! The new index is built from the merged set, so on a table with a sort key
//! it serves every item of a partition even when the request does not
//! redeclare the key (measured the same day: three items under one partition
//! key, a create carrying only `yy` S, and a search returning all three).
//!
//! A GSI created after the vector index keeps the definitions the vector
//! index names, and a write then has `yy` checked against its stored type
//! (measured the same day: a GSI create on `g2` described `Country`, `Price`,
//! `g2`, `pk`, `yy` and `zone`, and a PutItem with `yy` N was refused).
//!
//! While the new index allocates its resources (`CREATING` with
//! `Backfilling` false) a write is not checked against the stored type of
//! `yy` (measured 2026-12-18: a PutItem giving `yy` an N, NULL or SS value
//! and an `UpdateItem` `SET yy = :n` answered 200 in that phase, and the type
//! mismatch once the index reported `Backfilling` true or was ACTIVE).
//!
//! Definitions are compared as sorted lists, so the assertions hold whatever
//! order a description lists them in and a duplicated definition fails them.

use crate::vector_index_search::{
    set_allocation_phase_delay, skip_unless_supported, wait_for_active,
    wait_for_vector_index_active,
};
use crate::vector_index_unsupported::call;
use crate::vector_index_unsupported::table_name;

type Definitions = Vec<(String, String)>;

/// The base table of the measurement, with every index ACTIVE.
async fn create_base_table(name: &str) {
    let body = format!(
        r#"{{
        "TableName": "{name}",
        "AttributeDefinitions": [
            {{"AttributeName": "pk", "AttributeType": "S"}},
            {{"AttributeName": "Price", "AttributeType": "N"}},
            {{"AttributeName": "zone", "AttributeType": "S"}},
            {{"AttributeName": "Country", "AttributeType": "S"}}
        ],
        "KeySchema": [{{"AttributeName": "pk", "KeyType": "HASH"}}],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{{
            "IndexName": "gsi1",
            "KeySchema": [{{"AttributeName": "zone", "KeyType": "HASH"}}],
            "Projection": {{"ProjectionType": "KEYS_ONLY"}}
        }}],
        "VectorIndexes": [{{
            "IndexName": "vix1",
            "VectorAttribute": {{"AttributeName": "emb1"}},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "SearchSchema": [
                {{"AttributeName": "Country", "SearchSchemaElementType": "HASH"}},
                {{"AttributeName": "Price", "SearchSchemaElementType": "INLINE_FILTER"}}
            ],
            "Projection": {{"ProjectionType": "ALL"}}
        }}]
    }}"#
    );
    let (status, text) = call("CreateTable", &body).await;
    assert_eq!(status, 200, "CreateTable failed: {text}");
    wait_for_active(name).await;
    wait_for_vector_index_active(name, "vix1").await;
}

/// Send the `UpdateTable` that creates `vix2` on `emb2` (or `attr`), carrying `defs` and,
/// when given, `search_schema`. Returns the answer's description.
async fn create_vix2(name: &str, defs: &str, search_schema: Option<&str>) -> serde_json::Value {
    create_vix2_with(name, "emb2", defs, search_schema).await
}

async fn create_vix2_on(
    name: &str,
    attr: &str,
    defs: &str,
    search_schema: &str,
) -> serde_json::Value {
    create_vix2_with(name, attr, defs, Some(search_schema)).await
}

async fn create_vix2_with(
    name: &str,
    attr: &str,
    defs: &str,
    search_schema: Option<&str>,
) -> serde_json::Value {
    let schema = search_schema
        .map(|s| format!(r#", "SearchSchema": [{s}]"#))
        .unwrap_or_default();
    let body = format!(
        r#"{{
        "TableName": "{name}",
        "AttributeDefinitions": [{defs}],
        "VectorIndexUpdates": [{{"Create": {{
            "IndexName": "vix2",
            "VectorAttribute": {{"AttributeName": "{attr}"}},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {{"ProjectionType": "ALL"}}{schema}
        }}}}]
    }}"#
    );
    let (status, text) = call("UpdateTable", &body).await;
    assert_eq!(status, 200, "UpdateTable failed: {text}");
    let json: serde_json::Value = serde_json::from_str(&text).expect("answer is JSON");
    json["TableDescription"].clone()
}

async fn describe(name: &str) -> serde_json::Value {
    let (status, text) = call("DescribeTable", &format!(r#"{{"TableName": "{name}"}}"#)).await;
    assert_eq!(status, 200, "DescribeTable failed: {text}");
    let json: serde_json::Value = serde_json::from_str(&text).expect("describe is JSON");
    json["Table"].clone()
}

fn definitions(description: &serde_json::Value) -> Definitions {
    let mut out: Definitions = description["AttributeDefinitions"]
        .as_array()
        .unwrap_or_else(|| panic!("no AttributeDefinitions in {description}"))
        .iter()
        .map(|d| {
            (
                d["AttributeName"].as_str().expect("name").to_owned(),
                d["AttributeType"].as_str().expect("type").to_owned(),
            )
        })
        .collect();
    out.sort();
    out
}

fn set(pairs: &[(&str, &str)]) -> Definitions {
    let mut out: Definitions = pairs
        .iter()
        .map(|(n, t)| ((*n).to_owned(), (*t).to_owned()))
        .collect();
    out.sort();
    out
}

const BASE: &[(&str, &str)] = &[("Country", "S"), ("Price", "N"), ("pk", "S"), ("zone", "S")];

fn base_with(extra: &[(&str, &str)]) -> Definitions {
    let mut all = set(BASE);
    all.extend(set(extra));
    all.sort();
    all
}

/// Assert the answer, the describe right after it, and the describe once
/// `vix2` is ACTIVE all hold `expected`.
async fn assert_definitions_throughout(
    name: &str,
    answer: &serde_json::Value,
    expected: &Definitions,
) {
    assert_eq!(&definitions(answer), expected, "UpdateTable answer");
    assert_eq!(
        &definitions(&describe(name).await),
        expected,
        "DescribeTable right after the UpdateTable"
    );
    wait_for_vector_index_active(name, "vix2").await;
    assert_eq!(
        &definitions(&describe(name).await),
        expected,
        "DescribeTable once vix2 is ACTIVE"
    );
}

/// Definitions the new search schema names are added to the table.
#[tokio::test]
async fn vector_create_adds_the_definitions_its_search_schema_names() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-new");
    create_base_table(&name).await;
    let answer = create_vix2(
        &name,
        r#"{"AttributeName": "yy", "AttributeType": "S"},
           {"AttributeName": "Bb", "AttributeType": "N"}"#,
        Some(
            r#"{"AttributeName": "yy", "SearchSchemaElementType": "HASH"},
               {"AttributeName": "Bb", "SearchSchemaElementType": "INLINE_FILTER"}"#,
        ),
    )
    .await;
    assert_definitions_throughout(&name, &answer, &base_with(&[("yy", "S"), ("Bb", "N")])).await;
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// A definition sent with the create that no index names is dropped, while
/// the one the search schema names is kept.
#[tokio::test]
async fn vector_create_drops_a_definition_no_index_names() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-unused");
    create_base_table(&name).await;
    let answer = create_vix2(
        &name,
        r#"{"AttributeName": "yy", "AttributeType": "S"},
           {"AttributeName": "qq", "AttributeType": "S"}"#,
        Some(r#"{"AttributeName": "yy", "SearchSchemaElementType": "HASH"}"#),
    )
    .await;
    assert_definitions_throughout(&name, &answer, &base_with(&[("yy", "S")])).await;
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// A definition already stored with the same type changes nothing.
#[tokio::test]
async fn vector_create_with_a_stored_definition_changes_nothing() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-same");
    create_base_table(&name).await;
    let answer = create_vix2(
        &name,
        r#"{"AttributeName": "Country", "AttributeType": "S"}"#,
        Some(r#"{"AttributeName": "Country", "SearchSchemaElementType": "HASH"}"#),
    )
    .await;
    assert_definitions_throughout(&name, &answer, &set(BASE)).await;
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// The table key redeclared with another type is accepted and keeps its
/// stored type.
#[tokio::test]
async fn vector_create_keeps_the_stored_type_of_a_redeclared_key() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-key");
    create_base_table(&name).await;
    let answer = create_vix2(
        &name,
        r#"{"AttributeName": "pk", "AttributeType": "N"}"#,
        None,
    )
    .await;
    assert_definitions_throughout(&name, &answer, &set(BASE)).await;
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// Deleting the index drops the definitions only it named.
#[tokio::test]
async fn vector_delete_drops_the_definitions_only_it_named() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-del");
    create_base_table(&name).await;
    create_vix2(
        &name,
        r#"{"AttributeName": "yy", "AttributeType": "S"},
           {"AttributeName": "Bb", "AttributeType": "N"}"#,
        Some(
            r#"{"AttributeName": "yy", "SearchSchemaElementType": "HASH"},
               {"AttributeName": "Bb", "SearchSchemaElementType": "INLINE_FILTER"}"#,
        ),
    )
    .await;
    wait_for_vector_index_active(&name, "vix2").await;
    let body = format!(
        r#"{{"TableName": "{name}", "VectorIndexUpdates": [{{"Delete": {{"IndexName": "vix2"}}}}]}}"#
    );
    let (status, text) = call("UpdateTable", &body).await;
    assert_eq!(status, 200, "UpdateTable Delete failed: {text}");
    let answer: serde_json::Value = serde_json::from_str(&text).expect("answer is JSON");
    assert_eq!(
        definitions(&answer["TableDescription"]),
        set(BASE),
        "UpdateTable Delete answer"
    );
    assert_eq!(
        definitions(&describe(&name).await),
        set(BASE),
        "DescribeTable after the delete"
    );
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

fn vector(values: &[f32]) -> String {
    let parts: Vec<String> = values
        .iter()
        .map(|v| format!(r#"{{"N": "{v}"}}"#))
        .collect();
    format!("[{}]", parts.join(", "))
}

/// A vector index added to a table with a sort key, by a request whose
/// definitions do not name the key, serves every item of a partition.
#[tokio::test]
async fn vector_create_without_the_sort_key_definition_indexes_every_item() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-sk");
    let body = format!(
        r#"{{
        "TableName": "{name}",
        "AttributeDefinitions": [
            {{"AttributeName": "pk", "AttributeType": "S"}},
            {{"AttributeName": "sk", "AttributeType": "N"}}
        ],
        "KeySchema": [
            {{"AttributeName": "pk", "KeyType": "HASH"}},
            {{"AttributeName": "sk", "KeyType": "RANGE"}}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    }}"#
    );
    let (status, text) = call("CreateTable", &body).await;
    assert_eq!(status, 200, "CreateTable failed: {text}");
    wait_for_active(&name).await;
    for (sk, values) in [
        (1, [1.0, 0.0, 0.0]),
        (2, [0.9, 0.1, 0.0]),
        (3, [0.8, 0.2, 0.0]),
    ] {
        let item = format!(
            r#"{{"TableName": "{name}", "Item": {{"pk": {{"S": "a"}}, "sk": {{"N": "{sk}"}},
               "yy": {{"S": "t"}}, "emb": {{"L": {}}}}}}}"#,
            vector(&values)
        );
        let (status, text) = call("PutItem", &item).await;
        assert_eq!(status, 200, "PutItem failed: {text}");
    }
    let answer = create_vix2_on(
        &name,
        "emb",
        r#"{"AttributeName": "yy", "AttributeType": "S"}"#,
        r#"{"AttributeName": "yy", "SearchSchemaElementType": "HASH"}"#,
    )
    .await;
    assert_eq!(
        definitions(&answer),
        set(&[("pk", "S"), ("sk", "N"), ("yy", "S")]),
        "UpdateTable answer"
    );
    wait_for_vector_index_active(&name, "vix2").await;
    let search = format!(
        r#"{{"TableName": "{name}", "IndexName": "vix2", "SearchVector": {}, "TopK": 10,
           "SearchConditionExpression": "yy = :t",
           "ExpressionAttributeValues": {{":t": {{"S": "t"}}}}}}"#,
        vector(&[1.0, 0.0, 0.0])
    );
    let (status, text) = call("SearchVectors", &search).await;
    assert_eq!(status, 200, "SearchVectors failed: {text}");
    let json: serde_json::Value = serde_json::from_str(&text).expect("search is JSON");
    let mut sort_keys: Vec<String> = json["SearchResults"]
        .as_array()
        .unwrap_or_else(|| panic!("no SearchResults in {json}"))
        .iter()
        .map(|hit| hit["Item"]["sk"]["N"].as_str().expect("sk").to_owned())
        .collect();
    sort_keys.sort();
    assert_eq!(sort_keys, ["1", "2", "3"]);
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// Wait until the table's `GlobalSecondaryIndexes` satisfy `done`.
async fn wait_for_gsis(name: &str, done: impl Fn(&[serde_json::Value]) -> bool) {
    for _ in 0..300 {
        let table = describe(name).await;
        let gsis = table["GlobalSecondaryIndexes"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if done(&gsis) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("the GSIs of {name} never reached the awaited state");
}

/// A GSI created after a vector index keeps the definitions the vector index
/// names, a GSI delete with no definitions keeps them too, and a write with
/// another type for one of them is refused.
#[tokio::test]
async fn gsi_create_after_a_vector_create_keeps_its_definitions() {
    if skip_unless_supported().await {
        return;
    }
    let name = table_name("vupd-defs-gsi");
    create_base_table(&name).await;
    let answer = create_vix2(
        &name,
        r#"{"AttributeName": "yy", "AttributeType": "S"}"#,
        Some(r#"{"AttributeName": "yy", "SearchSchemaElementType": "HASH"}"#),
    )
    .await;
    assert_definitions_throughout(&name, &answer, &base_with(&[("yy", "S")])).await;
    let body = format!(
        r#"{{
        "TableName": "{name}",
        "AttributeDefinitions": [{{"AttributeName": "g2", "AttributeType": "S"}}],
        "GlobalSecondaryIndexUpdates": [{{"Create": {{
            "IndexName": "gsi2",
            "KeySchema": [{{"AttributeName": "g2", "KeyType": "HASH"}}],
            "Projection": {{"ProjectionType": "KEYS_ONLY"}}
        }}}}]
    }}"#
    );
    let (status, text) = call("UpdateTable", &body).await;
    assert_eq!(status, 200, "UpdateTable GSI create failed: {text}");
    let answer: serde_json::Value = serde_json::from_str(&text).expect("answer is JSON");
    let expected = base_with(&[("g2", "S"), ("yy", "S")]);
    assert_eq!(
        definitions(&answer["TableDescription"]),
        expected,
        "UpdateTable GSI create answer"
    );
    wait_for_active(&name).await;
    assert_eq!(
        definitions(&describe(&name).await),
        expected,
        "DescribeTable after the GSI create"
    );
    wait_for_gsis(&name, |gsis| {
        gsis.iter()
            .all(|g| g["IndexStatus"].as_str() == Some("ACTIVE"))
    })
    .await;

    // The live step 6: deleting gsi1 (keyed on zone), with no
    // AttributeDefinitions, drops zone and keeps what the vector indexes name.
    let body = format!(
        r#"{{"TableName": "{name}",
           "GlobalSecondaryIndexUpdates": [{{"Delete": {{"IndexName": "gsi1"}}}}]}}"#
    );
    let (status, text) = call("UpdateTable", &body).await;
    assert_eq!(status, 200, "UpdateTable GSI delete failed: {text}");
    let answer: serde_json::Value = serde_json::from_str(&text).expect("answer is JSON");
    let expected = set(&[
        ("Country", "S"),
        ("Price", "N"),
        ("g2", "S"),
        ("pk", "S"),
        ("yy", "S"),
    ]);
    assert_eq!(
        definitions(&answer["TableDescription"]),
        expected,
        "UpdateTable GSI delete answer"
    );
    wait_for_gsis(&name, |gsis| {
        gsis.iter().all(|g| g["IndexName"].as_str() != Some("gsi1"))
    })
    .await;
    assert_eq!(
        definitions(&describe(&name).await),
        expected,
        "DescribeTable once gsi1 is gone"
    );

    let item = format!(
        r#"{{"TableName": "{name}", "Item": {{"pk": {{"S": "bad"}}, "yy": {{"N": "1"}},
           "emb2": {{"L": {}}}}}}}"#,
        vector(&[0.0, 1.0, 0.0])
    );
    let (status, text) = call("PutItem", &item).await;
    assert_eq!(status, 400, "PutItem with yy N: {text}");
    assert!(
        text.contains(
            "One or more parameter values were invalid. Attribute 'yy' type mismatch. \
             Expected: S, Actual: N. IndexName: vix2"
        ),
        "PutItem with yy N: {text}"
    );
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// A write sent while `vix2` allocates its resources is not checked against
/// the stored type of `yy`; once `vix2` backfills, and once it is ACTIVE, it
/// is.
#[tokio::test]
async fn a_write_while_the_index_allocates_is_not_checked_against_its_definitions() {
    if skip_unless_supported().await {
        return;
    }
    // The allocation phase is held open by the test lever, so the writes
    // below land in it rather than racing it. The body runs as a task so a
    // panic in it cannot skip the reset: the lever is global. The backfilling
    // phase lasts at least a second on its own.
    set_allocation_phase_delay(4000).await;
    let outcome = tokio::spawn(write_while_allocating_body()).await;
    set_allocation_phase_delay(0).await;
    if let Err(e) = outcome {
        std::panic::resume_unwind(e.into_panic());
    }
}

async fn write_while_allocating_body() {
    let name = table_name("vupd-defs-alloc");
    let body = format!(
        r#"{{
        "TableName": "{name}",
        "AttributeDefinitions": [{{"AttributeName": "pk", "AttributeType": "S"}}],
        "KeySchema": [{{"AttributeName": "pk", "KeyType": "HASH"}}],
        "BillingMode": "PAY_PER_REQUEST"
    }}"#
    );
    let (status, text) = call("CreateTable", &body).await;
    assert_eq!(status, 200, "CreateTable failed: {text}");
    wait_for_active(&name).await;
    create_vix2(
        &name,
        r#"{"AttributeName": "yy", "AttributeType": "S"},
           {"AttributeName": "qq", "AttributeType": "S"}"#,
        Some(r#"{"AttributeName": "yy", "SearchSchemaElementType": "HASH"}"#),
    )
    .await;
    let emb = vector(&[0.1, 0.2, 0.3]);
    let writes = |tag: &str| {
        let put = |pk: &str, yy: &str| {
            (
                "PutItem",
                format!(
                    r#"{{"TableName": "{name}", "Item": {{"pk": {{"S": "{tag}-{pk}"}},
                       "yy": {yy}, "emb2": {{"L": {emb}}}}}}}"#
                ),
            )
        };
        [
            (put("n", r#"{"N": "1"}"#), "N"),
            (put("null", r#"{"NULL": true}"#), "NULL"),
            (put("ss", r#"{"SS": ["a"]}"#), "SS"),
            (
                (
                    "UpdateItem",
                    format!(
                        r#"{{"TableName": "{name}", "Key": {{"pk": {{"S": "{tag}-u"}}}},
                           "UpdateExpression": "SET yy = :n",
                           "ExpressionAttributeValues": {{":n": {{"N": "1"}}}}}}"#
                    ),
                ),
                "N",
            ),
        ]
    };
    // Only the N writes: the NULL and SS values are not valid partition
    // values, and an item that holds one when the backfill scans it is
    // checked at the unit level instead.
    for ((operation, request), actual) in writes("c").into_iter().filter(|w| w.1 == "N") {
        let (status, text) = call(operation, &request).await;
        assert_eq!(status, 200, "{operation} with yy {actual} while allocating: {text}");
    }
    assert_eq!(
        vix2_phase(&name).await,
        (Some("CREATING".to_owned()), Some(false)),
        "the writes must land in the allocation phase"
    );
    let refused = |phase: &'static str, tag: &'static str| {
        let writes = writes(tag);
        async move {
            for ((operation, request), actual) in writes {
                let (status, text) = call(operation, &request).await;
                assert_eq!(status, 400, "{operation} with yy {actual} {phase}: {text}");
                let expected = format!(
                    "One or more parameter values were invalid. Attribute 'yy' type \
                     mismatch. Expected: S, Actual: {actual}. IndexName: vix2"
                );
                assert!(text.contains(&expected), "{operation} with yy {actual}: {text}");
            }
        }
    };
    let mut phase = vix2_phase(&name).await;
    for _ in 0..600 {
        if phase.1 != Some(false) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        phase = vix2_phase(&name).await;
    }
    assert_eq!(
        phase,
        (Some("CREATING".to_owned()), Some(true)),
        "the next writes must be sent in the backfilling phase"
    );
    refused("while backfilling", "b").await;
    wait_for_vector_index_active(&name, "vix2").await;
    refused("once ACTIVE", "a").await;
    crate::vector_index_search::delete_table_after_builds(&name).await;
}

/// The `IndexStatus` and `Backfilling` of `vix2`.
async fn vix2_phase(name: &str) -> (Option<String>, Option<bool>) {
    let table = describe(name).await;
    let vix2 = table["VectorIndexes"]
        .as_array()
        .and_then(|all| all.iter().find(|v| v["IndexName"] == "vix2").cloned())
        .unwrap_or_else(|| panic!("vix2 is not described: {table}"));
    (
        vix2["IndexStatus"].as_str().map(str::to_owned),
        vix2["Backfilling"].as_bool(),
    )
}
