// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The repeated names and projections of the indexes of a `CreateTable`
//! request, with a `ProjectionType` sent as null or left out. DynamoDB
//! answered each row in us-east-1 on 2026-12-25, each request twice.

use serde_json::{Value, json};

use super::{IndexList, NullProjectionType, validate_create_table_definition};
use crate::limits::LimitsConfig;
use crate::types::CreateTableInput;

const INVALID: &str = "One or more parameter values were invalid: ";
const KEYS_ONLY_ATTRIBUTES: &str = "ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified";

fn gsi(name: &str, projection: Value) -> Value {
    json!({"IndexName": name, "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
           "Projection": projection})
}

fn lsi(name: &str, projection: Value) -> Value {
    json!({"IndexName": name,
           "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                         {"AttributeName": "l", "KeyType": "RANGE"}],
           "Projection": projection})
}

/// The answer to an on-demand table on `pk` and `sk` with `gsis` and
/// `lsis`. `nulls` are the indexes sent with a null `ProjectionType`, which
/// the request holds as `KEYS_ONLY`, as the handler leaves them.
fn answer(gsis: &[Value], lsis: &[Value], nulls: &[NullProjectionType]) -> String {
    answer_full(gsis, lsis, &[], nulls)
}

fn answer_full(
    gsis: &[Value],
    lsis: &[Value],
    vectors: &[Value],
    nulls: &[NullProjectionType],
) -> String {
    let definitions: Vec<Value> = ["pk", "sk", "g", "l"]
        .iter()
        .map(|n| json!({"AttributeName": n, "AttributeType": "S"}))
        .collect();
    let mut body = json!({
        "TableName": "projection-order",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                      {"AttributeName": "sk", "KeyType": "RANGE"}],
        "AttributeDefinitions": definitions,
    });
    if !gsis.is_empty() {
        body["GlobalSecondaryIndexes"] = Value::from(gsis.to_vec());
    }
    if !lsis.is_empty() {
        body["LocalSecondaryIndexes"] = Value::from(lsis.to_vec());
    }
    if !vectors.is_empty() {
        body["VectorIndexes"] = Value::from(vectors.to_vec());
    }
    let input: CreateTableInput = serde_json::from_value(body).expect("the body reads");
    match validate_create_table_definition(&input, &LimitsConfig::default(), nulls) {
        Ok(()) => "OK".to_owned(),
        Err(e) => e.to_string(),
    }
}

#[test]
fn lsis_then_gsis_each_name_then_projection() {
    let stand_in = json!({"ProjectionType": "KEYS_ONLY"});
    let all = json!({"ProjectionType": "ALL"});
    let keys_attrs = json!({"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["x"]});
    let at = |list, position| NullProjectionType { list, position };
    let gsi0 = at(IndexList::Global, 0);
    let gsi1 = at(IndexList::Global, 1);
    let lsi0 = at(IndexList::Local, 0);
    let unknown = format!("{INVALID}Unknown ProjectionType: null");
    let keys_only = format!("{INVALID}{KEYS_ONLY_ATTRIBUTES}");
    let duplicate = format!("{INVALID}Duplicate index name: gsi1");
    let rows = [
        (
            vec![gsi("gsi1", stand_in.clone())],
            vec![],
            vec![gsi0],
            unknown.clone(),
        ),
        (
            vec![],
            vec![lsi("lsi1", stand_in.clone())],
            vec![lsi0],
            unknown.clone(),
        ),
        (
            vec![gsi("gsi1", stand_in.clone()), gsi("gsi1", all.clone())],
            vec![],
            vec![gsi0],
            unknown.clone(),
        ),
        (
            vec![gsi("gsi1", keys_attrs.clone()), gsi("gsi1", all.clone())],
            vec![],
            vec![],
            keys_only.clone(),
        ),
        (
            vec![gsi("gsi1", all.clone()), gsi("gsi1", keys_attrs.clone())],
            vec![],
            vec![],
            duplicate.clone(),
        ),
        (
            vec![gsi("gsi1", keys_attrs.clone())],
            vec![lsi("lsi1", stand_in.clone())],
            vec![lsi0],
            unknown.clone(),
        ),
        (
            vec![gsi("gsi1", stand_in.clone())],
            vec![lsi("lsi1", keys_attrs.clone())],
            vec![gsi0],
            keys_only.clone(),
        ),
        (
            vec![gsi("gsi1", all.clone()), gsi("gsi2", stand_in.clone())],
            vec![lsi("lsi1", keys_attrs.clone())],
            vec![gsi1],
            keys_only.clone(),
        ),
        (
            vec![gsi("gsi1", stand_in.clone())],
            vec![lsi("gsi1", all.clone())],
            vec![gsi0],
            duplicate.clone(),
        ),
        (
            vec![gsi("gsi1", all.clone()), gsi("gsi2", stand_in.clone())],
            vec![],
            vec![gsi1],
            unknown.clone(),
        ),
        (
            vec![gsi("gsi1", stand_in)],
            vec![lsi("lsi1", all)],
            vec![],
            "OK".to_owned(),
        ),
    ];
    for (gsis, lsis, nulls, want) in rows {
        let got = answer(&gsis, &lsis, &nulls);
        assert_eq!(got, want, "{gsis:?} {lsis:?} {nulls:?}");
    }
}

fn vector(name: &str, projection: Value) -> Value {
    json!({"IndexName": name, "VectorAttribute": {"AttributeName": "emb"}, "Dimensions": 3,
           "DistanceFunction": "COSINE", "Projection": projection})
}

/// Vector indexes come after the GSIs: a name repeated by a vector index,
/// and a vector index's own null `ProjectionType`, answer after a GSI fault.
#[test]
fn vector_indexes_come_last() {
    let all = json!({"ProjectionType": "ALL"});
    let stand_in = json!({"ProjectionType": "KEYS_ONLY"});
    let include = json!({"ProjectionType": "INCLUDE"});
    let vec0 = NullProjectionType {
        list: IndexList::Vector,
        position: 0,
    };
    let lsi0 = NullProjectionType {
        list: IndexList::Local,
        position: 0,
    };
    let unknown = format!("{INVALID}Unknown ProjectionType: null");
    let duplicate = format!("{INVALID}Duplicate index name: by-emb");
    let rows = [
        (
            vec![gsi("gsi1", all.clone())],
            vec![vector("by-emb", stand_in.clone())],
            vec![vec0],
            unknown.clone(),
        ),
        (
            vec![gsi("by-emb", all.clone())],
            vec![vector("by-emb", all.clone())],
            vec![],
            duplicate.clone(),
        ),
        (
            vec![gsi("gsi1", all.clone())],
            vec![vector("by-emb", all.clone()), vector("by-emb", all.clone())],
            vec![],
            duplicate.clone(),
        ),
        (
            vec![gsi("by-emb", all.clone())],
            vec![vector("by-emb", stand_in.clone())],
            vec![vec0],
            duplicate,
        ),
        (
            vec![gsi("gsi1", include)],
            vec![vector("by-emb", stand_in.clone())],
            vec![vec0],
            format!("{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified"),
        ),
    ];
    for (gsis, vectors, nulls, want) in rows {
        assert_eq!(
            answer_with_vectors(&gsis, &vectors, &nulls),
            want,
            "{gsis:?} {vectors:?}"
        );
    }
    // The member constraints of a vector index answer before its null
    // ProjectionType.
    let mut zero = vector("by-emb", stand_in.clone());
    zero["Dimensions"] = json!(0);
    let got = answer_with_vectors(
        &[gsi("gsi1", json!({"ProjectionType": "ALL"}))],
        &[zero],
        &[vec0],
    );
    assert!(got.contains("vectorIndexes.1.member.dimensions"), "{got}");
    // An LSI with a null ProjectionType answers before a vector index's.
    let lsis = [lsi("lsi1", stand_in.clone())];
    let got = answer_full(
        &[gsi("gsi1", all)],
        &lsis,
        &[vector("by-emb", stand_in)],
        &[lsi0, vec0],
    );
    assert_eq!(got, unknown);
}

fn answer_with_vectors(gsis: &[Value], vectors: &[Value], nulls: &[NullProjectionType]) -> String {
    answer_full(
        gsis,
        &[lsi("lsi1", json!({"ProjectionType": "ALL"}))],
        vectors,
        nulls,
    )
}

/// Each index in turn, its key definitions, then its name and projection,
/// LSIs first, after the LSI count and range key, and a vector index's
/// member constraints before any null (measured 2026-12-28).
#[test]
fn each_index_answers_its_key_definitions_then_its_projection() {
    let all = json!({"ProjectionType": "ALL"});
    let stand_in = json!({"ProjectionType": "KEYS_ONLY"});
    let at = |list, position| NullProjectionType { list, position };
    let unknown = format!("{INVALID}Unknown ProjectionType: null");
    let undefined = |keys: &str| {
        format!(
            "{INVALID}Some index key attributes are not defined in AttributeDefinitions. \
             Keys: [{keys}], AttributeDefinitions: [sk, pk, l, g]"
        )
    };
    let on = |index: Value, key: &str| {
        let mut index = index;
        let schema = index["KeySchema"].as_array_mut().expect("a key schema");
        let last = schema.len() - 1;
        schema[last]["AttributeName"] = json!(key);
        index
    };
    let rows = [
        (
            vec![
                gsi("gsi1", stand_in.clone()),
                on(gsi("gsi2", all.clone()), "zz"),
            ],
            vec![],
            vec![at(IndexList::Global, 0)],
            unknown.clone(),
        ),
        (
            vec![on(gsi("gsi2", all.clone()), "zz")],
            vec![lsi("lsi1", stand_in.clone())],
            vec![at(IndexList::Local, 0)],
            unknown.clone(),
        ),
        (
            vec![
                on(gsi("gsi1", all.clone()), "zz"),
                gsi("gsi2", stand_in.clone()),
            ],
            vec![],
            vec![at(IndexList::Global, 1)],
            undefined("zz"),
        ),
        (
            vec![gsi("gsi1", stand_in.clone())],
            vec![on(lsi("lsi1", all.clone()), "zz")],
            vec![at(IndexList::Global, 0)],
            undefined("zz, pk"),
        ),
        (
            vec![gsi("gsi1", all.clone())],
            vec![
                lsi("lsi1", stand_in.clone()),
                on(lsi("lsi2", all.clone()), "zz"),
            ],
            vec![at(IndexList::Local, 0)],
            unknown.clone(),
        ),
    ];
    for (gsis, lsis, nulls, want) in rows {
        assert_eq!(answer(&gsis, &lsis, &nulls), want, "{gsis:?} {lsis:?}");
    }

    let dimensions = |n: i64| {
        let mut v = vector("by-emb", all.clone());
        v["Dimensions"] = json!(n);
        v
    };
    let gsi_null = [gsi("gsi1", stand_in.clone())];
    let lsis = [lsi("lsi1", stand_in.clone())];
    let got = answer_full(
        &[gsi("gsi1", all.clone())],
        &lsis,
        &[dimensions(0)],
        &[at(IndexList::Local, 0)],
    );
    assert!(got.contains("vectorIndexes.1.member.dimensions"), "{got}");
    let got = answer_full(
        &gsi_null,
        &[lsi("lsi1", all.clone())],
        &[dimensions(0)],
        &[at(IndexList::Global, 0)],
    );
    assert!(got.contains("vectorIndexes.1.member.dimensions"), "{got}");
    let got = answer_full(
        &gsi_null,
        &[lsi("lsi1", all.clone())],
        &[dimensions(100_000)],
        &[at(IndexList::Global, 0)],
    );
    assert_eq!(got, unknown);
    let mut own = dimensions(100_000);
    own["Projection"] = stand_in.clone();
    let got = answer_full(
        &[gsi("gsi1", all.clone())],
        &[lsi("lsi1", all.clone())],
        &[own],
        &[at(IndexList::Vector, 0)],
    );
    assert!(got.contains("between 1 and 4096"), "{got}");
}

/// An LSI with a null ProjectionType beside an empty GSI list answers the
/// null (measured 2026-12-28).
#[test]
fn an_lsi_null_beside_an_empty_gsi_list_answers_the_null() {
    let mut body = json!({
        "TableName": "projection-order",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                      {"AttributeName": "sk", "KeyType": "RANGE"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"},
                                 {"AttributeName": "sk", "AttributeType": "S"},
                                 {"AttributeName": "l", "AttributeType": "S"}],
        "GlobalSecondaryIndexes": [],
    });
    body["LocalSecondaryIndexes"] = json!([lsi("lsi1", json!({"ProjectionType": "KEYS_ONLY"}))]);
    let input: CreateTableInput = serde_json::from_value(body).expect("the body reads");
    let nulls = [NullProjectionType {
        list: IndexList::Local,
        position: 0,
    }];
    let got = validate_create_table_definition(&input, &LimitsConfig::default(), &nulls);
    assert_eq!(
        got.map_err(|e| e.to_string()),
        Err(format!("{INVALID}Unknown ProjectionType: null"))
    );
    let got = validate_create_table_definition(&input, &LimitsConfig::default(), &[]);
    assert!(got.is_err_and(|e| {
        e.to_string()
            .contains("List of GlobalSecondaryIndexes is empty")
    }));
}
