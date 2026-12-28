// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The byte bound beside the vector index checks: an empty `VectorIndexes`
//! list, the budget of projected attributes that counts the vector index
//! projections, conflicting dimensions, a defined vector attribute, an
//! unused definition, and each `SearchSchema` element in turn. Each row was
//! sent to `DynamoDB` in us-east-1 on 2026-12-18, twice, and is also in
//! `tests/test_key_attribute_name_bytes.py`.

use serde_json::{Value, json};

use super::{BYTES, answer, e128, hash, index, named_vector, range, search, table, vector};

const UNDEFINED: &str = "One or more parameter values were invalid: One element in SearchSchema is not defined in \
     attribute definitions";

/// A vector index `vi<i>` on `emb<i>` that projects `v<i>_0` to `v<i>_18`.
fn include_19(i: usize, schema: Value) -> Value {
    let names: Vec<String> = (0..19).map(|j| format!("v{i}_{j}")).collect();
    named_vector(
        &format!("vi{i}"),
        &format!("emb{i}"),
        schema,
        json!({ "ProjectionType": "INCLUDE", "NonKeyAttributes": names }),
    )
}

/// A vector index `name` on `v` that projects `ALL`.
fn all(name: &str, schema: Value) -> Value {
    named_vector(name, "v", schema, json!({ "ProjectionType": "ALL" }))
}

fn dims(mut index: Value, dimensions: u32) -> Value {
    index["Dimensions"] = json!(dimensions);
    index
}

fn gsi_two(key: &str) -> Value {
    json!({
        "IndexName": "gs1",
        "KeySchema": [hash(key)],
        "Projection": { "ProjectionType": "INCLUDE", "NonKeyAttributes": ["g0", "g1"] },
    })
}

/// The bound answers before an empty `VectorIndexes` list, and before the
/// count of attribute definitions beside one.
#[test]
fn the_bound_answers_before_an_empty_vector_index_list() {
    let e = e128();
    let empty = || json!({ "VectorIndexes": [] });
    let rows = [
        table(json!([hash(&e)]), &[&e], empty()),
        table(json!([hash(&e)]), &[&e, "spare"], empty()),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))], "VectorIndexes": [] }),
        ),
        table(
            json!([hash("pk"), range("sk")]),
            &["pk", "sk", &e],
            json!({
                "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                "VectorIndexes": [],
            }),
        ),
    ];
    for (n, body) in rows.into_iter().enumerate() {
        assert_eq!(answer(body).as_deref(), BYTES, "row {n}");
    }
    let short = table(
        json!([hash("pk")]),
        &["pk", "g"],
        json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash("g")]))], "VectorIndexes": [] }),
    );
    assert_eq!(
        answer(short).as_deref(),
        Some("One or more parameter values were invalid: List of VectorIndexes is empty")
    );
}

/// The bound answers before the budget of projected attributes when the
/// vector index projections take it over 100, and before conflicting
/// dimensions, a defined vector attribute and an unused definition.
#[test]
fn the_bound_answers_before_the_later_vector_index_checks() {
    let e = e128();
    let ss = || json!([search(&e, "HASH")]);
    let vectors = |first: Value| {
        let mut list = vec![include_19(0, first)];
        list.extend((1..5).map(|i| include_19(i, json!([]))));
        list
    };
    let rows = [
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": [gsi_two(&e)], "VectorIndexes": vectors(json!([])) }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({ "GlobalSecondaryIndexes": [gsi_two("g")], "VectorIndexes": vectors(ss()) }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "VectorIndexes": [all("vi0", ss()), dims(all("vi1", json!([])), 8)] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "VectorIndexes": [all("vi0", json!([])), dims(all("vi1", ss()), 8)] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e, "v"],
            json!({ "VectorIndexes": [vector(ss())] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e, "spare"],
            json!({
                "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                "VectorIndexes": [vector(json!([]))],
            }),
        ),
    ];
    for (n, body) in rows.into_iter().enumerate() {
        assert_eq!(answer(body).as_deref(), BYTES, "row {n}");
    }
    let short = table(
        json!([hash("pk")]),
        &["pk", "g"],
        json!({ "GlobalSecondaryIndexes": [gsi_two("g")], "VectorIndexes": vectors(json!([])) }),
    );
    assert_eq!(
        answer(short).as_deref(),
        Some(
            "One or more parameter values were invalid: Number of projected attributes in all \
             indexes exceeds limit of 100, number of projected attributes:102"
        )
    );
}

/// The `SearchSchema` elements are checked one after the other, each for a
/// definition and then for the bound: an undefined element after a long one
/// answers the bound, and one before it answers first.
#[test]
fn each_search_schema_element_is_checked_in_turn() {
    let e = e128();
    let on = |names: &[&str], schema: Value| {
        table(
            json!([hash("pk")]),
            names,
            json!({ "VectorIndexes": [vector(schema)] }),
        )
    };
    let rows = [
        (
            on(
                &["pk", &e],
                json!([search(&e, "HASH"), search("t", "INLINE_FILTER")]),
            ),
            BYTES,
        ),
        (
            on(
                &["pk", "h", &e],
                json!([
                    search("h", "HASH"),
                    search(&e, "INLINE_FILTER"),
                    search("t", "INLINE_FILTER"),
                ]),
            ),
            BYTES,
        ),
        (
            on(
                &["pk", &e],
                json!([search("t", "HASH"), search(&e, "INLINE_FILTER")]),
            ),
            Some(UNDEFINED),
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "VectorIndexes": [
                    all("vi0", json!([search(&e, "HASH")])),
                    named_vector("vi1", "w", json!([search("t", "HASH")]), json!({ "ProjectionType": "ALL" })),
                ] }),
            ),
            BYTES,
        ),
    ];
    for (n, (body, expected)) in rows.into_iter().enumerate() {
        assert_eq!(answer(body).as_deref(), expected, "row {n}");
    }
}
