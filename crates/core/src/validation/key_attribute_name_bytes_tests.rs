// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The UTF-8 byte bound of a `CreateTable` key attribute name and its place
//! in [`validate_create_table_definition`], with `DynamoDB`'s answers
//! measured in us-east-1 on 2026-12-16, each request twice. Rows whose
//! earlier answer has the service's text are also in
//! `tests/test_key_attribute_name_bytes.py`; the rows here also cover earlier
//! checks whose ExtendDB text differs from the service's, where only the
//! order is pinned.

use serde_json::{Value, json};

use super::KEY_ATTRIBUTE_NAME_TOO_LONG;
use crate::error::DynamoDbError;
use crate::limits::LimitsConfig;
use crate::validation::{
    validate_create_table, validate_create_table_definition, validate_recorded_table,
};

const BYTES: Option<&str> = Some(KEY_ATTRIBUTE_NAME_TOO_LONG);

#[path = "key_attribute_name_bytes_vector_tests.rs"]
mod vector_checks;
const INCLUDE_NONE: &str = "One or more parameter values were invalid: ProjectionType is INCLUDE, but NonKeyAttributes is not specified";

/// 128 U+00E9: 128 characters, 256 UTF-8 bytes.
fn e128() -> String {
    "\u{e9}".repeat(128)
}

fn hash(name: &str) -> Value {
    json!({ "AttributeName": name, "KeyType": "HASH" })
}

fn range(name: &str) -> Value {
    json!({ "AttributeName": name, "KeyType": "RANGE" })
}

fn defs(names: &[&str]) -> Value {
    names
        .iter()
        .map(|n| json!({ "AttributeName": n, "AttributeType": "S" }))
        .collect()
}

fn index(name: &str, keys: Value) -> Value {
    json!({ "IndexName": name, "KeySchema": keys, "Projection": { "ProjectionType": "ALL" } })
}

fn include_none(name: &str, keys: Value) -> Value {
    json!({ "IndexName": name, "KeySchema": keys, "Projection": { "ProjectionType": "INCLUDE" } })
}

fn vector(schema: Value) -> Value {
    json!({
        "IndexName": "vi1",
        "VectorAttribute": { "AttributeName": "v" },
        "Dimensions": 4,
        "DistanceFunction": "COSINE",
        "Projection": { "ProjectionType": "ALL" },
        "SearchSchema": schema,
    })
}

fn search(name: &str, kind: &str) -> Value {
    json!({ "AttributeName": name, "SearchSchemaElementType": kind })
}

fn table(keys: Value, names: &[&str], extra: Value) -> Value {
    let mut body = json!({
        "TableName": "t2270",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": keys,
        "AttributeDefinitions": defs(names),
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

fn answer(body: Value) -> Option<String> {
    let input = serde_json::from_value(body).unwrap();
    match validate_create_table_definition(&input, &LimitsConfig::default()) {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("{other:?}"),
    }
}

/// The bound is 255 UTF-8 bytes, whatever the character count.
#[test]
fn the_bound_is_counted_in_utf8_bytes() {
    let refused = [
        e128(),
        "\u{1F600}".repeat(64),
        "\u{1F600}".repeat(128),
        "\u{20ac}".repeat(86),
        format!("{}\u{e9}", "a".repeat(254)),
        "\u{e9}".repeat(200),
    ];
    for name in &refused {
        let body = table(json!([hash(name)]), &[name], json!({}));
        assert_eq!(answer(body).as_deref(), BYTES, "{} bytes", name.len());
    }
    let b255 = format!("{}a", "\u{e9}".repeat(127));
    for name in [b255.as_str(), &"k".repeat(255)] {
        assert_eq!(name.len(), 255);
        assert_eq!(answer(table(json!([hash(name)]), &[name], json!({}))), None);
    }
}

/// The table's sort key, a GSI key, an LSI sort key and a search schema
/// element of either type are held to the bound. A definition alone is not.
#[test]
fn each_key_schema_and_search_schema_is_held_to_the_bound() {
    let e = e128();
    let rows = [
        table(json!([hash("pk"), range(&e)]), &["pk", &e], json!({})),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash("g"), range(&e)]))] }),
        ),
        table(
            json!([hash("pk"), range("sk")]),
            &["pk", "sk", &e],
            json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "VectorIndexes": [vector(json!([search(&e, "HASH")]))] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "VectorIndexes": [vector(json!([search(&e, "INLINE_FILTER")]))] }),
        ),
    ];
    for (n, body) in rows.into_iter().enumerate() {
        assert_eq!(answer(body).as_deref(), BYTES, "row {n}");
    }
    let alone = table(json!([hash("pk"), range("sk")]), &["pk", "sk"], json!({}));
    assert_eq!(answer(alone), None);
}

/// Checks the service makes first, with ExtendDB's text, which for some
/// rows differs from the service's.
#[test]
fn the_earlier_checks_answer_first() {
    let e = e128();
    let dims0 = || {
        let mut v = vector(json!([search("t", "HASH")]));
        v["Dimensions"] = json!(0);
        v
    };
    let keys_e_u = format!("Keys: [{e}, u], AttributeDefinitions: [{e}, x]");
    let rows: Vec<(Value, &str)> = vec![
        // A vector index member constraint, beside a long table, GSI or LSI
        // key.
        (
            table(
                json!([hash(&e)]),
                &[&e, "t"],
                json!({ "VectorIndexes": [dims0()] }),
            ),
            "vectorIndexes.1.member.dimensions",
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e, "t"],
                json!({
                    "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                    "VectorIndexes": [dims0()],
                }),
            ),
            "vectorIndexes.1.member.dimensions",
        ),
        (
            table(
                json!([hash("pk"), range("sk")]),
                &["pk", "sk", &e, "t"],
                json!({
                    "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                    "VectorIndexes": [dims0()],
                }),
            ),
            "vectorIndexes.1.member.dimensions",
        ),
        // A repeated definition, before the key schema shape.
        (
            table(json!([range(&e)]), &[&e, &e], json!({})),
            "Attribute Name is duplicated: ",
        ),
        (
            table(json!([hash(&e), range("pk")]), &[&e, "pk", "pk"], json!({})),
            "Attribute Name is duplicated: pk",
        ),
        // The member constraints on the length of the table and GSI key
        // schemas, before a repeated definition.
        (
            table(
                json!([hash(&e), range("sk"), range("x")]),
                &[&e, &e, "sk", "x"],
                json!({}),
            ),
            "Member must have length less than or equal to 2",
        ),
        (
            table(json!([]), &[&e, &e], json!({})),
            "Too many KeySchema attributes defined for table",
        ),
        (
            table(
                json!([hash(&e)]),
                &[&e, &e],
                json!({ "GlobalSecondaryIndexes": [index("gs1", json!([]))] }),
            ),
            "No defined key schema for index: gs1",
        ),
        // An earlier index's projection, in an on-demand table.
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({ "GlobalSecondaryIndexes": [
                    include_none("gs1", json!([hash("g")])),
                    index("gs2", json!([hash(&e)])),
                ] }),
            ),
            INCLUDE_NONE,
        ),
        (
            table(
                json!([hash("pk"), range("sk")]),
                &["pk", "sk", "l", &e],
                json!({
                    "LocalSecondaryIndexes": [include_none("ls1", json!([hash("pk"), range("l")]))],
                    "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                }),
            ),
            INCLUDE_NONE,
        ),
        (
            table(
                json!([hash("pk"), range("sk")]),
                &["pk", "sk", "l", &e],
                json!({ "LocalSecondaryIndexes": [
                    include_none("ls1", json!([hash("pk"), range("l")])),
                    index("ls2", json!([hash("pk"), range(&e)])),
                ] }),
            ),
            INCLUDE_NONE,
        ),
        // An LSI whose first element is a sort key, or with three elements.
        (
            table(
                json!([hash("pk"), range("sk")]),
                &["pk", "sk", &e],
                json!({ "LocalSecondaryIndexes": [index("ls1", json!([range(&e), hash("pk")]))] }),
            ),
            "The first KeySchemaElement is not a HASH",
        ),
        (
            table(
                json!([hash("pk"), range("sk")]),
                &["pk", "sk", &e, "l"],
                json!({ "LocalSecondaryIndexes": [
                    index("ls1", json!([hash("pk"), range(&e), range("l")])),
                ] }),
            ),
            "Too many KeySchema attributes for index: ls1",
        ),
        // An empty GSI key schema beside a long table key.
        (
            table(
                json!([hash(&e)]),
                &[&e],
                json!({ "GlobalSecondaryIndexes": [index("gs1", json!([]))] }),
            ),
            "No defined key schema for index: gs1",
        ),
        // A table key with no definition; more definitions than key names.
        (
            table(json!([hash(&e), range("u")]), &[&e, "x"], json!({})),
            &keys_e_u,
        ),
        (
            table(json!([hash(&e)]), &[&e, "x"], json!({})),
            "Number of attributes in KeySchema does not exactly match",
        ),
        // A search schema attribute with no definition.
        (
            table(
                json!([hash("pk")]),
                &["pk"],
                json!({ "VectorIndexes": [vector(json!([search(&e, "HASH")]))] }),
            ),
            "One element in SearchSchema is not defined",
        ),
        // A table key schema that names one long attribute as HASH and
        // RANGE, before that name defined twice.
        (
            table(json!([hash(&e), range(&e)]), &[&e, &e], json!({})),
            "Both the Hash Key and the Range Key element in the KeySchema have the same name",
        ),
        // An empty LSI key schema, before a long name defined twice.
        (
            table(
                json!([hash("pk"), range(&e)]),
                &["pk", &e, &e],
                json!({ "LocalSecondaryIndexes": [index("ls1", json!([]))] }),
            ),
            "No defined key schema for index: ls1",
        ),
        // Without a long name, the bound leaves the order alone: ExtendDB
        // answers a name defined twice ahead of an empty GSI key schema. The
        // service answers the empty key schema first (`Value '[]' at
        // 'globalSecondaryIndexes.1.member.keySchema'`, measured 2026-12-20,
        // four times). This row pins the current ExtendDB answer.
        (
            table(
                json!([hash("pk")]),
                &["pk", "pk"],
                json!({ "GlobalSecondaryIndexes": [index("gs1", json!([]))] }),
            ),
            "Attribute Name is duplicated: pk",
        ),
        // An empty GSI key schema, before the turn of a long LSI or GSI key.
        (
            table(
                json!([hash("pk"), range("sk")]),
                &["pk", "sk", &e],
                json!({
                    "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                    "GlobalSecondaryIndexes": [index("gsi1", json!([]))],
                }),
            ),
            "No defined key schema for index: gsi1",
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "GlobalSecondaryIndexes": [
                    index("gs1", json!([hash(&e)])),
                    index("gs2", json!([])),
                ] }),
            ),
            "No defined key schema for index: gs2",
        ),
    ];
    for (n, (body, wanted)) in rows.into_iter().enumerate() {
        let got = answer(body).unwrap_or_default();
        assert!(got.contains(wanted), "row {n}: {got}");
    }
}

/// Faults the service reports after the bound.
#[test]
fn the_bound_answers_before_later_faults() {
    let e = e128();
    let rows = [
        // A vector attribute in `AttributeDefinitions`, and a definition no
        // key names, beside a vector index.
        table(
            json!([hash(&e)]),
            &[&e, "v"],
            json!({ "VectorIndexes": [vector(json!([search("t", "HASH")]))] }),
        ),
        table(
            json!([hash(&e)]),
            &[&e, "t", "x"],
            json!({ "VectorIndexes": [vector(json!([search("t", "HASH")]))] }),
        ),
        // The same two beside a long GSI key or search schema name.
        table(
            json!([hash("pk")]),
            &["pk", &e, "v"],
            json!({
                "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                "VectorIndexes": [vector(json!([search("pk", "HASH")]))],
            }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e, "v"],
            json!({ "VectorIndexes": [vector(json!([search(&e, "HASH")]))] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e, "x"],
            json!({ "VectorIndexes": [vector(json!([search(&e, "HASH")]))] }),
        ),
        // A long table key, before the index checks other than a member
        // constraint.
        table(
            json!([hash(&e), range("sk")]),
            &[&e, "sk"],
            json!({ "LocalSecondaryIndexes": [] }),
        ),
        table(
            json!([hash(&e)]),
            &[&e, "u"],
            json!({ "GlobalSecondaryIndexes": [index("gs1", json!([range("u")]))] }),
        ),
        table(
            json!([hash(&e), range("sk")]),
            &[&e, "sk", "u"],
            json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash("u"), range("sk")]))] }),
        ),
        {
            let mut body = table(
                json!([hash(&e)]),
                &[&e, "g"],
                json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash("g")]))] }),
            );
            body["BillingMode"] = json!("PROVISIONED");
            body["ProvisionedThroughput"] =
                json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
            body
        },
        // A definition no key uses, beside an index list, even an empty one.
        table(
            json!([hash(&e)]),
            &[&e, "x"],
            json!({ "GlobalSecondaryIndexes": [] }),
        ),
        table(
            json!([hash(&e), range("sk")]),
            &[&e, "sk", "u", "x"],
            json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash("u"), range("sk")]))] }),
        ),
        // A GSI key with no definition, with as many definitions as keys.
        table(
            json!([hash(&e)]),
            &[&e, "x"],
            json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash("u")]))] }),
        ),
        // Six LSIs beside a long table key; an LSI projection after its own
        // long name is checked later on the service, and here the LSI names
        // come after every projection, so this row has no projection fault.
        table(
            json!([hash(&e), range("sk")]),
            &[&e, "sk"],
            json!({ "LocalSecondaryIndexes": (0..6)
                .map(|n| index(&format!("ls{n}"), json!([hash(&e), range("sk")])))
                .collect::<Vec<_>>() }),
        ),
        // A stream without a view type.
        table(
            json!([hash(&e)]),
            &[&e],
            json!({ "StreamSpecification": { "StreamEnabled": true } }),
        ),
        // A search schema name beside a PROVISIONED table.
        {
            let mut body = table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "VectorIndexes": [vector(json!([search(&e, "HASH")]))] }),
            );
            body["BillingMode"] = json!("PROVISIONED");
            body["ProvisionedThroughput"] =
                json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
            body
        },
    ];
    for (n, body) in rows.into_iter().enumerate() {
        assert_eq!(answer(body).as_deref(), BYTES, "row {n}");
    }
}

fn provisioned(mut body: Value) -> Value {
    body["BillingMode"] = json!("PROVISIONED");
    body["ProvisionedThroughput"] = json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
    body
}

fn with_throughput(mut index: Value) -> Value {
    index["ProvisionedThroughput"] = json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
    index
}

/// An index projecting 20 non-key attributes, `a<tag>_0` to `a<tag>_19`.
fn include_20(name: &str, keys: Value, tag: usize) -> Value {
    let names: Vec<String> = (0..20).map(|j| format!("a{tag}_{j}")).collect();
    json!({
        "IndexName": name,
        "KeySchema": keys,
        "Projection": { "ProjectionType": "INCLUDE", "NonKeyAttributes": names },
    })
}

fn named_vector(name: &str, attribute: &str, schema: Value, projection: Value) -> Value {
    let mut index = vector(schema);
    index["IndexName"] = json!(name);
    index["VectorAttribute"] = json!({ "AttributeName": attribute });
    index["Projection"] = projection;
    index
}

/// With the table's names within the bound, the service checks the local
/// secondary indexes, then the global ones, then the vector indexes, each in
/// turn, and answers the bound in the turn of the first index that names an
/// attribute over it: after the faults of the indexes before it and that
/// index's own key schema, key definitions and throughput, and before that
/// index's projection, a hash key of a local secondary index alone or that
/// differs from the table's, and any fault of a later index.
#[test]
fn the_bound_answers_in_the_turn_of_its_index() {
    let e = e128();
    let pk_sk = || json!([hash("pk"), range("sk")]);
    let rows = [
        // gsi1_e_gsi2_incl_none: a later GSI's projection.
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({ "GlobalSecondaryIndexes": [
                index("gs1", json!([hash(&e)])),
                include_none("gs2", json!([hash("g")])),
            ] }),
        ),
        // gsi_e_incl_none_same: the projection of the same GSI.
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": [include_none("gs1", json!([hash(&e)]))] }),
        ),
        // b_c8: the projection of the same LSI.
        table(
            pk_sk(),
            &["pk", "sk", &e],
            json!({ "LocalSecondaryIndexes": [include_none("ls1", json!([hash("pk"), range(&e)]))] }),
        ),
        // b_c19 and gsi_incl_none_lsi_e: a GSI's projection after a long LSI
        // key, whatever the order of the two lists in the request.
        table(
            pk_sk(),
            &["pk", "sk", "g", &e],
            json!({
                "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                "GlobalSecondaryIndexes": [include_none("gs1", json!([hash("g")]))],
            }),
        ),
        table(
            pk_sk(),
            &["pk", "sk", "g", &e],
            json!({
                "GlobalSecondaryIndexes": [include_none("gs1", json!([hash("g")]))],
                "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
            }),
        ),
        // lsi_hash_only_e: an LSI of one hash key that differs from the
        // table's.
        table(
            pk_sk(),
            &["pk", "sk", &e],
            json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash(&e)]))] }),
        ),
        // prov_gsi1_e_gsi2_no_tp: a later GSI without throughput.
        provisioned(table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({ "GlobalSecondaryIndexes": [
                with_throughput(index("gs1", json!([hash(&e)]))),
                index("gs2", json!([hash("g")])),
            ] }),
        )),
        // prov_gsi_no_tp_e_lsi: a GSI without throughput after a long LSI key.
        provisioned(table(
            pk_sk(),
            &["pk", "sk", "g", &e],
            json!({
                "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                "GlobalSecondaryIndexes": [index("gs1", json!([hash("g")]))],
            }),
        )),
        // v_schema_undeclared_e_gsi: a vector index search schema name with
        // no definition after a long GSI key.
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({
                "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                "VectorIndexes": [vector(json!([search("t", "HASH")]))],
            }),
        ),
        // h_ss_e_vi2_bad_proj: a later vector index's projection.
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "VectorIndexes": [
                vector(json!([search(&e, "HASH")])),
                named_vector("vi2", "w", Value::Null, json!({ "ProjectionType": "INCLUDE" })),
            ] }),
        ),
        // ss_e_vproj_incl_none: the projection of the same vector index.
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "VectorIndexes": [named_vector(
                "vi1",
                "v",
                json!([search(&e, "HASH")]),
                json!({ "ProjectionType": "INCLUDE" }),
            )] }),
        ),
        // A later LSI's hash key, a later GSI's key schema and key
        // definitions, a repeated GSI name and the count of GSIs.
        table(
            pk_sk(),
            &["pk", "sk", "u", &e],
            json!({ "LocalSecondaryIndexes": [
                index("ls1", json!([hash("pk"), range(&e)])),
                index("ls2", json!([hash("u"), range("sk")])),
            ] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", "u", &e],
            json!({ "GlobalSecondaryIndexes": [
                index("gs1", json!([hash(&e)])),
                index("gs2", json!([range("u")])),
            ] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": [
                index("gs1", json!([hash(&e)])),
                index("gs2", json!([hash("u")])),
            ] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": [
                index("gs1", json!([hash("pk")])),
                index("gs1", json!([hash(&e)])),
            ] }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({ "GlobalSecondaryIndexes": (0..21)
                .map(|n| index(&format!("gs{n}"), json!([hash(&e)])))
                .collect::<Vec<_>>() }),
        ),
        // The stream and a GSI's warm throughput.
        table(
            json!([hash("pk")]),
            &["pk", &e],
            json!({
                "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                "StreamSpecification": { "StreamEnabled": true },
            }),
        ),
        {
            let mut gsi = index("gs1", json!([hash(&e)]));
            gsi["WarmThroughput"] = json!({ "ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1 });
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "GlobalSecondaryIndexes": [gsi] }),
            )
        },
        // The count of GSIs after a long search schema name.
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({
                "GlobalSecondaryIndexes": (0..21)
                    .map(|n| index(&format!("gs{n}"), json!([hash("g")])))
                    .collect::<Vec<_>>(),
                "VectorIndexes": [vector(json!([search(&e, "HASH")]))],
            }),
        ),
        // The count of projected attributes in all indexes: six GSIs of 20
        // then a long seventh, five LSIs of 20 (one long) and a GSI of 20,
        // five LSIs of 20 and a long GSI of 20, six GSIs of 20 and a long
        // search schema name.
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({ "GlobalSecondaryIndexes": (0..6)
                .map(|n| include_20(&format!("gs{n}"), json!([hash("g")]), n))
                .chain([index("gs6", json!([hash(&e)]))])
                .collect::<Vec<_>>() }),
        ),
        table(
            pk_sk(),
            &["pk", "sk", "g", &e, "l1", "l2", "l3", "l4"],
            json!({
                "LocalSecondaryIndexes": ([include_20("ls0", json!([hash("pk"), range(&e)]), 0)]
                    .into_iter()
                    .chain((1..5).map(|n| {
                        include_20(&format!("ls{n}"), json!([hash("pk"), range(&format!("l{n}"))]), n)
                    }))
                    .collect::<Vec<_>>()),
                "GlobalSecondaryIndexes": [include_20("gs1", json!([hash("g")]), 9)],
            }),
        ),
        table(
            pk_sk(),
            &["pk", "sk", &e, "l0", "l1", "l2", "l3", "l4"],
            json!({
                "LocalSecondaryIndexes": (0..5)
                    .map(|n| include_20(&format!("ls{n}"), json!([hash("pk"), range(&format!("l{n}"))]), n))
                    .collect::<Vec<_>>(),
                "GlobalSecondaryIndexes": [include_20("gs1", json!([hash(&e)]), 9)],
            }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({
                "GlobalSecondaryIndexes": (0..6)
                    .map(|n| include_20(&format!("gs{n}"), json!([hash("g")]), n))
                    .collect::<Vec<_>>(),
                "VectorIndexes": [vector(json!([search(&e, "HASH")]))],
            }),
        ),
        // An LSI whose long hash key differs from the table's and whose range
        // key is the table's hash key, alone and before a long GSI key; a
        // later LSI of that shape.
        table(
            pk_sk(),
            &["pk", "sk", &e],
            json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash(&e), range("pk")]))] }),
        ),
        table(
            pk_sk(),
            &["pk", "sk", &e, "g"],
            json!({
                "LocalSecondaryIndexes": [index("ls1", json!([hash(&e), range("pk")]))],
                "GlobalSecondaryIndexes": [index("gs1", json!([hash(&format!("{e}x"))]))],
            }),
        ),
        table(
            pk_sk(),
            &["pk", "sk", "x", &e],
            json!({ "LocalSecondaryIndexes": [
                index("ls1", json!([hash("pk"), range(&e)])),
                index("ls2", json!([hash("x"), range("pk")])),
            ] }),
        ),
        // A vector index named like an LSI, a GSI or an earlier vector index.
        table(
            pk_sk(),
            &["pk", "sk", "l", &e],
            json!({
                "LocalSecondaryIndexes": [index("idx", json!([hash("pk"), range("l")]))],
                "VectorIndexes": [named_vector("idx", "v", json!([search(&e, "HASH")]), json!({ "ProjectionType": "ALL" }))],
            }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", "g", &e],
            json!({
                "GlobalSecondaryIndexes": [index("idx", json!([hash("g")]))],
                "VectorIndexes": [named_vector("idx", "v", json!([search(&e, "HASH")]), json!({ "ProjectionType": "ALL" }))],
            }),
        ),
        table(
            json!([hash("pk")]),
            &["pk", "t", &e],
            json!({ "VectorIndexes": [
                vector(json!([search("t", "HASH")])),
                named_vector("vi1", "w", json!([search(&e, "HASH")]), json!({ "ProjectionType": "ALL" })),
            ] }),
        ),
        // The LSIs before the GSIs: a long LSI key before a GSI whose long key
        // has no definition. The vector indexes left out at an LSI's turn: a
        // long LSI key before a search schema name with no definition.
        table(
            pk_sk(),
            &["pk", "sk", &e],
            json!({
                "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                "GlobalSecondaryIndexes": [index("gs1", json!([hash(&format!("{e}x"))]))],
            }),
        ),
        table(
            pk_sk(),
            &["pk", "sk", &e],
            json!({
                "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))],
                "VectorIndexes": [vector(json!([search("t", "HASH")]))],
            }),
        ),
    ];
    let failed: Vec<usize> = rows
        .into_iter()
        .enumerate()
        .filter(|(_, body)| answer(body.clone()).as_deref() != BYTES)
        .map(|(n, _)| n)
        .collect();
    assert!(failed.is_empty(), "rows {failed:?}");
}

/// The checks the service makes before the turn of the index that names a
/// long attribute, or within that turn before the bound.
#[test]
fn the_turn_of_its_index_follows_the_earlier_faults() {
    let e = e128();
    let pk_sk = || json!([hash("pk"), range("sk")]);
    let rows = [
        // The count of LSIs, before any index.
        (
            table(
                pk_sk(),
                &["pk", "sk", &e],
                json!({ "LocalSecondaryIndexes": (0..6)
                    .map(|n| index(&format!("ls{n}"), json!([hash("pk"), range(&e)])))
                    .collect::<Vec<_>>() }),
            ),
            "LocalSecondaryIndexes count exceeds limit of 5",
        ),
        // An LSI on a table without a sort key.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range(&e)]))] }),
            ),
            "range key",
        ),
        // An empty LSI list before a long GSI key.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({
                    "LocalSecondaryIndexes": [],
                    "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                }),
            ),
            "LocalSecondaryIndexes",
        ),
        // An earlier GSI without throughput, and the GSI's own.
        (
            provisioned(table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({ "GlobalSecondaryIndexes": [
                    index("gs1", json!([hash("g")])),
                    with_throughput(index("gs2", json!([hash(&e)]))),
                ] }),
            )),
            "ProvisionedThroughput is not specified for index: gs1",
        ),
        (
            provisioned(table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))] }),
            )),
            "ProvisionedThroughput is not specified for index: gs1",
        ),
        // The GSI's own key with no definition, and an earlier LSI's.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e), range("u")]))] }),
            ),
            "Some index key attributes are not defined",
        ),
        (
            table(
                pk_sk(),
                &["pk", "sk", &e],
                json!({
                    "LocalSecondaryIndexes": [index("ls1", json!([hash("pk"), range("u")]))],
                    "GlobalSecondaryIndexes": [index("gs1", json!([hash(&e)]))],
                }),
            ),
            "Some index key attributes are not defined",
        ),
        // An LSI's own long key with no definition, beside a hash key that
        // differs from the table's.
        (
            table(
                pk_sk(),
                &["pk", "sk"],
                json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash(&e)]))] }),
            ),
            "Some index key attributes are not defined",
        ),
        (
            table(
                pk_sk(),
                &["pk", "sk", &e],
                json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash(&e), range("u")]))] }),
            ),
            "Some index key attributes are not defined",
        ),
        // A repeated GSI name before a long search schema name.
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({
                    "GlobalSecondaryIndexes": [
                        index("gs1", json!([hash("g")])),
                        index("gs1", json!([hash("g")])),
                    ],
                    "VectorIndexes": [vector(json!([search(&e, "HASH")]))],
                }),
            ),
            "Duplicate index name: gs1",
        ),
        // An earlier vector index's projection.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({ "VectorIndexes": [
                    named_vector("vi0", "w", Value::Null, json!({ "ProjectionType": "INCLUDE" })),
                    vector(json!([search(&e, "HASH")])),
                ] }),
            ),
            INCLUDE_NONE,
        ),
        // An LSI's long hash key with no definition, whose range key is the
        // table's hash key.
        (
            table(
                pk_sk(),
                &["pk", "sk"],
                json!({ "LocalSecondaryIndexes": [index("ls1", json!([hash(&e), range("pk")]))] }),
            ),
            "Some index key attributes are not defined",
        ),
        // A GSI named like an LSI before a long search schema name.
        (
            table(
                pk_sk(),
                &["pk", "sk", "l", "g", &e],
                json!({
                    "LocalSecondaryIndexes": [index("dup", json!([hash("pk"), range("l")]))],
                    "GlobalSecondaryIndexes": [index("dup", json!([hash("g")]))],
                    "VectorIndexes": [vector(json!([search(&e, "HASH")]))],
                }),
            ),
            "Duplicate index name: dup",
        ),
    ];
    let failed: Vec<usize> = rows
        .into_iter()
        .enumerate()
        .filter(|(_, (body, expected))| {
            !answer(body.clone())
                .is_some_and(|m| m.contains(expected) && m != KEY_ATTRIBUTE_NAME_TOO_LONG)
        })
        .map(|(n, _)| n)
        .collect();
    assert!(failed.is_empty(), "rows {failed:?}");
}

fn keys_only_with(mut index: Value) -> Value {
    index["Projection"] = json!({ "ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["z"] });
    index
}

fn vi(name: &str, attribute: &str, schema: Value) -> Value {
    named_vector(name, attribute, schema, json!({ "ProjectionType": "ALL" }))
}

/// A repeated index name answers in the turn of the index that repeats it:
/// before the bound when that index's turn comes before the turn of the index
/// with the long name, after its own name and before its projection, and
/// after the bound when the repeat is the index with the long name or a later
/// one.
#[test]
fn a_repeated_index_name_answers_in_the_turn_of_the_index_that_repeats_it() {
    let e = e128();
    let pk_sk = || json!([hash("pk"), range("sk")]);
    let lsi = |name: &str, range_key: &str| index(name, json!([hash("pk"), range(range_key)]));
    let gsi = |name: &str, key: &str| index(name, json!([hash(key)]));
    let ss = || json!([search(&e, "HASH")]);
    const DUP: &str = "One or more parameter values were invalid: Duplicate index name: ddd";
    const KEYS_ONLY: &str = "One or more parameter values were invalid: ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified";
    let lsi_names = ["pk", "sk", &e, "l1", "l2", "l3", "g"];
    let rows = [
        // Two LSIs of one name before a long GSI key (HASH, RANGE, on a
        // provisioned table), three LSIs, and before a long LSI key or a long
        // search schema name.
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", "l2")],
                    "GlobalSecondaryIndexes": [gsi("gs1", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", "l2")],
                    "GlobalSecondaryIndexes": [index("gs1", json!([hash("g"), range(&e)]))],
                }),
            ),
            DUP,
        ),
        (
            provisioned(table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", "l2")],
                    "GlobalSecondaryIndexes": [with_throughput(gsi("gs1", &e))],
                }),
            )),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("aaa", "l1"), lsi("ddd", "l2"), lsi("ddd", "l3")],
                    "GlobalSecondaryIndexes": [gsi("gs1", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", "l2"), lsi("ls3", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", "l2")],
                    "VectorIndexes": [vi("vi1", "v", ss())],
                }),
            ),
            DUP,
        ),
        // Two GSIs, or an LSI and a GSI, of one name before a long GSI key.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e, "g"],
                json!({
                    "GlobalSecondaryIndexes": [gsi("ddd", "g"), gsi("ddd", "g"), gsi("gs3", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1")],
                    "GlobalSecondaryIndexes": [gsi("ddd", "g"), gsi("gs2", &e)],
                }),
            ),
            DUP,
        ),
        // A vector index named like an earlier vector index, GSI or LSI, all
        // before a long search schema name.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({
                    "VectorIndexes": [vi("ddd", "v", Value::Null), vi("ddd", "w", Value::Null), vi("vv3", "y", ss())],
                }),
            ),
            DUP,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e, "g"],
                json!({
                    "GlobalSecondaryIndexes": [gsi("ddd", "g")],
                    "VectorIndexes": [vi("ddd", "v", Value::Null), vi("vv2", "w", ss())],
                }),
            ),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1")],
                    "VectorIndexes": [vi("ddd", "v", Value::Null), vi("vv2", "w", ss())],
                }),
            ),
            DUP,
        ),
        // Each earlier index in its turn: its name, then its projection.
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({
                    "GlobalSecondaryIndexes": [gsi("ddd", "g"), gsi("ddd", "g"), keys_only_with(gsi("gg3", "g"))],
                    "VectorIndexes": [vi("vi1", "v", ss())],
                }),
            ),
            DUP,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({
                    "GlobalSecondaryIndexes": [gsi("ddd", "g"), gsi("ddd", "g"), keys_only_with(gsi("gg3", "g")), gsi("gg4", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", "l2")],
                    "GlobalSecondaryIndexes": [include_none("gg1", json!([hash("g")])), gsi("gg2", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({
                    "GlobalSecondaryIndexes": [gsi("ddd", "g"), keys_only_with(gsi("ddd", "g")), gsi("gg4", &e)],
                }),
            ),
            DUP,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({
                    "GlobalSecondaryIndexes": [keys_only_with(gsi("gg0", "g")), gsi("ddd", "g")],
                    "VectorIndexes": [vi("ddd", "v", Value::Null), vi("vv2", "w", ss())],
                }),
            ),
            KEYS_ONLY,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", "g", &e],
                json!({
                    "GlobalSecondaryIndexes": [keys_only_with(gsi("gg0", "g")), gsi("ddd", "g"), gsi("ddd", "g"), gsi("gg4", &e)],
                }),
            ),
            KEYS_ONLY,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [keys_only_with(lsi("ls0", "l1")), lsi("ddd", "l1"), lsi("ddd", "l2"), lsi("ls3", &e)],
                }),
            ),
            KEYS_ONLY,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({
                    "VectorIndexes": [
                        named_vector("vv0", "v", Value::Null, json!({ "ProjectionType": "INCLUDE" })),
                        vi("ddd", "w", Value::Null),
                        vi("ddd", "y", Value::Null),
                        vi("vv3", "x", ss()),
                    ],
                }),
            ),
            INCLUDE_NONE,
        ),
        // The repeat is the index with the long name, or a later index.
        (
            table(
                json!([hash("pk")]),
                &["pk", &e, "g"],
                json!({
                    "GlobalSecondaryIndexes": [gsi("gs1", &e), gsi("ddd", "g"), gsi("ddd", "g")],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1"), lsi("ddd", &e)],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ls1", &e), lsi("ddd", "l1"), lsi("ddd", "l2")],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e, "g"],
                json!({
                    "GlobalSecondaryIndexes": [gsi("ddd", &e), gsi("ddd", "g")],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ls1", &e)],
                    "GlobalSecondaryIndexes": [gsi("ddd", "g"), gsi("ddd", "g")],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                json!([hash("pk")]),
                &["pk", &e],
                json!({
                    "GlobalSecondaryIndexes": [gsi("gs1", &e)],
                    "VectorIndexes": [vi("ddd", "v", Value::Null), vi("ddd", "w", Value::Null)],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ls1", &e)],
                    "GlobalSecondaryIndexes": [gsi("ddd", "g")],
                    "VectorIndexes": [vi("ddd", "v", Value::Null)],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", &e)],
                    "GlobalSecondaryIndexes": [gsi("ddd", "g")],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
        (
            table(
                pk_sk(),
                &lsi_names,
                json!({
                    "LocalSecondaryIndexes": [lsi("ddd", "l1")],
                    "GlobalSecondaryIndexes": [gsi("ddd", &e)],
                }),
            ),
            KEY_ATTRIBUTE_NAME_TOO_LONG,
        ),
    ];
    let failed: Vec<usize> = rows
        .into_iter()
        .enumerate()
        .filter(|(_, (body, expected))| answer(body.clone()).as_deref() != Some(*expected))
        .map(|(n, _)| n)
        .collect();
    assert!(failed.is_empty(), "rows {failed:?}");
}

/// A restore checks the recorded table with [`validate_recorded_table`] and
/// an import with [`validate_create_table`]; neither applies the bound, so a
/// backup of a table that an earlier release created with such a name still
/// restores, and `ImportTable` is unchanged.
#[test]
fn validate_recorded_table_and_validate_create_table_accept_a_long_name() {
    let e = e128();
    let body = table(json!([hash(&e)]), &[&e], json!({}));
    let input = serde_json::from_value(body).unwrap();
    validate_recorded_table(&input, &LimitsConfig::default()).unwrap();
    validate_create_table(&input, &LimitsConfig::default()).unwrap();
}
