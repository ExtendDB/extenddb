// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use super::*;
use crate::expression::{parse_condition, parse_projection, parse_update, tokenize};
use crate::types::{
    IndexInfo, IndexType, KeyType, Projection, ProjectionType, SearchSchemaElement,
    VectorIndexKeyInfo,
};

fn schema(names: &[&str]) -> Vec<KeySchemaElement> {
    names
        .iter()
        .zip([KeyType::Hash, KeyType::Range])
        .map(|(name, key_type)| KeySchemaElement {
            attribute_name: (*name).to_owned(),
            key_type,
        })
        .collect()
}

fn index(name: &str, index_type: IndexType, keys: &[&str]) -> IndexInfo {
    IndexInfo {
        index_name: name.to_owned(),
        index_id: name.to_owned(),
        index_type,
        key_schema: schema(keys),
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
    }
}

/// The tables measured on 2026-12-12 and 2026-12-13: `t1` with the indexes
/// `lsi1` (sort key `lsi1sk`), `lsi2` (`lsi2sk`), `gsi1` (`lsi1sk`) and
/// `gsi2` (`lsi1sk`, `lsi2sk`); `t3` with `a-lsi` (sort key `la`), `z-gsi`
/// (`gz`) and `b-gsi` (`gb`), the global ones created in that order; `vec`
/// with `zz-gsi` (`aaa`) and the vector index `aa-vix` (search schema
/// `Country` `HASH`, `Price` `INLINE_FILTER`); `plain` with no index; and,
/// measured on 2026-12-14, `t6` with `z-lsi` (sort key `lz`) and `a-gsi`
/// (`ga`).
fn table(name: &str) -> TableKeyInfo {
    use IndexType::{Gsi, Lsi};
    let (gsis, lsis) = match name {
        "t1" => (
            vec![
                index("gsi1", Gsi, &["lsi1sk"]),
                index("gsi2", Gsi, &["lsi1sk", "lsi2sk"]),
            ],
            vec![
                index("lsi1", Lsi, &["pk", "lsi1sk"]),
                index("lsi2", Lsi, &["pk", "lsi2sk"]),
            ],
        ),
        "t3" => (
            vec![index("z-gsi", Gsi, &["gz"]), index("b-gsi", Gsi, &["gb"])],
            vec![index("a-lsi", Lsi, &["pk", "la"])],
        ),
        "t6" => (
            vec![index("a-gsi", Gsi, &["ga"])],
            vec![index("z-lsi", Lsi, &["pk", "lz"])],
        ),
        "vec" => (vec![index("zz-gsi", Gsi, &["aaa"])], Vec::new()),
        _ => (Vec::new(), Vec::new()),
    };
    let search = |attribute_name: &str, element_type| SearchSchemaElement {
        attribute_name: attribute_name.to_owned(),
        element_type,
    };
    let vector_indexes = (name == "vec")
        .then(|| VectorIndexKeyInfo {
            active: true,
            index_name: "aa-vix".to_owned(),
            dimensions: 4,
            vector_attribute_name: "emb".to_owned(),
            search_schema: vec![
                search("Country", SearchSchemaElementType::Hash),
                search("Price", SearchSchemaElementType::InlineFilter),
            ],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
        })
        .into_iter()
        .collect();
    TableKeyInfo {
        key_schema: schema(&["pk", "sk"]),
        base_key_schema: schema(&["pk", "sk"]),
        global_secondary_indexes: gsis,
        local_secondary_indexes: lsis,
        vector_indexes,
        ..TableKeyInfo::default()
    }
}

fn maps() -> ExpressionMaps {
    ExpressionMaps::new(
        HashMap::from([("alias".to_owned(), "pk".to_owned())]),
        HashMap::new(),
    )
}

/// The message of a refusal, `None` for no refusal.
fn message(outcome: Result<(), DynamoDbError>) -> Option<String> {
    match outcome {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(message)) => Some(message),
        Err(other) => panic!("not a ValidationException: {other:?}"),
    }
}

fn refusal(key: Option<&str>) -> Option<String> {
    key.map(|key| format!("{CONDITION_KEY_REFUSAL}{key}"))
}

/// A condition or an update of the table, and the key that the refusal
/// names, by the rule measured on `DynamoDB` on 2026-12-12. `None` stands for
/// no such refusal: `DynamoDB` serves the request, or refuses it with another
/// text.
const WRITE_ROWS: &[(&str, &str, Option<&str>)] = &[
    ("t1", "attribute_exists(pk.leaf)", Some("pk")),
    ("t1", "lsi2sk.leaf = :v", Some("lsi2sk")),
    ("t1", "sk[0] = :v", Some("sk")),
    ("t1", "#alias.leaf = :v", Some("pk")),
    ("t1", "note = pk.leaf", Some("pk")),
    ("t1", "size(sk.leaf) > :n", Some("sk")),
    (
        "t1",
        "attribute_exists(lsi2sk.leaf) AND attribute_exists(pk.leaf)",
        Some("pk"),
    ),
    (
        "t1",
        "attribute_exists(sk.leaf) AND attribute_exists(pk.leaf)",
        Some("sk"),
    ),
    (
        "t1",
        "attribute_exists(pk.leaf) AND attribute_exists(sk.leaf)",
        Some("pk"),
    ),
    (
        "t1",
        "attribute_exists(lsi2sk.leaf) AND attribute_exists(lsi1sk.leaf)",
        Some("lsi1sk"),
    ),
    ("t1", "attribute_exists(note.leaf) AND pk = :v", None),
    (
        "t3",
        "attribute_exists(gz.leaf) AND attribute_exists(la.leaf)",
        Some("la"),
    ),
    (
        "t3",
        "attribute_exists(gz.leaf) AND attribute_exists(gb.leaf)",
        Some("gb"),
    ),
    ("t1", "SET lsi1sk.leaf = :v", Some("lsi1sk")),
    ("t1", "SET lsi1sk[0] = :v", Some("lsi1sk")),
    ("t1", "REMOVE lsi1sk.leaf", Some("lsi1sk")),
    ("t1", "SET note = lsi1sk.leaf", Some("lsi1sk")),
    ("t1", "SET lsi1sk.leaf = :v, note = pk.leaf", Some("pk")),
    (
        "t1",
        "SET lsi2sk.leaf = :v, lsi1sk.leaf = :v",
        Some("lsi1sk"),
    ),
    ("t3", "SET gz.leaf = :v, la.leaf = :v", Some("la")),
    ("t1", "SET note.leaf = :v", None),
    ("t1", "SET note = if_not_exists(pk.leaf, :v)", None),
    ("vec", "attribute_exists(Country.leaf)", Some("Country")),
    (
        "vec",
        "attribute_exists(aaa.leaf) AND attribute_exists(Country.leaf)",
        Some("Country"),
    ),
    ("vec", "REMOVE Country.leaf", Some("Country")),
    ("vec", "attribute_exists(Price.leaf)", None),
    ("vec", "attribute_exists(emb.leaf)", None),
];

#[test]
fn write_paths_into_keys_are_refused_with_the_key_the_service_names() {
    for (name, text, key) in WRITE_ROWS {
        let tokens = tokenize(text).unwrap();
        let paths = if text.starts_with("SET") || text.starts_with("REMOVE") {
            update_paths(&parse_update(&tokens).unwrap())
                .into_iter()
                .map(<[PathElement]>::to_vec)
                .collect::<Vec<_>>()
        } else {
            expression_paths(&parse_condition(&tokens).unwrap())
                .into_iter()
                .map(<[PathElement]>::to_vec)
                .collect()
        };
        let outcome =
            refuse_write_path_into_key(paths.iter().map(Vec::as_slice), &maps(), &table(name));
        assert_eq!(message(outcome), refusal(*key), "{name}: {text}");
    }
}

/// An update with a path inside a function or arithmetic operand, and the
/// index key that the refusal names, by the rule measured on `DynamoDB` on
/// 2026-12-13. `None` stands for no such refusal.
const OPERAND_ROWS: &[(&str, &str, Option<&str>)] = &[
    ("plain", "SET note = if_not_exists(pk.leaf, :v)", None),
    ("plain", "SET note = pk.x + :n", None),
    ("t1", "SET note = if_not_exists(sk.leaf, :v)", None),
    ("t1", "SET note = sk.x + :n", None),
    ("t1", "SET note = list_append(sk.x, :l)", None),
    ("t1", "SET note = if_not_exists(pk.leaf, :v)", Some("pk")),
    (
        "t1",
        "SET note = list_append(lsi1sk.leaf, :l)",
        Some("lsi1sk"),
    ),
    ("t1", "SET note = :n + lsi1sk.x", Some("lsi1sk")),
    ("t1", "SET note = lsi1sk.leaf", None),
    ("t3", "SET note = gz.x + :n", Some("gz")),
    (
        "vec",
        "SET note = if_not_exists(Country.leaf, :v)",
        Some("Country"),
    ),
];

/// Two operand paths into keys of different indexes, written
/// `SET n1 = if_not_exists(<a>.leaf, :v), n2 = if_not_exists(<b>.leaf, :v)`
/// in both text orders, and the key that `DynamoDB` named in both orders
/// (measured 2026-12-14).
const TWO_OPERAND_ROWS: &[(&str, &str, &str, &str)] = &[
    ("t1", "lsi1sk", "pk", "pk"),
    ("t1", "lsi2sk", "pk", "pk"),
    ("t3", "gz", "pk", "pk"),
    ("t3", "gb", "pk", "pk"),
    ("t3", "la", "gb", "la"),
    ("t3", "la", "gz", "la"),
    ("t6", "lz", "ga", "lz"),
    ("t6", "pk", "ga", "pk"),
    ("t6", "pk", "lz", "pk"),
];

#[test]
fn operand_paths_into_index_keys_are_refused_with_the_index_key_text() {
    let two_operands = TWO_OPERAND_ROWS.iter().flat_map(|(name, a, b, key)| {
        [(a, b), (b, a)].map(|(first, second)| {
            let text = format!(
                "SET n1 = if_not_exists({first}.leaf, :v), n2 = if_not_exists({second}.leaf, :v)"
            );
            (*name, text, Some(*key))
        })
    });
    let rows = OPERAND_ROWS
        .iter()
        .map(|(name, text, key)| (*name, (*text).to_owned(), *key))
        .chain(two_operands);
    for (name, text, key) in rows {
        let actions = parse_update(&tokenize(&text).unwrap()).unwrap();
        let outcome = refuse_operand_path_into_index_key(
            update_operand_paths(&actions),
            &maps(),
            &table(name),
        );
        let expected = key.map(|key| {
            format!(
                "Key attributes must be scalars; list random access '[]' and map lookup '.' are \
                 not allowed: IndexKey: {key}"
            )
        });
        assert_eq!(message(outcome), expected, "{name}: {text}");
    }
}

/// A projection (no `=`) or a filter of a read of `t1`, through the index
/// named (`-` for the table), with `skip_read_keys` (a Query's filter), and
/// the key that the refusal names, by the rule measured on `DynamoDB` on
/// 2026-12-12. `None` stands for no such refusal: `DynamoDB` serves the
/// request, or refuses it with another text.
const READ_ROWS: &[(&str, bool, &str, Option<&str>)] = &[
    ("-", false, "pk.leaf", Some("pk")),
    ("-", false, "pk[0]", Some("pk")),
    ("-", false, "#alias.leaf", Some("pk")),
    ("-", false, "sk.leaf, pk.leaf", Some("sk")),
    ("-", false, "lsi1sk.leaf, lsi2sk[1].leaf", None),
    ("-", false, "pk.leaf = :v AND sk.leaf = :v", Some("pk")),
    ("-", false, "sk.leaf = :v AND pk.leaf = :v", Some("sk")),
    ("-", false, "lsi1sk.leaf = :v", None),
    ("gsi1", false, "lsi1sk.leaf", Some("lsi1sk")),
    ("gsi1", false, "pk.leaf", Some("pk")),
    ("gsi1", false, "lsi2sk.leaf", None),
    (
        "gsi1",
        false,
        "lsi1sk.leaf = :v AND pk.leaf = :v",
        Some("lsi1sk"),
    ),
    ("lsi1", false, "lsi2sk.leaf = :v", None),
    ("gsi1", true, "pk.leaf = :v", Some("pk")),
    ("gsi1", true, "sk.leaf = :v", Some("sk")),
    ("lsi1", true, "sk.leaf = :v", Some("sk")),
    ("gsi1", true, "lsi1sk.leaf = :v", None),
    ("-", true, "sk.leaf = :v", None),
];

#[test]
fn read_paths_into_keys_are_refused_with_the_key_the_service_names() {
    for (index_name, skip_read_keys, text, key) in READ_ROWS {
        let mut key_info = table("t1");
        if let Some(index) = key_info
            .global_secondary_indexes
            .iter()
            .chain(&key_info.local_secondary_indexes)
            .find(|index| index.index_name == *index_name)
        {
            key_info.key_schema = index.key_schema.clone();
        }
        let tokens = tokenize(text).unwrap();
        let paths: Vec<Vec<PathElement>> = if text.contains('=') {
            expression_paths(&parse_condition(&tokens).unwrap())
                .into_iter()
                .map(<[PathElement]>::to_vec)
                .collect()
        } else {
            parse_projection(&tokens).unwrap()
        };
        let roots = deep_path_roots(paths.iter().map(Vec::as_slice), &maps()).unwrap();
        assert_eq!(
            message(refuse_read_path_into_key(
                &roots,
                &key_info,
                *skip_read_keys
            )),
            refusal(*key),
            "{index_name} {skip_read_keys}: {text}"
        );
    }
}

/// The roots of the paths of a `PartiQL` statement of `t1`, and the refusal
/// that names a key, measured on `DynamoDB` on 2026-12-15: `Key:` for a key
/// of the table, the sort key first, and `IndexKey:` for a key of an index.
const STATEMENT_ROWS: &[(&[&str], Option<&str>)] = &[
    (&["pk"], Some("Key: pk")),
    (&["sk", "pk"], Some("Key: sk")),
    (&["pk", "sk"], Some("Key: sk")),
    (&["lsi1sk", "sk"], Some("Key: sk")),
    (&["lsi1sk", "pk"], Some("Key: pk")),
    (&["lsi1sk"], Some("IndexKey: lsi1sk")),
    (&["note", "lsi2sk"], Some("IndexKey: lsi2sk")),
    (&["note"], None),
    (&[], None),
];

#[test]
fn statement_paths_into_keys_name_a_table_key_then_an_index_key() {
    let prefix = CONDITION_KEY_REFUSAL.strip_suffix("Key: ").unwrap();
    for (roots, key) in STATEMENT_ROWS {
        let roots: Vec<String> = roots.iter().map(|root| (*root).to_owned()).collect();
        let outcome = refuse_statement_path_into_key(&roots, &table("t1"));
        assert_eq!(
            message(outcome),
            key.map(|key| format!("{prefix}{key}")),
            "{roots:?}"
        );
    }
}
