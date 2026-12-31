// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of a document path into a key attribute: a map member or a
//! list element of a key, which Amazon `DynamoDB` refuses in the expressions of
//! the item APIs (measured 2026-12-12 in us-east-1).

use super::ast::{Expr, PathElement, UpdateAction};
use super::resolver::{ExpressionMaps, resolve_name_ref};
use crate::error::DynamoDbError;
use crate::types::{KeySchemaElement, KeyType, SearchSchemaElementType, TableKeyInfo};

macro_rules! key_path_refusal {
    ($label:literal) => {
        concat!(
            "Key attributes must be scalars; list random access '[]' and map lookup '.' are not \
             allowed: ",
            $label
        )
    };
}

/// The refusal of a path into a key attribute, before the key's name.
pub const CONDITION_KEY_REFUSAL: &str = key_path_refusal!("Key: ");

/// The refusal of an update operand path into a secondary index key, before
/// the key's name.
const INDEX_KEY_REFUSAL: &str = key_path_refusal!("IndexKey: ");

/// The document paths of `expr`, in the order they stand in the text.
#[must_use]
pub fn expression_paths(expr: &Expr) -> Vec<&[PathElement]> {
    fn walk<'a>(expr: &'a Expr, out: &mut Vec<&'a [PathElement]>) {
        match expr {
            Expr::Path(path) => out.push(path),
            Expr::Placeholder(_) => {}
            Expr::Compare { left, right, .. }
            | Expr::Arithmetic { left, right, .. }
            | Expr::And(left, right)
            | Expr::Or(left, right) => {
                walk(left, out);
                walk(right, out);
            }
            Expr::Not(inner) => walk(inner, out),
            Expr::Function { args, .. } => {
                for arg in args {
                    walk(arg, out);
                }
            }
            Expr::Between { operand, low, high } => {
                for part in [operand, low, high] {
                    walk(part, out);
                }
            }
            Expr::In { operand, list } => {
                walk(operand, out);
                for item in list {
                    walk(item, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(expr, &mut out);
    out
}

/// The document paths of `actions` that are checked against every key, in
/// order: each action's path, and a value that is a path.
#[must_use]
pub fn update_paths(actions: &[UpdateAction]) -> Vec<&[PathElement]> {
    let mut out = Vec::new();
    for action in actions {
        let (path, value) = action_parts(action);
        out.push(path);
        if let Some(Expr::Path(read)) = value {
            out.push(read);
        }
    }
    out
}

/// The document paths inside the function and arithmetic operands of the
/// values of `actions`, in order, which are checked against the secondary
/// index keys only.
#[must_use]
pub fn update_operand_paths(actions: &[UpdateAction]) -> Vec<&[PathElement]> {
    actions
        .iter()
        .filter_map(|action| action_parts(action).1)
        .filter(|value| !matches!(value, Expr::Path(_)))
        .flat_map(expression_paths)
        .collect()
}

fn action_parts(action: &UpdateAction) -> (&[PathElement], Option<&Expr>) {
    match action {
        UpdateAction::Set { path, value }
        | UpdateAction::Add { path, value }
        | UpdateAction::Delete { path, value } => (path, Some(value)),
        UpdateAction::Remove { path } => (path, None),
    }
}

/// The attribute that each of `paths` starts at, `#name` references resolved,
/// for the paths that go on into a map member or a list element, in order.
///
/// # Errors
///
/// Returns `ValidationException` for a `#name` that `maps` does not define.
pub fn deep_path_roots<'a>(
    paths: impl IntoIterator<Item = &'a [PathElement]>,
    maps: &ExpressionMaps,
) -> Result<Vec<String>, DynamoDbError> {
    let mut roots = Vec::new();
    for path in paths {
        if let [PathElement::Attribute(root), _, ..] = path {
            roots.push(resolve_name_ref(root, maps)?.into_owned());
        }
    }
    Ok(roots)
}

/// Refuse the first of `roots` that is a key attribute of a read of
/// `key_info`: of the table, and of the index when the read goes through one
/// (`key_schema` the index's, `base_key_schema` the table's). With
/// `skip_read_keys`, the keys of `key_schema` are left out: a Query refuses a
/// filter on the keys it reads with another message.
///
/// # Errors
///
/// Returns `ValidationException` with [`CONDITION_KEY_REFUSAL`] and the key.
pub fn refuse_read_path_into_key(
    roots: &[String],
    key_info: &TableKeyInfo,
    skip_read_keys: bool,
) -> Result<(), DynamoDbError> {
    let read = |root: &str| names(&key_info.key_schema, root);
    let base = |root: &str| names(&key_info.base_key_schema, root);
    refuse_first(
        roots,
        |root| {
            if skip_read_keys {
                base(root) && !read(root)
            } else {
                base(root) || read(root)
            }
        },
        CONDITION_KEY_REFUSAL,
    )
}

/// Refuse a condition or an update path into a key attribute of the table or
/// of one of its secondary indexes. The table's key is checked first, then
/// each index's in index name order, the paths in order for each (measured
/// 2026-12-12: `attribute_exists(lsi2sk.leaf) AND attribute_exists(pk.leaf)`
/// names `pk`, and paths into the keys of indexes `a-lsi`, `b-gsi` and
/// `z-gsi` name the key of `a-lsi` in either order).
///
/// # Errors
///
/// Returns `ValidationException` with [`CONDITION_KEY_REFUSAL`] and the key.
pub fn refuse_write_path_into_key<'a>(
    paths: impl IntoIterator<Item = &'a [PathElement]>,
    maps: &ExpressionMaps,
    key_info: &TableKeyInfo,
) -> Result<(), DynamoDbError> {
    let roots = deep_path_roots(paths, maps)?;
    refuse_first(
        &roots,
        |root| names(&key_info.key_schema, root),
        CONDITION_KEY_REFUSAL,
    )?;
    refuse_index_paths(&roots, key_info, CONDITION_KEY_REFUSAL, false)
}

/// Refuse a path of [`update_operand_paths`] into a key attribute of a
/// secondary index. The table's own keys count only as the key of an index
/// (measured 2026-12-13: `if_not_exists(pk.leaf, :v)` is served on a table
/// with no index and answers `IndexKey: pk` on a table with a local index).
/// Of two such paths, the partition key that the local indexes share with
/// the table is named first, then a sort key of a local index, then a key
/// that only global or vector indexes have, the indexes in index name order
/// within each (measured 2026-12-14 on three tables, both text orders:
/// `pk` over `lsi1sk` and `gz`, `la` over `gz` and `gb`, `lz` of `z-lsi` over
/// `ga` of `a-gsi`).
///
/// # Errors
///
/// Returns `ValidationException` with the `IndexKey:` text and the key.
pub fn refuse_operand_path_into_index_key<'a>(
    paths: impl IntoIterator<Item = &'a [PathElement]>,
    maps: &ExpressionMaps,
    key_info: &TableKeyInfo,
) -> Result<(), DynamoDbError> {
    let roots = deep_path_roots(paths, maps)?;
    let local_hash = |root: &str| {
        let local = key_info.local_secondary_indexes.iter();
        local
            .flat_map(|index| &index.key_schema)
            .any(|element| element.key_type == KeyType::Hash && element.attribute_name == root)
    };
    refuse_first(&roots, local_hash, INDEX_KEY_REFUSAL)?;
    refuse_index_paths(&roots, key_info, INDEX_KEY_REFUSAL, true)
}

/// Refuse a path of a `PartiQL` statement into a key attribute: a key of the
/// table with [`CONDITION_KEY_REFUSAL`], the sort key ahead of the partition
/// key, then a key of a secondary index with the `IndexKey:` text, the
/// indexes in index name order. A key that an index shares with the table is
/// a key of the table (measured 2026-12-15: `SELECT pk.b, sk.a` names `sk`;
/// `SELECT lsi1sk.a, pk.b FROM "t"."gsi1"` names `pk`; `SELECT pk.leaf FROM
/// "t"."lsi1"` and `SET note = pk.leaf` name `Key: pk` on a table with a
/// local index; `SELECT lsi1sk.leaf FROM "t"` names `IndexKey: lsi1sk`).
///
/// # Errors
///
/// Returns `ValidationException` with the refusal and the key.
pub fn refuse_statement_path_into_key(
    roots: &[String],
    key_info: &TableKeyInfo,
) -> Result<(), DynamoDbError> {
    for key_type in [KeyType::Range, KeyType::Hash] {
        refuse_first(
            roots,
            |root| {
                let mut keys = key_info.key_schema.iter();
                keys.any(|e| e.key_type == key_type && e.attribute_name == root)
            },
            CONDITION_KEY_REFUSAL,
        )?;
    }
    refuse_index_paths(roots, key_info, INDEX_KEY_REFUSAL, false)
}

/// Refuse the first of `roots` that is a key of a secondary index of
/// `key_info`, the indexes in index name order, the local ones first when
/// `local_first`. The key of a vector index is the `HASH` attribute of its
/// search schema (measured 2026-12-13: beside a global index `zz-gsi` on
/// `aaa`, a vector index `aa-vix` on `Country` is named first).
fn refuse_index_paths(
    roots: &[String],
    key_info: &TableKeyInfo,
    refusal: &str,
    local_first: bool,
) -> Result<(), DynamoDbError> {
    fn key_names(schema: &[KeySchemaElement]) -> Vec<&str> {
        schema.iter().map(|e| e.attribute_name.as_str()).collect()
    }
    let local = key_info.local_secondary_indexes.iter();
    let global = key_info.global_secondary_indexes.iter();
    let mut indexes: Vec<(bool, &str, Vec<&str>)> = local
        .map(|index| {
            (
                false,
                index.index_name.as_str(),
                key_names(&index.key_schema),
            )
        })
        .chain(global.map(|index| {
            (
                local_first,
                index.index_name.as_str(),
                key_names(&index.key_schema),
            )
        }))
        .collect();
    indexes.extend(key_info.vector_indexes.iter().map(|index| {
        let keys = index.search_schema.iter();
        let hash = keys.filter(|e| e.element_type == SearchSchemaElementType::Hash);
        (
            local_first,
            index.index_name.as_str(),
            hash.map(|e| e.attribute_name.as_str()).collect(),
        )
    }));
    indexes.sort_by_key(|&(later, name, _)| (later, name));
    for (_, _, keys) in indexes {
        refuse_first(roots, |root| keys.contains(&root), refusal)?;
    }
    Ok(())
}

fn names(schema: &[KeySchemaElement], root: &str) -> bool {
    schema.iter().any(|element| element.attribute_name == root)
}

fn refuse_first(
    roots: &[String],
    is_key: impl Fn(&str) -> bool,
    refusal: &str,
) -> Result<(), DynamoDbError> {
    match roots.iter().find(|root| is_key(root)) {
        Some(key) => Err(DynamoDbError::ValidationException(format!(
            "{refusal}{key}"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "key_paths_tests.rs"]
mod tests;
