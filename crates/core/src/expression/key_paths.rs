// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of a document path into a key attribute: a map member or a
//! list element of a key, which Amazon `DynamoDB` refuses in the expressions of
//! the item APIs (measured 2026-12-12 in us-east-1).

use super::ast::{Expr, PathElement, UpdateAction};
use super::resolver::{ExpressionMaps, resolve_name_ref};
use crate::error::DynamoDbError;
use crate::types::{KeySchemaElement, TableKeyInfo};
use crate::validation::{index_key_refs, ordered_indexes};

/// The refusal of a path into a key attribute, before the key's name.
pub const CONDITION_KEY_REFUSAL: &str = "Key attributes must be scalars; list random access '[]' and map lookup '.' are \
     not allowed: Key: ";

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

/// The document paths of `actions`, in order: each action's path, then the
/// paths its value reads.
#[must_use]
pub fn update_paths(actions: &[UpdateAction]) -> Vec<&[PathElement]> {
    let mut out = Vec::new();
    for action in actions {
        match action {
            UpdateAction::Set { path, value }
            | UpdateAction::Add { path, value }
            | UpdateAction::Delete { path, value } => {
                out.push(path.as_slice());
                out.extend(expression_paths(value));
            }
            UpdateAction::Remove { path } => out.push(path),
        }
    }
    out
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
    refuse_first(roots, |root| {
        if skip_read_keys {
            base(root) && !read(root)
        } else {
            base(root) || read(root)
        }
    })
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
    refuse_first(&roots, |root| names(&key_info.key_schema, root))?;
    let indexes = index_key_refs(key_info);
    for index in ordered_indexes(&indexes) {
        refuse_first(&roots, |root| names(index.key_schema, root))?;
    }
    Ok(())
}

fn names(schema: &[KeySchemaElement], root: &str) -> bool {
    schema.iter().any(|element| element.attribute_name == root)
}

fn refuse_first(roots: &[String], is_key: impl Fn(&str) -> bool) -> Result<(), DynamoDbError> {
    match roots.iter().find(|root| is_key(root)) {
        Some(key) => Err(DynamoDbError::ValidationException(format!(
            "{CONDITION_KEY_REFUSAL}{key}"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "key_paths_tests.rs"]
mod tests;
