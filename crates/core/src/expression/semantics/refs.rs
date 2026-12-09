// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The name and value usage checks shared by both passes: every `#name`
//! element of a document path, and every `:value` placeholder, is defined.

use super::super::ast::{Expr, PathElement};
use super::super::kind::ExpressionKind;
use super::super::parser_common::{MAX_PATH_LEVELS, check_path_levels};
use super::super::resolver::ExpressionMaps;
use super::errors::validation;
use crate::error::DynamoDbError;

pub(super) fn check_path_refs(
    path: &[PathElement],
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    for element in path {
        if let PathElement::Attribute(name) = element
            && let Some(ref_name) = name.strip_prefix('#')
            && !maps.names.contains_key(ref_name)
        {
            return Err(validation(
                kind,
                &format!(
                    "An expression attribute name used in the document path is not defined; attribute name: #{ref_name}"
                ),
            ));
        }
    }
    Ok(())
}

pub(super) fn check_value_defined(
    name: &str,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    if maps.values.contains_key(name) {
        Ok(())
    } else {
        Err(validation(
            kind,
            &format!(
                "An expression attribute value used in expression is not defined; attribute value: :{name}"
            ),
        ))
    }
}

/// Refuse a path of more than [`MAX_PATH_LEVELS`] levels.
pub(super) fn check_path_depth(
    path: &[PathElement],
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    check_path_levels(path.len()).map_err(|msg| validation(kind, &msg))
}

/// Refuse the first of `paths`, taken in written order, with more than
/// [`MAX_PATH_LEVELS`] levels. The service counts each path once its `#name`
/// elements resolve, ahead of every other check, so an undefined name in a
/// path up to and including that one is reported first and nothing after it
/// is looked at.
pub(super) fn check_levels_first(
    paths: &[&[PathElement]],
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    let Some(deep) = paths.iter().position(|path| path.len() > MAX_PATH_LEVELS) else {
        return Ok(());
    };
    for path in &paths[..=deep] {
        check_path_refs(path, maps, kind)?;
    }
    check_path_depth(paths[deep], kind)
}

/// Append the paths of `expr` in written order.
pub(super) fn collect_paths<'a>(expr: &'a Expr, out: &mut Vec<&'a [PathElement]>) {
    match expr {
        Expr::Path(path) => out.push(path),
        Expr::Placeholder(_) => {}
        Expr::Compare { left, right, .. } | Expr::Arithmetic { left, right, .. } => {
            collect_paths(left, out);
            collect_paths(right, out);
        }
        Expr::And(l, r) | Expr::Or(l, r) => {
            collect_paths(l, out);
            collect_paths(r, out);
        }
        Expr::Not(inner) => collect_paths(inner, out),
        Expr::Function { args, .. } => args.iter().for_each(|arg| collect_paths(arg, out)),
        Expr::Between { operand, low, high } => {
            for e in [operand, low, high] {
                collect_paths(e, out);
            }
        }
        Expr::In { operand, list } => {
            collect_paths(operand, out);
            list.iter().for_each(|item| collect_paths(item, out));
        }
    }
}
