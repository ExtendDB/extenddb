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

/// The first path of `expr` with more than [`MAX_PATH_LEVELS`] levels, in
/// written order.
pub(super) fn deep_path_in(expr: &Expr) -> Option<&[PathElement]> {
    match expr {
        Expr::Path(path) => (path.len() > MAX_PATH_LEVELS).then_some(path.as_slice()),
        Expr::Placeholder(_) => None,
        Expr::Compare { left, right, .. } | Expr::Arithmetic { left, right, .. } => {
            deep_path_in(left).or_else(|| deep_path_in(right))
        }
        Expr::And(l, r) | Expr::Or(l, r) => deep_path_in(l).or_else(|| deep_path_in(r)),
        Expr::Not(inner) => deep_path_in(inner),
        Expr::Function { args, .. } => args.iter().find_map(deep_path_in),
        Expr::Between { operand, low, high } => [operand, low, high]
            .into_iter()
            .find_map(|e| deep_path_in(e)),
        Expr::In { operand, list } => {
            deep_path_in(operand).or_else(|| list.iter().find_map(deep_path_in))
        }
    }
}
