// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The name and value usage checks shared by both passes: every `#name`
//! element of a document path, and every `:value` placeholder, is defined,
//! and a document path has at most 32 elements. A list index of a path is
//! at most 2147483647.

use super::super::ast::PathElement;
use super::super::kind::ExpressionKind;
use super::super::parser_common::list_index_range_refusal;
use super::super::reserved_words::is_reserved;
use super::super::resolver::ExpressionMaps;
use super::errors::validation;
use crate::error::DynamoDbError;

/// Check the elements of `path` in written order, then its length. `list_index`
/// is the first list index of the expression above 2147483647 as the request
/// wrote it (`list_index_out_of_range` of its tokens). The walk meets the
/// indexes in written order, so the first one it refuses is that one. Without
/// the text, the refusal names the parsed value. `Projection::compile` checks
/// each projection path with it too.
pub(crate) fn check_path_refs(
    path: &[PathElement],
    list_index: Option<&str>,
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
        if let PathElement::Index(index) = element
            && i32::try_from(*index).is_err()
        {
            let index = list_index.map_or_else(|| index.to_string(), str::to_owned);
            return Err(validation(kind, &list_index_range_refusal(&index)));
        }
    }
    // The service checks the length after the path's names (measured
    // 2026-10-26).
    match super::super::path_length::too_many_levels(path) {
        Some(msg) => Err(validation(kind, &msg)),
        None => Ok(()),
    }
}

/// Check each element of `path` in written order: with `reserved`, a bare
/// reserved word, then the `#name` and list index rules. Then
/// `check_path_refs` on the whole path, whose elements have passed, checks its
/// length.
pub(crate) fn check_path_refs_reserved(
    path: &[PathElement],
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    reserved: bool,
) -> Result<(), DynamoDbError> {
    for element in path {
        if reserved
            && let PathElement::Attribute(name) = element
            && is_reserved(name)
        {
            return Err(validation(
                kind,
                &format!("Attribute name is a reserved keyword; reserved keyword: {name}"),
            ));
        }
        check_path_refs(std::slice::from_ref(element), list_index, maps, kind)?;
    }
    check_path_refs(path, list_index, maps, kind)
}

pub(in crate::expression) fn check_value_defined(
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
