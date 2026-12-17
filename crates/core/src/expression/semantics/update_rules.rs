// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The update-expression rules of the semantic pass. See the module
//! documentation in the parent module for the order the service checks them in.

use super::super::ast::{ArithOp, Expr, PathElement, UpdateAction};
use super::super::kind::ExpressionKind;
use super::super::reserved_words::is_reserved;
use super::super::resolver::{ExpressionMaps, attribute_type_code};
use super::super::update_parser::{ParsedUpdate, repeated_section_err};
use super::check_update_call_name;
use super::errors::{operand_count_err, operand_type_err, requires_document_path, validation};
use super::refs::{check_levels_first, check_path_refs, check_value_defined, collect_paths};
use crate::error::DynamoDbError;
use crate::types::AttributeValue;

/// Validate a parsed update expression against the service's semantic rules,
/// in the service's order, then reject paths that overlap or conflict.
///
/// Messages carry the `Invalid UpdateExpression:` prefix. `list_index` is
/// the first list index of the expression above 2147483647 (see
/// `check_path_refs`). With `enforce_reserved`, a bare reserved word in a
/// path is one more fault of the walk, reported in written order (measured
/// 2026-12-15: `SET a = foo(:n), out = :n` reports `foo`, `SET a = :u, out =
/// :n` reports `:u`, `SET out = :n, a = foo(:n)` reports `out`).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for the first rule the
/// expression breaks in the order described in the module documentation.
pub fn validate_update_semantics(
    parsed: &ParsedUpdate,
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    enforce_reserved: bool,
) -> Result<(), DynamoDbError> {
    let refs = Refs {
        list_index,
        maps,
        enforce_reserved,
    };
    let kind = ExpressionKind::Update;
    let mut paths = Vec::new();
    for action in &parsed.actions {
        collect_action_paths(action, &mut paths);
    }
    check_levels_first(&paths, list_index, maps, kind)?;
    let mut seen: Vec<&'static str> = Vec::new();
    for section in &parsed.sections {
        for action in &parsed.actions[section.actions.clone()] {
            match action {
                UpdateAction::Set { path, value } => {
                    refs.path(path)?;
                    walk_set_value(value, &refs, false)?;
                }
                UpdateAction::Remove { path } => refs.path(path)?,
                UpdateAction::Add { path, value } => {
                    refs.path(path)?;
                    check_add_delete_value("ADD", value, maps)?;
                }
                UpdateAction::Delete { path, value } => {
                    refs.path(path)?;
                    check_add_delete_value("DELETE", value, maps)?;
                }
            }
        }
        if seen.contains(&section.keyword) {
            return Err(repeated_section_err(section.keyword));
        }
        seen.push(section.keyword);
    }
    super::super::resolver::validate_update_paths(&parsed.actions, maps)
}

/// What the walk checks a document path against.
struct Refs<'a> {
    list_index: Option<&'a str>,
    maps: &'a ExpressionMaps,
    enforce_reserved: bool,
}

impl Refs<'_> {
    /// Check each element of `path` in written order: a reserved word, then
    /// the `#name` and list index rules. Then `check_path_refs` on the whole
    /// path, whose elements have passed, checks its length.
    fn path(&self, path: &[PathElement]) -> Result<(), DynamoDbError> {
        for element in path {
            if self.enforce_reserved
                && let PathElement::Attribute(name) = element
                && is_reserved(name)
            {
                return Err(validation(
                    ExpressionKind::Update,
                    &format!("Attribute name is a reserved keyword; reserved keyword: {name}"),
                ));
            }
            check_path_refs(
                std::slice::from_ref(element),
                self.list_index,
                self.maps,
                ExpressionKind::Update,
            )?;
        }
        check_path_refs(path, self.list_index, self.maps, ExpressionKind::Update)
    }
}

/// Append the paths of an action in written order: its target, then the
/// paths in its value.
fn collect_action_paths<'a>(action: &'a UpdateAction, out: &mut Vec<&'a [PathElement]>) {
    match action {
        UpdateAction::Set { path, value }
        | UpdateAction::Add { path, value }
        | UpdateAction::Delete { path, value } => {
            out.push(path);
            collect_paths(value, out);
        }
        UpdateAction::Remove { path } => out.push(path),
    }
}

/// Walk a SET value. `nested` is true inside a function's operands or an
/// arithmetic operand, where `list_append` is refused.
fn walk_set_value(expr: &Expr, refs: &Refs<'_>, nested: bool) -> Result<(), DynamoDbError> {
    let kind = ExpressionKind::Update;
    let maps = refs.maps;
    match expr {
        Expr::Path(path) => refs.path(path),
        Expr::Placeholder(name) => check_value_defined(name, maps, kind),
        Expr::Arithmetic { left, op, right } => {
            walk_set_value(left, refs, true)?;
            walk_set_value(right, refs, true)?;
            let symbol = match op {
                ArithOp::Add => "+",
                ArithOp::Sub => "-",
            };
            for operand in [left.as_ref(), right.as_ref()] {
                if let Expr::Placeholder(name) = operand
                    && let Some(val) = maps.values.get(name)
                    && !matches!(val, AttributeValue::N(_))
                {
                    return Err(operand_type_err(kind, symbol, attribute_type_code(val)));
                }
            }
            Ok(())
        }
        Expr::Function { name, args } => {
            for arg in args {
                walk_set_value(arg, refs, true)?;
            }
            if nested && name == "list_append" {
                return Err(validation(
                    kind,
                    "The function is not allowed to be used this way in an expression; function: list_append",
                ));
            }
            check_update_call_name(name)?;
            if args.len() != 2 {
                return Err(operand_count_err(kind, name, args.len()));
            }
            if name == "if_not_exists" && !matches!(args[0], Expr::Path(_)) {
                return Err(requires_document_path(kind, name));
            }
            if name == "list_append" {
                for arg in args {
                    if let Expr::Placeholder(p) = arg
                        && let Some(val) = maps.values.get(p)
                        && !matches!(val, AttributeValue::L(_))
                    {
                        return Err(operand_type_err(kind, name, attribute_type_code(val)));
                    }
                }
            }
            Ok(())
        }
        // The update grammar produces no other node kinds in a SET value.
        _ => Ok(()),
    }
}

/// `ADD` takes a number or a set; `DELETE` takes a set. The service names
/// the offending type in its own vocabulary and the allowed set of the
/// operator (measured 2026-11-16).
fn check_add_delete_value(
    operator: &str,
    value: &Expr,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let kind = ExpressionKind::Update;
    let Expr::Placeholder(name) = value else {
        return Ok(());
    };
    check_value_defined(name, maps, kind)?;
    let Some(val) = maps.values.get(name) else {
        return Ok(());
    };
    let type_name = match val {
        AttributeValue::SS(_) | AttributeValue::NS(_) | AttributeValue::BS(_) => return Ok(()),
        AttributeValue::N(_) if operator == "ADD" => return Ok(()),
        AttributeValue::N(_) => "NUMBER",
        AttributeValue::S(_) => "STRING",
        AttributeValue::B(_) => "Binary",
        AttributeValue::Bool(_) => "BOOL",
        AttributeValue::Null => "NULL",
        AttributeValue::L(_) => "LIST",
        AttributeValue::M(_) => "MAP",
    };
    Err(validation(
        kind,
        &format!(
            "Incorrect operand type for operator or function; operator: {operator}, operand type: {type_name}, typeSet: ALLOWED_FOR_{operator}_OPERAND"
        ),
    ))
}
