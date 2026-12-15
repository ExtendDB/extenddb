// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The condition-expression rules of the semantic pass. See the module
//! documentation in the parent module for the order the service checks them in.

use super::super::ast::Expr;
use super::super::evaluator::between_bounds_fault;
use super::super::kind::ExpressionKind;
use super::super::projection::{render_path, resolve_paths};
use super::super::resolver::{
    ANY_TYPE, ExpressionMaps, attribute_type_code, validate_ordering_operand_types,
};
use super::super::{MAX_IN_OPERANDS, too_many_in_operands};
use super::check_condition_call_name;
use super::errors::{
    operand_count_err, operand_type_err, requires_document_path, validation, with_kind,
};
use super::refs::{check_path_refs, check_value_defined};
use crate::error::DynamoDbError;
use crate::types::AttributeValue;

/// Validate a parsed condition, filter, or key-condition tree against the
/// service's semantic rules, in the service's order.
///
/// `kind` names the parameter in the messages (`Invalid ConditionExpression:`,
/// `Invalid FilterExpression:`). `list_index` is the first list index of the
/// expression above 2147483647 (see `check_path_refs`).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for the first rule the
/// expression breaks in the order described in the module documentation.
pub fn validate_condition_semantics(
    expr: &Expr,
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    walk_condition(expr, list_index, maps, kind)
}

/// A node in boolean position: the root, or an operand of AND, OR, NOT.
fn walk_condition(
    expr: &Expr,
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    match expr {
        Expr::And(l, r) | Expr::Or(l, r) => {
            walk_condition(l, list_index, maps, kind)?;
            walk_condition(r, list_index, maps, kind)
        }
        Expr::Not(inner) => walk_condition(inner, list_index, maps, kind),
        Expr::Compare { left, right, .. } => {
            walk_condition_operand(left, list_index, maps, kind)?;
            walk_condition_operand(right, list_index, maps, kind)?;
            validate_ordering_operand_types(expr, maps).map_err(|e| with_kind(e, kind))
        }
        Expr::Between { operand, low, high } => {
            walk_condition_operand(operand, list_index, maps, kind)?;
            walk_condition_operand(low, list_index, maps, kind)?;
            walk_condition_operand(high, list_index, maps, kind)?;
            validate_ordering_operand_types(expr, maps).map_err(|e| with_kind(e, kind))
        }
        Expr::In { operand, list } => {
            walk_condition_operand(operand, list_index, maps, kind)?;
            for item in list {
                walk_condition_operand(item, list_index, maps, kind)?;
            }
            if list.len() > MAX_IN_OPERANDS {
                return Err(validation(kind, &too_many_in_operands(list.len())));
            }
            Ok(())
        }
        Expr::Function { name, args } => {
            walk_condition_function(name, args, list_index, maps, kind, false)
        }
        // A bare path or placeholder in condition position is a syntax error
        // the grammar pass already reported; `Expected` desugaring never
        // produces one either.
        Expr::Path(_) | Expr::Placeholder(_) | Expr::Arithmetic { .. } => Ok(()),
    }?;
    // After the operands and their types: `a BETWEEN a AND :t` with a BOOL
    // `:t` names the type (measured 2026-12-12).
    match expr {
        Expr::Compare { left, op, right } => {
            let operator = crate::expression::resolver::compare_op_symbol(*op);
            distinct_first_operand(operator, left, [&**right], maps, kind)
        }
        Expr::Between { operand, low, high } => {
            // Two value bounds of two types or out of order, in written order
            // with the other faults of the walk (measured 2026-12-14: `score
            // BETWEEN :hi AND :lo AND a = a` names the bounds, and `a = a AND
            // score BETWEEN :hi AND :lo` the repeat). A repeat needs a path
            // bound, so the two never apply to one node.
            if let (Expr::Placeholder(lo), Expr::Placeholder(hi)) = (&**low, &**high)
                && let (Some(lo), Some(hi)) = (maps.values.get(lo), maps.values.get(hi))
                && let Some(fault) = between_bounds_fault(lo, hi, None, None)
            {
                return Err(validation(kind, &fault));
            }
            distinct_first_operand("BETWEEN", operand, [&**low, &**high], maps, kind)
        }
        Expr::In { operand, list } => distinct_first_operand("IN", operand, list, maps, kind),
        _ => Ok(()),
    }
}

/// A node in operand position: a side of a comparison, a BETWEEN bound, an
/// IN member, or a function operand.
fn walk_condition_operand(
    expr: &Expr,
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    match expr {
        Expr::Path(path) => check_path_refs(path, list_index, maps, kind),
        Expr::Placeholder(name) => check_value_defined(name, maps, kind),
        Expr::Function { name, args } => {
            walk_condition_function(name, args, list_index, maps, kind, true)
        }
        _ => Ok(()),
    }
}

/// Refuse a first operand that is a document path repeated among the other
/// operands of `operator` once each `#name` is resolved (measured
/// 2026-12-12: `a = a`, `a IN (:v, a)`, `#one = #two` and `m.#l = #m.leaf`
/// are refused). A value or a call is not compared, and
/// neither are the other operands with each other: `size(a) = size(a)`,
/// `contains(:v, :v)` and `b BETWEEN a AND a` are evaluated, and so is
/// `m = m.leaf`, whose paths differ.
fn distinct_first_operand<'e>(
    operator: &str,
    first: &Expr,
    rest: impl IntoIterator<Item = &'e Expr>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    let Expr::Path(first) = first else {
        return Ok(());
    };
    let resolved = resolve_paths(std::slice::from_ref(first), maps)?;
    let [path] = resolved.as_slice() else {
        return Ok(());
    };
    for other in rest {
        if let Expr::Path(other) = other
            && resolve_paths(std::slice::from_ref(other), maps)? == resolved
        {
            let text = crate::expression::distinct_first_operand_text(operator, &render_path(path));
            return Err(validation(kind, &text));
        }
    }
    Ok(())
}

/// The checks on a condition function call, after its operands: the name,
/// then its position (`size` returns a value and is refused in condition
/// position; the five boolean functions are refused in operand position:
/// `attribute_type(pk, :v) = :v` reports the position, not the operand type),
/// then the operand count, the document-path rule, a repeated first operand,
/// and the operand types.
fn walk_condition_function(
    name: &str,
    args: &[Expr],
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    operand_position: bool,
) -> Result<(), DynamoDbError> {
    for arg in args {
        walk_condition_operand(arg, list_index, maps, kind)?;
    }
    check_condition_call_name(name, operand_position, kind)?;
    let expected = match name {
        "attribute_exists" | "attribute_not_exists" | "size" => 1,
        _ => 2,
    };
    if args.len() != expected {
        return Err(operand_count_err(kind, name, args.len()));
    }
    if matches!(name, "attribute_exists" | "attribute_not_exists")
        && !matches!(args[0], Expr::Path(_))
    {
        return Err(requires_document_path(kind, name));
    }
    if expected == 2 {
        distinct_first_operand(name, &args[0], &args[1..], maps, kind)?;
    }
    if name == "begins_with"
        && let Some(code) = args
            .iter()
            .filter_map(|arg| operand_code(arg, maps))
            .find(|code| !matches!(*code, "S" | "B"))
    {
        return Err(operand_type_err(kind, name, code));
    }
    if name == "attribute_type" && !matches!(args[1], Expr::Placeholder(_)) {
        let code = operand_code(&args[1], maps).unwrap_or(ANY_TYPE);
        return Err(operand_type_err(kind, name, code));
    }
    if name == "attribute_type"
        && let Expr::Placeholder(p) = &args[1]
        && let Some(val) = maps.values.get(p)
    {
        match val {
            AttributeValue::S(type_name) => {
                const VALID: [&str; 10] =
                    ["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"];
                if !VALID.contains(&type_name.as_str()) {
                    return Err(validation(
                        kind,
                        &format!(
                            "Invalid attribute type name found; type: {type_name}, valid types: {{S,SS,N,NS,B,BS,BOOL,NULL,L,M}}"
                        ),
                    ));
                }
            }
            other => return Err(operand_type_err(kind, name, attribute_type_code(other))),
        }
    }
    Ok(())
}

/// The type code of an operand whose type is known before the item is read:
/// a `:value`'s own type, and `N` for a call, which can only be `size` once
/// the operands are walked. A document path may hold any type.
fn operand_code(arg: &Expr, maps: &ExpressionMaps) -> Option<&'static str> {
    match arg {
        Expr::Placeholder(p) => maps.values.get(p).map(attribute_type_code),
        Expr::Function { .. } => Some("N"),
        _ => None,
    }
}
