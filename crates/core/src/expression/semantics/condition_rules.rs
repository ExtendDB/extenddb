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
/// expression above 2147483647 (see `check_path_refs`). With
/// `function_operands`, a condition function other than `size` may be an
/// operand of a comparison, BETWEEN or IN, or of a call other than `size`,
/// as the BOOL its condition gives, and its call is checked as a condition:
/// the service runs a `PartiQL` statement with one (measured 2026-12-12:
/// `b = attribute_exists(a)` selects the items whose `b` is that BOOL;
/// measured 2026-12-18: `contains(attribute_exists(a), 1)` and
/// `attribute_type(attribute_exists(a), 'BOOL')` run, and
/// `begins_with(s, attribute_exists(a))` names `begins_with` and BOOL), and
/// refuses one in an expression a caller writes. The operand of `size` keeps
/// the refusal (#1434).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for the first rule the
/// expression breaks in the order described in the module documentation.
pub fn validate_condition_semantics(
    expr: &Expr,
    list_index: Option<&str>,
    enforce_reserved: bool,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    function_operands: bool,
) -> Result<(), DynamoDbError> {
    walk_condition(
        expr,
        list_index,
        enforce_reserved,
        maps,
        kind,
        function_operands,
    )
}

/// A node in boolean position: the root, or an operand of AND, OR, NOT.
fn walk_condition(
    expr: &Expr,
    list_index: Option<&str>,
    enforce_reserved: bool,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    function_operands: bool,
) -> Result<(), DynamoDbError> {
    match expr {
        Expr::And(l, r) | Expr::Or(l, r) => {
            walk_condition(
                l,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            walk_condition(
                r,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )
        }
        Expr::Not(inner) => walk_condition(
            inner,
            list_index,
            enforce_reserved,
            maps,
            kind,
            function_operands,
        ),
        Expr::Compare { left, right, .. } => {
            walk_condition_operand(
                left,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            walk_condition_operand(
                right,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            validate_ordering_operand_types(expr, maps).map_err(|e| with_kind(e, kind))
        }
        Expr::Between { operand, low, high } => {
            walk_condition_operand(
                operand,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            walk_condition_operand(
                low,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            walk_condition_operand(
                high,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            validate_ordering_operand_types(expr, maps).map_err(|e| with_kind(e, kind))
        }
        Expr::In { operand, list } => {
            walk_condition_operand(
                operand,
                list_index,
                enforce_reserved,
                maps,
                kind,
                function_operands,
            )?;
            for item in list {
                walk_condition_operand(
                    item,
                    list_index,
                    enforce_reserved,
                    maps,
                    kind,
                    function_operands,
                )?;
            }
            if list.len() > MAX_IN_OPERANDS {
                return Err(validation(kind, &too_many_in_operands(list.len())));
            }
            Ok(())
        }
        Expr::Function { name, args } => walk_condition_function(
            name,
            args,
            list_index,
            enforce_reserved,
            maps,
            kind,
            false,
            function_operands,
        ),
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
/// IN member, or a function operand. With `function_operands`, a call other
/// than `size` is checked as a condition (see [`validate_condition_semantics`]).
fn walk_condition_operand(
    expr: &Expr,
    list_index: Option<&str>,
    enforce_reserved: bool,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    function_operands: bool,
) -> Result<(), DynamoDbError> {
    match expr {
        Expr::Path(path) => check_path_refs(path, list_index, maps, kind, enforce_reserved),
        Expr::Placeholder(name) => check_value_defined(name, maps, kind),
        Expr::Function { name, args } => {
            let operand_position = !function_operands || name == "size";
            walk_condition_function(
                name,
                args,
                list_index,
                enforce_reserved,
                maps,
                kind,
                operand_position,
                function_operands,
            )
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
/// and the operand types. With `function_operands`, an operand of a call
/// other than `size` may be a condition function, as the BOOL its condition
/// gives (see [`validate_condition_semantics`]).
#[allow(clippy::too_many_arguments)]
fn walk_condition_function(
    name: &str,
    args: &[Expr],
    list_index: Option<&str>,
    enforce_reserved: bool,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    operand_position: bool,
    function_operands: bool,
) -> Result<(), DynamoDbError> {
    for arg in args {
        walk_condition_operand(
            arg,
            list_index,
            enforce_reserved,
            maps,
            kind,
            function_operands && name != "size",
        )?;
    }
    check_condition_call_name(name, operand_position, kind)?;
    check_call_operands(
        name,
        args,
        kind,
        |arg| matches!(arg, Expr::Path(_)),
        |arg| match arg {
            Expr::Placeholder(p) => maps.values.get(p),
            _ => None,
        },
        Some(&|arg| operand_code(arg, maps)),
        Some(&|first, second| distinct_first_operand(name, first, [second], maps, kind)),
    )
}

/// The checks on the operands of a condition function call: the operand
/// count, the document path of `attribute_exists` and `attribute_not_exists`,
/// a repeated first operand, the operand types of `begins_with`,
/// `attribute_type` and `size`, and the type name `attribute_type` takes.
/// `is_path` tells whether an operand is a document path, and `value` gives
/// the value of an operand that has one.
///
/// `known_type` gives the type of an operand whose type is known before the
/// item is read (see `operand_code`). With it, `begins_with` refuses the
/// first such operand that is not S or B, the first operand first, and
/// `attribute_type` refuses a second operand that has no value (measured
/// 2026-12-12 in a `ConditionExpression` and a `FilterExpression`). `size`
/// refuses an operand of type N, BOOL or NULL (measured 2026-12-18: a
/// `:value` of each of these types and a `size` call, in a condition, a
/// filter and a key condition, ahead of the operator count). Without
/// it, only the value of the second operand is checked for its type. The
/// `PartiQL` parser refuses a call with it only for `size`, on a call taken
/// as an operand (see `Parser::call_fault`). So the parse keeps a repeat
/// written after `begins_with(1, c)`, where the service refuses the number
/// first (#2164). The semantic pass of the condition a statement is
/// translated into makes the checks with it.
///
/// `distinct_first` refuses the first operand of a function of two operands
/// when the second operand repeats it (see `distinct_first_operand`). The
/// semantic pass gives it. The `PartiQL` parser gives `None`, because a fault
/// found here is a fault of the call there, which `ExecuteStatement` leaves to
/// the semantic pass after the table lookup (see `Parser::call_fault`). The
/// parser keeps a repeat with its own check, which refuses it before the
/// table lookup (see `Parser::refuse_repeated_first_operand`).
pub(crate) fn check_call_operands<'a, T>(
    name: &str,
    args: &'a [T],
    kind: ExpressionKind,
    is_path: impl Fn(&T) -> bool,
    value: impl Fn(&'a T) -> Option<&'a AttributeValue>,
    known_type: Option<&dyn Fn(&'a T) -> Option<&'static str>>,
    distinct_first: Option<&dyn Fn(&'a T, &'a T) -> Result<(), DynamoDbError>>,
) -> Result<(), DynamoDbError> {
    let expected = match name {
        "attribute_exists" | "attribute_not_exists" | "size" => 1,
        _ => 2,
    };
    if args.len() != expected {
        return Err(operand_count_err(kind, name, args.len()));
    }
    if matches!(name, "attribute_exists" | "attribute_not_exists") && !is_path(&args[0]) {
        return Err(requires_document_path(kind, name));
    }
    if expected == 2
        && let Some(distinct_first) = distinct_first
    {
        distinct_first(&args[0], &args[1])?;
    }
    if let Some(known_type) = known_type {
        if name == "begins_with"
            && let Some(code) = args
                .iter()
                .filter_map(known_type)
                .find(|code| !matches!(*code, "S" | "B"))
        {
            return Err(operand_type_err(kind, name, code));
        }
        if name == "attribute_type" && value(&args[1]).is_none() {
            let code = known_type(&args[1]).unwrap_or(ANY_TYPE);
            return Err(operand_type_err(kind, name, code));
        }
        if name == "size"
            && let Some(code) = known_type(&args[0])
            && matches!(code, "N" | "BOOL" | "NULL")
        {
            return Err(operand_type_err(kind, name, code));
        }
    }
    match (name, args.get(1).and_then(value)) {
        ("begins_with", Some(AttributeValue::S(_) | AttributeValue::B(_))) => Ok(()),
        ("attribute_type", Some(AttributeValue::S(type_name))) => {
            const VALID: [&str; 10] = ["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"];
            if VALID.contains(&type_name.as_str()) {
                Ok(())
            } else {
                Err(validation(
                    kind,
                    &format!(
                        "Invalid attribute type name found; type: {type_name}, valid types: {{S,SS,N,NS,B,BS,BOOL,NULL,L,M}}"
                    ),
                ))
            }
        }
        ("begins_with" | "attribute_type", Some(other)) => {
            Err(operand_type_err(kind, name, attribute_type_code(other)))
        }
        _ => Ok(()),
    }
}

/// The type code of an operand whose type is known before the item is read:
/// a `:value`'s own type, `N` for a `size` call, and BOOL for another call,
/// which the walk takes only with `function_operands`. A document path may
/// hold any type.
fn operand_code(arg: &Expr, maps: &ExpressionMaps) -> Option<&'static str> {
    match arg {
        Expr::Placeholder(p) => maps.values.get(p).map(attribute_type_code),
        Expr::Function { name, .. } if name == "size" => Some("N"),
        Expr::Function { .. } => Some("BOOL"),
        _ => None,
    }
}
