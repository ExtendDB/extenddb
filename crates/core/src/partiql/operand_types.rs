// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The operand-type check on ordering comparisons, and the bounds of a
//! `BETWEEN`.
//!
//! An ordering operator (`<`, `<=`, `>`, `>=`, `BETWEEN`) refuses a value
//! operand whose type has no ordering: anything but `S`, `N` and `B`. The
//! service applies the rule to the statement itself, so it answers before the
//! table is resolved, and the message is the bare sentence with no expression
//! prefix (measured 2026-11-02). A document path is not checked: its type is
//! only known per item.
//!
//! A `BETWEEN` whose bounds are two values, of two types or with the lower
//! one above the upper one, is refused there too, in the order the
//! statement is written with the operand types, inside `OR` and `NOT` as
//! well (measured 2026-12-16 in SELECT, UPDATE and DELETE, in each request
//! kind, on a table that exists and on one that does not).

use crate::expression::{
    ExpressionKind, attribute_type_code, between_bounds_fault, check_call_operands,
};
use crate::types::AttributeValue;

use super::ast::{CompareOp, Operand, Statement, WhereExpr};

/// Check every ordering comparison in the statement's `WHERE` clause. A `?`
/// operand is checked against its bound parameter; a missing parameter is left
/// to the binding step, which reports the count mismatch.
///
/// # Errors
///
/// Returns the service's message for the first refused operand, left operand
/// before right, or for the first `BETWEEN` whose bounds are refused.
pub fn check_ordering_operands(stmt: &Statement, params: &[AttributeValue]) -> Result<(), String> {
    let where_clause = match stmt {
        Statement::Select(select) | Statement::Exists(select) => select.where_clause.as_ref(),
        Statement::Update(update) => update.where_clause.as_ref(),
        Statement::Delete(delete) => Some(&delete.where_clause),
        Statement::Insert(_) => None,
    };
    match where_clause {
        Some(expr) => check_where(expr, params, &mut true),
        None => Ok(()),
    }
}

/// The type code of a value that has no ordering, or `None` for `S`, `N` and
/// `B`.
fn unorderable_type(value: &AttributeValue) -> Option<&'static str> {
    match value {
        AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_) => None,
        AttributeValue::Bool(_) => Some("BOOL"),
        AttributeValue::Null => Some("NULL"),
        AttributeValue::L(_) => Some("L"),
        AttributeValue::M(_) => Some("M"),
        AttributeValue::SS(_) => Some("SS"),
        AttributeValue::NS(_) => Some("NS"),
        AttributeValue::BS(_) => Some("BS"),
    }
}

/// Whether one predicate holds an operand an ordering operator refuses, or
/// is a `BETWEEN` whose bounds are refused. The parser asks it of each
/// predicate as it is read, to keep the order of the statement: a refused
/// operand written at or before a repeated first operand is the refusal the
/// service gives (measured 2026-12-08), and so are refused bounds (measured
/// 2026-12-16). `params` are the request's parameters. A call other than
/// `size` is a BOOL there, which the condition's checks refuse once the
/// table is read (measured 2026-12-13: `c < attribute_exists(x) AND b =
/// contains(a, a)` names `<` and BOOL).
pub(super) fn ordering_fault(expr: &WhereExpr, params: &[AttributeValue]) -> bool {
    let operands: &[&Operand] = match expr {
        WhereExpr::Compare(left, op, right) if ordering_symbol(*op).is_some() => &[left, right],
        WhereExpr::Between(value, low, high) => &[value, low, high],
        _ => &[],
    };
    check_where(expr, params, &mut true).is_err()
        || operands
            .iter()
            .any(|operand| matches!(operand, Operand::Function(name, _) if name != "size"))
}

/// The walk of [`check_ordering_operands`]. `bounds_checked` is cleared at
/// the first call that the checks of the condition after the table lookup
/// refuse (see [`refused_call`]). The bounds of a `BETWEEN` after it are
/// left to those checks, which run in the order the condition is written
/// and report the call first (measured 2026-12-16: `begins_with(z, 1)` and
/// `attribute_type(z, 'XX')` written before refused bounds are named, and
/// bounds written after `begins_with(z, 'z')`, `size(z) = 2` or
/// `attribute_exists(z)` are refused on a table that does not exist).
///
/// shortcut: a statement with such a call gets `ResourceNotFoundException` on
/// a table that does not exist, where the service names the call (in
/// `ExecuteStatement` and `BatchExecuteStatement`, and in `ExecuteTransaction`
/// when the parse does not refuse the call); upgrade when the checks of a
/// call run before the table lookup (#2132).
fn check_where(
    expr: &WhereExpr,
    params: &[AttributeValue],
    bounds_checked: &mut bool,
) -> Result<(), String> {
    match expr {
        WhereExpr::Compare(left, op, right) => {
            let symbol = ordering_symbol(*op);
            note_calls([left, right], symbol.is_some(), params, bounds_checked);
            if let Some(symbol) = symbol {
                check_operand(left, symbol, params)?;
                check_operand(right, symbol, params)?;
            }
            Ok(())
        }
        WhereExpr::Between(value, low, high) => {
            note_calls([value, low, high], true, params, bounds_checked);
            check_operand(value, "BETWEEN", params)?;
            check_operand(low, "BETWEEN", params)?;
            check_operand(high, "BETWEEN", params)?;
            match (low.value_in(params), high.value_in(params)) {
                (Some(low), Some(high)) if *bounds_checked => {
                    between_bounds_fault(low, high, None, None).map_or(Ok(()), Err)
                }
                _ => Ok(()),
            }
        }
        WhereExpr::And(left, right) | WhereExpr::Or(left, right) => {
            check_where(left, params, bounds_checked)?;
            check_where(right, params, bounds_checked)
        }
        WhereExpr::Not(inner) | WhereExpr::ComparedWithBoolean(inner, _) => {
            check_where(inner, params, bounds_checked)
        }
        WhereExpr::In(value, items) => {
            note_calls(
                std::iter::once(value).chain(items),
                false,
                params,
                bounds_checked,
            );
            Ok(())
        }
        WhereExpr::BeginsWith(first, other) => {
            *bounds_checked &= !refused_call("begins_with", &[first, other], params, false);
            Ok(())
        }
        WhereExpr::AttributeType(first, other) => {
            *bounds_checked &= !refused_call("attribute_type", &[first, other], params, false);
            Ok(())
        }
        // The parse refuses an `attribute_exists` or `attribute_not_exists`
        // predicate with an operand count or an operand the checks refuse,
        // and every other call that stands as a predicate, so no call here
        // is refused.
        WhereExpr::Function(..)
        | WhereExpr::Contains(..)
        | WhereExpr::IsMissing(..)
        | WhereExpr::IsType(..) => Ok(()),
    }
}

/// Clear `bounds_checked` at a call among `operands` that the checks after
/// the table lookup refuse. `ordering` tells whether an ordering operator
/// takes the operands.
fn note_calls<'o>(
    operands: impl IntoIterator<Item = &'o Operand>,
    ordering: bool,
    params: &[AttributeValue],
    bounds_checked: &mut bool,
) {
    for operand in operands {
        if let Operand::Function(name, args) = operand {
            let args: Vec<&Operand> = args.iter().collect();
            *bounds_checked &= !refused_call(name, &args, params, ordering);
        }
    }
}

/// Whether the checks of the condition after the table lookup refuse the
/// call `name(args)`: a call other than `size` that an ordering operator
/// takes (`ordering`), which is a BOOL there; a call with a call other than
/// `size`, or a refused `size` call, among its operands, which those checks
/// refuse for the inner call (measured 2026-12-16: the service refuses
/// `size(attribute_exists(z))` for its BOOL operand before the bounds after
/// it); or a call whose operands [`check_call_operands`] refuses, with the
/// type of each literal and parameter known. A call operand that reaches
/// `check_call_operands` is then a `size` call, whose type is N, as
/// `operand_code` in the semantic pass reads it.
fn refused_call(name: &str, args: &[&Operand], params: &[AttributeValue], ordering: bool) -> bool {
    let refused_operand = |arg: &&Operand| match arg {
        Operand::Function(call, inner) => {
            let inner: Vec<&Operand> = inner.iter().collect();
            call != "size" || refused_call(call, &inner, params, false)
        }
        _ => false,
    };
    (ordering && name != "size")
        || args.iter().any(refused_operand)
        || statement_call_fault(name, args, params, true).is_some()
}

/// The fault [`check_call_operands`] finds in the call `name(args)` of a
/// statement, without the prefix that names a condition expression. With
/// `typed`, the type of each literal, parameter and `size` call is known
/// (see [`operand_code`]).
pub(super) fn statement_call_fault(
    name: &str,
    args: &[&Operand],
    params: &[AttributeValue],
    typed: bool,
) -> Option<String> {
    let known_type: &dyn Fn(&&Operand) -> Option<&'static str> = &|arg| operand_code(arg, params);
    let fault = check_call_operands(
        name,
        args,
        ExpressionKind::Condition,
        |arg| matches!(arg, Operand::Path(_)),
        |arg| arg.value_in(params),
        typed.then_some(known_type),
        None,
    )
    .err()?;
    let prefix = format!("Invalid {}: ", ExpressionKind::Condition);
    let message = fault.message();
    Some(super::statement_refusal(
        message.strip_prefix(&prefix).unwrap_or(message),
    ))
}

/// The type code of an operand whose type is known before the item is read,
/// for [`check_call_operands`]: the type of a literal or of the parameter
/// `params` binds a `?` to, and N for a `size` call. A path may hold any
/// type.
pub(super) fn operand_code(arg: &Operand, params: &[AttributeValue]) -> Option<&'static str> {
    match arg {
        Operand::Function(name, _) => (name == "size").then_some("N"),
        arg => arg.value_in(params).map(attribute_type_code),
    }
}

/// The operator as the message names it, or `None` for `=` and `<>`, which
/// accept every type.
fn ordering_symbol(op: CompareOp) -> Option<&'static str> {
    match op {
        CompareOp::Lt => Some("<"),
        CompareOp::Le => Some("<="),
        CompareOp::Gt => Some(">"),
        CompareOp::Ge => Some(">="),
        CompareOp::Eq | CompareOp::Ne => None,
    }
}

fn check_operand(operand: &Operand, symbol: &str, params: &[AttributeValue]) -> Result<(), String> {
    let Some(type_code) = operand.value_in(params).and_then(unorderable_type) else {
        return Ok(());
    };
    Err(format!(
        "Incorrect operand type for operator or function; operator or function: {symbol}, \
         operand type: {type_code}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partiql::parse;

    fn check(sql: &str, params: &[AttributeValue]) -> Result<(), String> {
        check_ordering_operands(&parse(sql).unwrap(), params)
    }

    #[test]
    fn each_ordering_operator_is_named_as_written() {
        for op in ["<", "<=", ">", ">="] {
            let sql = format!("SELECT pk FROM \"t\" WHERE pk = ? AND val {op} ?");
            let params = [
                AttributeValue::S("k".to_owned()),
                AttributeValue::Bool(true),
            ];
            assert_eq!(
                check(&sql, &params),
                Err(format!(
                    "Incorrect operand type for operator or function; operator or function: \
                     {op}, operand type: BOOL"
                ))
            );
        }
    }

    #[test]
    fn between_names_itself() {
        let params = [AttributeValue::Bool(true), AttributeValue::Bool(false)];
        let err = check("SELECT * FROM \"t\" WHERE val BETWEEN ? AND ?", &params).unwrap_err();
        assert!(
            err.ends_with("operator or function: BETWEEN, operand type: BOOL"),
            "{err}"
        );
    }

    #[test]
    fn every_unordered_type_is_refused_and_ordered_types_pass() {
        let unordered = [
            (AttributeValue::Null, "NULL"),
            (AttributeValue::L(Vec::new()), "L"),
            (AttributeValue::M(std::collections::BTreeMap::new()), "M"),
            (AttributeValue::SS(["a".to_owned()].into()), "SS"),
            (AttributeValue::NS(["1".to_owned()].into()), "NS"),
            (AttributeValue::BS([vec![1u8]].into()), "BS"),
        ];
        for (value, code) in unordered {
            let err = check("SELECT * FROM \"t\" WHERE val < ?", &[value]).unwrap_err();
            assert!(err.ends_with(&format!("operand type: {code}")), "{err}");
        }
        for value in [
            AttributeValue::S("a".to_owned()),
            AttributeValue::N("1".to_owned()),
            AttributeValue::B(vec![1]),
        ] {
            assert_eq!(check("SELECT * FROM \"t\" WHERE val < ?", &[value]), Ok(()));
        }
    }

    #[test]
    fn equality_paths_and_missing_parameters_are_left_alone() {
        let flag = [AttributeValue::Bool(true)];
        assert_eq!(check("SELECT * FROM \"t\" WHERE val = ?", &flag), Ok(()));
        assert_eq!(check("SELECT * FROM \"t\" WHERE val <> ?", &flag), Ok(()));
        assert_eq!(check("SELECT * FROM \"t\" WHERE a < b", &[]), Ok(()));
        assert_eq!(check("SELECT * FROM \"t\" WHERE a < ?", &[]), Ok(()));
    }

    #[test]
    fn literals_writes_and_nested_conditions_are_checked() {
        assert!(check("SELECT * FROM \"t\" WHERE pk = 'a' AND val > true", &[]).is_err());
        let flag = [AttributeValue::Bool(true)];
        assert!(check("UPDATE \"t\" SET a = 1 WHERE pk = 'a' AND val < ?", &flag).is_err());
        assert!(check("DELETE FROM \"t\" WHERE pk = 'a' AND NOT (val >= ?)", &flag).is_err());
        assert!(check("SELECT * FROM \"t\" WHERE pk = 'a' OR val <= ?", &flag).is_err());
    }

    #[test]
    fn between_bounds_are_checked_in_written_order_with_the_operand_types() {
        const TYPES: &str = "The BETWEEN operator requires same data type for lower and upper \
                             bounds; lower bound operand: AttributeValue: {N:1}, upper bound \
                             operand: AttributeValue: {S:b}";
        const ORDER: &str = "The BETWEEN operator requires upper bound to be greater than or \
                             equal to lower bound; lower bound operand: AttributeValue: {N:9}, \
                             upper bound operand: AttributeValue: {N:1}";
        const BOOL: &str = "Incorrect operand type for operator or function; operator or \
                            function: >, operand type: BOOL";
        let mixed = [
            AttributeValue::N("1".to_owned()),
            AttributeValue::S("b".to_owned()),
        ];
        for (sql, params, expected) in [
            (
                "SELECT * FROM \"t\" WHERE y = 2 OR y BETWEEN 1 AND 'b'",
                &[][..],
                Err(TYPES),
            ),
            (
                "SELECT * FROM \"t\" WHERE NOT (y BETWEEN 9 AND 1)",
                &[][..],
                Err(ORDER),
            ),
            (
                "SELECT * FROM \"t\" WHERE y NOT BETWEEN 9 AND 1",
                &[][..],
                Err(ORDER),
            ),
            (
                "SELECT * FROM \"t\" WHERE y BETWEEN ? AND ?",
                &mixed[..],
                Err(TYPES),
            ),
            (
                "UPDATE \"t\" SET a = 1 WHERE pk = 'a' AND y BETWEEN 9 AND 1",
                &[][..],
                Err(ORDER),
            ),
            (
                "DELETE FROM \"t\" WHERE pk = 'a' AND y BETWEEN 1 AND 'b'",
                &[][..],
                Err(TYPES),
            ),
            (
                "SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 'b' AND x > true",
                &[][..],
                Err(TYPES),
            ),
            (
                "SELECT * FROM \"t\" WHERE x > true AND y BETWEEN 1 AND 'b'",
                &[][..],
                Err(BOOL),
            ),
            (
                "SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 'b' AND begins_with(z, 1)",
                &[][..],
                Err(TYPES),
            ),
            // After a call that the checks of the condition refuse, the
            // bounds are left to those checks.
            (
                "SELECT * FROM \"t\" WHERE begins_with(z, 1) AND y BETWEEN 1 AND 'b'",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE attribute_type(z, 'XX') AND y BETWEEN 1 AND 'b'",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE c < attribute_exists(x) AND y BETWEEN 1 AND 'b'",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(z, z) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(1) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(size(z)) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE y BETWEEN 1 AND size(z, z) AND w BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE y IN (size(z, z), 2) AND w BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE begins_with(z, size(z)) AND y BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(attribute_exists(z)) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(size(z, z)) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(z) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Err(ORDER),
            ),
            (
                "SELECT * FROM \"t\" WHERE begins_with(z, 'z') AND y BETWEEN 1 AND 'b'",
                &[][..],
                Err(TYPES),
            ),
            (
                "SELECT * FROM \"t\" WHERE attribute_exists(z) AND y BETWEEN 9 AND 1",
                &[][..],
                Err(ORDER),
            ),
            (
                "SELECT * FROM \"t\" WHERE y BETWEEN 1 AND 9",
                &[][..],
                Ok(()),
            ),
            (
                "SELECT * FROM \"t\" WHERE y BETWEEN a AND 'b'",
                &[][..],
                Ok(()),
            ),
        ] {
            assert_eq!(check(sql, params), expected.map_err(str::to_owned), "{sql}");
        }
    }

    #[test]
    fn an_unknown_type_name_lists_the_types_in_the_statement_order() {
        let Statement::Select(select) =
            parse("SELECT * FROM \"t\" WHERE attribute_type(a, 'X')").unwrap()
        else {
            panic!("a SELECT");
        };
        let Some(WhereExpr::AttributeType(first, other)) = select.where_clause else {
            panic!("an attribute_type predicate");
        };
        assert_eq!(
            statement_call_fault("attribute_type", &[&first, &other], &[], true).as_deref(),
            Some(
                "Invalid attribute type name found; type: X, valid types: \
                 {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
            )
        );
    }

    #[test]
    fn a_type_name_that_holds_the_expression_list_is_echoed_as_sent() {
        let Statement::Select(select) = parse(
            "SELECT * FROM \"t\" WHERE attribute_type(a, 'valid types: \
             {S,SS,N,NS,B,BS,BOOL,NULL,L,M}')",
        )
        .unwrap() else {
            panic!("a SELECT");
        };
        let Some(WhereExpr::AttributeType(first, other)) = select.where_clause else {
            panic!("an attribute_type predicate");
        };
        assert_eq!(
            statement_call_fault("attribute_type", &[&first, &other], &[], true).as_deref(),
            Some(
                "Invalid attribute type name found; type: valid types: \
                 {S,SS,N,NS,B,BS,BOOL,NULL,L,M}, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
            )
        );
    }

    #[test]
    fn the_left_operand_is_reported_first() {
        let params = [AttributeValue::Null, AttributeValue::Bool(true)];
        let err = check("SELECT * FROM \"t\" WHERE ? < ?", &params).unwrap_err();
        assert!(err.ends_with("operand type: NULL"), "{err}");
    }
}
