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
//!
//! So are the operand types of a condition function call and the type name
//! of `attribute_type`, in the same order, each call ahead of the operand
//! types of the predicate that takes it (see [`check_call`]).

use crate::expression::{
    ExpressionKind, attribute_type_code, between_bounds_fault, check_call_operands,
};
use crate::types::AttributeValue;

use super::ast::{CompareOp, Operand, Statement, WhereExpr};

/// Check every ordering comparison and every condition function call in the
/// statement's `WHERE` clause. A `?` operand is checked against its bound
/// parameter; a missing parameter is left to the binding step, which reports
/// the count mismatch.
///
/// # Errors
///
/// Returns the service's message for the first refused call or operand, left
/// operand before right, or for the first `BETWEEN` whose bounds are refused.
pub fn check_ordering_operands(stmt: &Statement, params: &[AttributeValue]) -> Result<(), String> {
    let where_clause = match stmt {
        Statement::Select(select) | Statement::Exists(select) => select.where_clause.as_ref(),
        Statement::Update(update) => update.where_clause.as_ref(),
        Statement::Delete(delete) => Some(&delete.where_clause),
        Statement::Insert(_) => None,
    };
    match where_clause {
        Some(expr) => check_where(expr, params, &mut false),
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

/// Whether one predicate holds an operand an ordering operator refuses, a
/// call that [`check_call`] refuses, or is a `BETWEEN` whose bounds are
/// refused. The parser asks it of each predicate as it is read, to keep the
/// order of the statement: a refused operand written at or before a
/// repeated first operand is the refusal the service gives (measured
/// 2026-12-08), and so are refused bounds (measured 2026-12-16) and a
/// refused call (measured 2026-12-13: `begins_with(1, c) AND d = d` names
/// `begins_with` and N). `params` are the request's parameters. A call
/// other than `size` is a BOOL there, which the condition's checks refuse
/// once the table is read (measured 2026-12-13: `c < attribute_exists(x)
/// AND b = contains(a, a)` names `<` and BOOL).
pub(super) fn ordering_fault(expr: &WhereExpr, params: &[AttributeValue]) -> bool {
    let operands: &[&Operand] = match expr {
        WhereExpr::Compare(left, op, right) if ordering_symbol(*op).is_some() => &[left, right],
        WhereExpr::Between(value, low, high) => &[value, low, high],
        _ => &[],
    };
    check_where(expr, params, &mut false).is_err()
        || operands
            .iter()
            .any(|operand| matches!(operand, Operand::Function(name, _) if name != "size"))
}

/// The walk of [`check_ordering_operands`], in the order the condition is
/// written. The calls among the operands of a predicate are checked ahead
/// of the operand types of the predicate (measured 2026-12-18: `[1] <
/// size(1)` and `size(true) < [1]` name `size`, #2479).
///
/// `deferred` is set at the first call whose refusal is left to the checks
/// of the condition after the table lookup (see [`check_call`]). The calls
/// and the bounds of a `BETWEEN` after it are left to those checks too,
/// which run in the order the condition is written and report that call
/// first (measured 2026-12-16: `c < attribute_exists(x)` and `size(z, z) =
/// 1` written before refused bounds are named, and bounds written after
/// `begins_with(z, 'z')`, `size(z) = 2` or `attribute_exists(z)` are
/// refused on a table that does not exist).
///
/// shortcut: a statement with such a call gets `ResourceNotFoundException` on
/// a table that does not exist, where the service names the call (in
/// `ExecuteStatement` and `BatchExecuteStatement`, and in `ExecuteTransaction`
/// when the parse does not refuse the call); upgrade when the operand count,
/// the document path and the BOOL type of a call are checked before the
/// table lookup (#1407, #1415).
fn check_where(
    expr: &WhereExpr,
    params: &[AttributeValue],
    deferred: &mut bool,
) -> Result<(), String> {
    match expr {
        WhereExpr::Compare(left, op, right) => {
            let symbol = ordering_symbol(*op);
            check_calls([left, right], symbol.is_some(), params, deferred)?;
            if let Some(symbol) = symbol {
                check_operand(left, symbol, params)?;
                check_operand(right, symbol, params)?;
            }
            Ok(())
        }
        WhereExpr::Between(value, low, high) => {
            check_calls([value, low, high], true, params, deferred)?;
            check_operand(value, "BETWEEN", params)?;
            check_operand(low, "BETWEEN", params)?;
            check_operand(high, "BETWEEN", params)?;
            match (low.value_in(params), high.value_in(params)) {
                (Some(low), Some(high)) if !*deferred => {
                    between_bounds_fault(low, high, None, None).map_or(Ok(()), Err)
                }
                _ => Ok(()),
            }
        }
        WhereExpr::And(left, right) | WhereExpr::Or(left, right) => {
            check_where(left, params, deferred)?;
            check_where(right, params, deferred)
        }
        WhereExpr::Not(inner) | WhereExpr::ComparedWithBoolean(inner, _) => {
            check_where(inner, params, deferred)
        }
        WhereExpr::In(value, items) => {
            check_calls(std::iter::once(value).chain(items), false, params, deferred)
        }
        WhereExpr::BeginsWith(first, other) => {
            check_call("begins_with", &[first, other], params, false, deferred)
        }
        WhereExpr::AttributeType(first, other) => {
            check_call("attribute_type", &[first, other], params, false, deferred)
        }
        WhereExpr::Contains(first, other) => {
            check_call("contains", &[first, other], params, false, deferred)
        }
        // The parse refuses an `attribute_exists` or `attribute_not_exists`
        // predicate with an operand count or an operand the checks refuse,
        // and every other call that stands as a predicate, so no call here
        // is refused.
        WhereExpr::Function(..) | WhereExpr::IsMissing(..) | WhereExpr::IsType(..) => Ok(()),
    }
}

/// Check each call among `operands` (see [`check_call`]). `ordering` tells
/// whether an ordering operator takes the operands.
fn check_calls<'o>(
    operands: impl IntoIterator<Item = &'o Operand>,
    ordering: bool,
    params: &[AttributeValue],
    deferred: &mut bool,
) -> Result<(), String> {
    for operand in operands {
        if let Operand::Function(name, args) = operand {
            let args: Vec<&Operand> = args.iter().collect();
            check_call(name, &args, params, ordering, deferred)?;
        }
    }
    Ok(())
}

/// Check the call `name(args)` as the checks of the condition after the
/// table lookup do, the calls among its operands first: with
/// [`check_call_operands`], and the type of each literal, parameter and
/// `size` call known (see [`operand_code`]). The service refuses such a
/// call before it looks up the table (measured 2026-12-12: `pk =
/// attribute_type(a, 'X')` and `pk = begins_with(a, 1)` on a table that
/// does not exist, #2132), so ahead of a key attribute in the filter of a
/// read by key (measured 2026-12-12 and 2026-12-18: `begins_with(a, 1)` and
/// `size(size(a)) = 1` beside `samesk = sk`, #2126).
///
/// Once `deferred` is set the call is left to those checks. It is set, and
/// the call left to them, for a call other than `size` that an ordering
/// operator takes (`ordering`), which is a BOOL there; for a call with a
/// call other than `size` among its operands (measured 2026-12-16: the
/// service refuses `size(attribute_exists(z))` for its BOOL operand); and
/// for a call with an operand count or a document path that
/// `check_call_operands` refuses.
fn check_call(
    name: &str,
    args: &[&Operand],
    params: &[AttributeValue],
    ordering: bool,
    deferred: &mut bool,
) -> Result<(), String> {
    *deferred |= ordering && name != "size";
    for arg in args {
        let Operand::Function(call, inner) = arg else {
            continue;
        };
        if *deferred || call != "size" {
            *deferred = true;
            return Ok(());
        }
        let inner: Vec<&Operand> = inner.iter().collect();
        check_call(call, &inner, params, false, deferred)?;
    }
    // With no value and no type to read, the check refuses an operand count
    // and a document path alone.
    if *deferred
        || check_call_operands(
            name,
            args,
            ExpressionKind::Condition,
            |arg| matches!(arg, Operand::Path(_)),
            |_| None,
            None,
            None,
        )
        .is_err()
    {
        *deferred = true;
        return Ok(());
    }
    // The parse refuses a repeated first operand, which comes ahead of the
    // operand types (measured 2026-12-08: `attribute_type(a, a)` names the
    // repeat; see `Parser::refuse_repeated_first_operand`).
    if matches!(args, [first, second] if matches!(first, Operand::Path(_)) && first == second) {
        return Ok(());
    }
    statement_call_fault(name, args, params, true).map_or(Ok(()), Err)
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

    const BEGINS_WITH: &str = "Incorrect operand type for operator or function; operator or \
                               function: begins_with, operand type: N";
    const SIZE: &str = "Incorrect operand type for operator or function; operator or function: \
                        size, operand type: N";

    fn check(sql: &str, params: &[AttributeValue]) -> Result<(), String> {
        check_ordering_operands(&parse(sql).unwrap(), params)
    }

    /// Conditions with a call, the parameters, and the answer of the checks
    /// before the table lookup (measured 2026-12-12 for #2132 and #2126,
    /// 2026-12-18 for the `size` rows and #2479; the refused rows again on
    /// 2026-12-18, those of #2132 and #2126 also on a table that does not
    /// exist). A key attribute in the filter (`samesk = sk`) is refused after
    /// the table lookup, so the call is refused first. The rows that end in
    /// `Ok(())` give the answer of these checks, not a measured one.
    #[test]
    #[allow(clippy::too_many_lines)] // one data table
    fn a_call_is_refused_in_written_order_ahead_of_the_operands_of_its_predicate() {
        let list = [AttributeValue::L(vec![AttributeValue::N("1".to_owned())])];
        for (condition, params, expected) in [
            (
                "pk = attribute_type(a, 'X')",
                &[][..],
                // The service lists the valid types in another order (#1040).
                Err("Invalid attribute type name found; type: X, valid types: \
                     {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"),
            ),
            ("pk = begins_with(a, 1)", &[][..], Err(BEGINS_WITH)),
            ("pk = attribute_exists(a)", &[][..], Ok(())),
            (
                "pk = 'p' AND begins_with(a, 1) AND samesk = sk",
                &[][..],
                Err(BEGINS_WITH),
            ),
            (
                "pk = 'p' AND samesk = sk AND begins_with(a, 1)",
                &[][..],
                Err(BEGINS_WITH),
            ),
            (
                "pk = 'p' AND (begins_with(a, 1) OR samesk = sk)",
                &[][..],
                Err(BEGINS_WITH),
            ),
            ("pk = 'p' AND size(size(a)) = 1", &[][..], Err(SIZE)),
            ("pk = 'p' AND size(size(a)) = sk", &[][..], Err(SIZE)),
            (
                "pk = 'p' AND contains(size(size(a)), samesk)",
                &[][..],
                Err(SIZE),
            ),
            (
                "pk = 'p' AND contains(size(size(a)), sk)",
                &[][..],
                Err(SIZE),
            ),
            (
                "size(true) < [1]",
                &[][..],
                Err(
                    "Incorrect operand type for operator or function; operator or function: \
                     size, operand type: BOOL",
                ),
            ),
            ("size(1) < [1]", &[][..], Err(SIZE)),
            ("[1] < size(1)", &[][..], Err(SIZE)),
            ("size(size(s)) < [1]", &[][..], Err(SIZE)),
            ("size(1) < ?", &list[..], Err(SIZE)),
            // So are the calls among the operands of a BETWEEN (measured
            // 2026-12-19).
            ("[1] BETWEEN size(1) AND 2", &[][..], Err(SIZE)),
            ("y BETWEEN size(1) AND [1]", &[][..], Err(SIZE)),
            ("true BETWEEN 1 AND size(1)", &[][..], Err(SIZE)),
            (
                "c IN [begins_with(1, c), size(1)]",
                &[][..],
                Err(BEGINS_WITH),
            ),
            ("size(1) = begins_with(1, c)", &[][..], Err(SIZE)),
            // The calls among the operands of a call come first (measured
            // 2026-12-18).
            ("begins_with(1, size(1))", &[][..], Err(SIZE)),
            ("size(1) = 1 AND b < true", &[][..], Err(SIZE)),
            ("begins_with(1, s) AND s < [1]", &[][..], Err(BEGINS_WITH)),
            ("begins_with(z, 1) AND b < true", &[][..], Err(BEGINS_WITH)),
            // An operand type written before the call comes first (measured
            // 2026-12-18).
            (
                "b < true AND begins_with(z, 1)",
                &[][..],
                Err(
                    "Incorrect operand type for operator or function; operator or function: \
                     <, operand type: BOOL",
                ),
            ),
            // A call whose refusal is left to the checks of the condition
            // leaves a later call to them too.
            (
                "c < attribute_exists(x) AND begins_with(z, 1)",
                &[][..],
                Ok(()),
            ),
            (
                "y BETWEEN attribute_exists(z) AND 2 AND begins_with(z, 1)",
                &[][..],
                Ok(()),
            ),
            (
                "b = attribute_exists(a, b) AND begins_with(z, 1)",
                &[][..],
                Ok(()),
            ),
            (
                "b = attribute_exists(1) AND begins_with(z, 1)",
                &[][..],
                Ok(()),
            ),
            (
                "size(attribute_exists(z)) = 1 AND begins_with(z, 1)",
                &[][..],
                Ok(()),
            ),
            (
                "size(size(z, z)) = 1 AND begins_with(z, 1)",
                &[][..],
                Ok(()),
            ),
        ] {
            let sql = format!("SELECT * FROM \"t\" WHERE {condition}");
            assert_eq!(
                check(&sql, params),
                expected.map_err(str::to_owned),
                "{sql}"
            );
        }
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
            // A call refused for an operand type or a type name, written
            // before the bounds, is named.
            (
                "SELECT * FROM \"t\" WHERE begins_with(z, 1) AND y BETWEEN 1 AND 'b'",
                &[][..],
                Err(BEGINS_WITH),
            ),
            (
                "SELECT * FROM \"t\" WHERE attribute_type(z, 'XX') AND y BETWEEN 1 AND 'b'",
                &[][..],
                // The service lists the valid types in another order (#1040).
                Err("Invalid attribute type name found; type: XX, valid types: \
                     {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(1) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Err(SIZE),
            ),
            (
                "SELECT * FROM \"t\" WHERE size(size(z)) = 1 AND y BETWEEN 9 AND 1",
                &[][..],
                Err(SIZE),
            ),
            (
                "SELECT * FROM \"t\" WHERE begins_with(z, size(z)) AND y BETWEEN 9 AND 1",
                &[][..],
                Err(BEGINS_WITH),
            ),
            // After a call whose refusal is left to the checks of the
            // condition, the bounds are left to those checks.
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
