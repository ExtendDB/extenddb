// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The operand-type check on ordering comparisons.
//!
//! An ordering operator (`<`, `<=`, `>`, `>=`, `BETWEEN`) refuses a value
//! operand whose type has no ordering: anything but `S`, `N` and `B`. The
//! service applies the rule to the statement itself, so it answers before the
//! table is resolved, and the message is the bare sentence with no expression
//! prefix (measured 2026-11-02). A document path is not checked: its type is
//! only known per item.

use crate::types::AttributeValue;

use super::ast::{CompareOp, Operand, Statement, WhereExpr};

/// Check every ordering comparison in the statement's `WHERE` clause. A `?`
/// operand is checked against its bound parameter; a missing parameter is left
/// to the binding step, which reports the count mismatch.
///
/// # Errors
///
/// Returns the service's operand-type message for the first refused operand,
/// left operand before right.
pub fn check_ordering_operands(stmt: &Statement, params: &[AttributeValue]) -> Result<(), String> {
    let where_clause = match stmt {
        Statement::Select(select) | Statement::Exists(select) => select.where_clause.as_ref(),
        Statement::Update(update) => update.where_clause.as_ref(),
        Statement::Delete(delete) => Some(&delete.where_clause),
        Statement::Insert(_) => None,
    };
    let type_of = |index: usize| params.get(index).and_then(unorderable_type);
    match where_clause {
        Some(expr) => check_where(expr, &type_of),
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

/// The unorderable type code of each parameter of a request, by position,
/// for the parser (see [`ordering_fault`]).
pub(super) fn unorderable_types(params: &[AttributeValue]) -> Vec<Option<&'static str>> {
    params.iter().map(unorderable_type).collect()
}

/// Whether one predicate holds an operand an ordering operator refuses. The
/// parser asks it of each predicate as it is read, to keep the order of
/// the statement: a refused operand written at or before a repeated first
/// operand is the refusal the service gives (measured 2026-12-08). `types`
/// gives the unorderable type of a parameter by index. A call other than
/// `size` is a BOOL there, which the condition's checks refuse once the
/// table is read (measured 2026-12-13: `c < attribute_exists(x) AND b =
/// contains(a, a)` names `<` and BOOL).
pub(super) fn ordering_fault(
    expr: &WhereExpr,
    types: &dyn Fn(usize) -> Option<&'static str>,
) -> bool {
    let operands: &[&Operand] = match expr {
        WhereExpr::Compare(left, op, right) if ordering_symbol(*op).is_some() => &[left, right],
        WhereExpr::Between(value, low, high) => &[value, low, high],
        _ => &[],
    };
    check_where(expr, types).is_err()
        || operands
            .iter()
            .any(|operand| matches!(operand, Operand::Function(name, _) if name != "size"))
}

fn check_where(
    expr: &WhereExpr,
    params: &dyn Fn(usize) -> Option<&'static str>,
) -> Result<(), String> {
    match expr {
        WhereExpr::Compare(left, op, right) => {
            if let Some(symbol) = ordering_symbol(*op) {
                check_operand(left, symbol, params)?;
                check_operand(right, symbol, params)?;
            }
            Ok(())
        }
        WhereExpr::Between(value, low, high) => {
            check_operand(value, "BETWEEN", params)?;
            check_operand(low, "BETWEEN", params)?;
            check_operand(high, "BETWEEN", params)
        }
        WhereExpr::And(left, right) | WhereExpr::Or(left, right) => {
            check_where(left, params)?;
            check_where(right, params)
        }
        WhereExpr::Not(inner) | WhereExpr::ComparedWithBoolean(inner, _) => {
            check_where(inner, params)
        }
        WhereExpr::In(..)
        | WhereExpr::BeginsWith(..)
        | WhereExpr::Contains(..)
        | WhereExpr::AttributeType(..)
        | WhereExpr::Function(..)
        | WhereExpr::IsMissing(..)
        | WhereExpr::IsType(..) => Ok(()),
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

fn check_operand(
    operand: &Operand,
    symbol: &str,
    params: &dyn Fn(usize) -> Option<&'static str>,
) -> Result<(), String> {
    let type_code = match operand {
        Operand::Literal(value) => unorderable_type(value),
        Operand::Parameter(index) => params(*index),
        Operand::Path(_) | Operand::Arith(..) | Operand::Function(..) => None,
    };
    let Some(type_code) = type_code else {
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
    fn the_left_operand_is_reported_first() {
        let params = [AttributeValue::Null, AttributeValue::Bool(true)];
        let err = check("SELECT * FROM \"t\" WHERE ? < ?", &params).unwrap_err();
        assert!(err.ends_with("operand type: NULL"), "{err}");
    }
}
