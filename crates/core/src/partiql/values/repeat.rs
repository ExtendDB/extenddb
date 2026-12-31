// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The repeated first operand of an `if_not_exists` in an UPDATE's SET
//! values, which the service refuses before the table lookup.

use std::ops::ControlFlow;

use crate::partiql::ast::{Operand, UpdateStatement};
use crate::types::AttributeValue;

/// The refusal of the first `if_not_exists` in the SET values whose first
/// operand its second operand repeats, as `if_not_exists(b, b)` or
/// `if_not_exists(m['x'], m.x)`. The service walks the SET values in written
/// order, the operands of a call or of `+` and `-` before it, and reports
/// the repeat or an operand type of `+`, `-` or `list_append` that a literal
/// or a bound `?` gives, whichever it meets first, ahead of the table
/// lookup and the checks of the WHERE key (measured 2026-12-31 in us-east-1
/// in `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`,
/// on a table that exists and on one that does not). An operand type met
/// first is left to the translation, which reports it, so the walk stops
/// there. The walk reads only the values read before the operator count
/// passes its limit.
#[must_use]
pub fn repeated_first_operand(
    update: &UpdateStatement,
    params: &[AttributeValue],
) -> Option<String> {
    let found = update
        .sets
        .iter()
        .take(update.sets_within_operator_limit)
        .try_for_each(|action| repeat_walk(&action.value, params));
    match found {
        ControlFlow::Break(refusal) => refusal,
        ControlFlow::Continue(()) => None,
    }
}

/// `Break(Some(refusal))` at a repeated first operand, `Break(None)` at an
/// operand type fault met before one.
fn repeat_walk(operand: &Operand, params: &[AttributeValue]) -> ControlFlow<Option<String>> {
    match operand {
        Operand::Arith(left, _, right) => {
            repeat_walk(left, params)?;
            repeat_walk(right, params)?;
            if left.not_a_number(params).is_some() || right.not_a_number(params).is_some() {
                return ControlFlow::Break(None);
            }
            ControlFlow::Continue(())
        }
        Operand::Function(name, args) => {
            args.iter().try_for_each(|arg| repeat_walk(arg, params))?;
            match (name.as_str(), args.as_slice()) {
                ("if_not_exists", [Operand::Path(first), Operand::Path(second)])
                    if first == second =>
                {
                    ControlFlow::Break(Some(crate::expression::distinct_first_operand_text(
                        "if_not_exists",
                        &first.printed(),
                    )))
                }
                ("list_append", _)
                    if args.iter().any(|arg| {
                        arg.value_in(params)
                            .is_some_and(|value| !matches!(value, AttributeValue::L(_)))
                    }) =>
                {
                    ControlFlow::Break(None)
                }
                _ => ControlFlow::Continue(()),
            }
        }
        Operand::Literal(_) | Operand::Parameter(_) | Operand::Path(_) => ControlFlow::Continue(()),
    }
}

#[cfg(test)]
mod tests;
