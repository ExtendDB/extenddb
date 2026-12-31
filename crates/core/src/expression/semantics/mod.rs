// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Semantic validation of parsed `UpdateExpression` and `ConditionExpression`
//! trees, run after the grammar pass and before any table is read.
//!
//! Amazon DynamoDB reports every syntax error first, then walks the parsed
//! tree once, in expression order, checking each node after its operands
//! (a post-order walk), and only then checks overlapping paths and unused
//! names and values. The order of the messages below was measured against
//! the service on 2026-10-14; each rule names the request that pinned it.
//!
//! Update expression, per node:
//! - a document path: its elements in written order, each a bare reserved
//!   word first (when `enforce_reserved_keywords` is on), then its `#name`
//!   defined, and every list index is at most 2147483647 (`SET out.#u = :n`
//!   reports `out`, `SET #u.out = :n` reports `#u`; measured
//!   2026-12-13: `SET #n[2147483648] = :v` reports `#n`, `SET
//!   l[2147483648].#n = :v` reports the index, and `SET a = :w,
//!   l[2147483648] = :v` reports `:w`);
//! - a `:value` placeholder: defined;
//! - `+` and `-`: after both operands, a placeholder operand must be a
//!   number (`SET a = :s + :n` with a string `:s`);
//! - a function call: after its operands, `list_append` may not be an
//!   operand of a function or of `+`/`-` (`if_not_exists(list_append(:a,
//!   :b), :v)`); the name must be `if_not_exists` or `list_append` in that
//!   case (`IF_NOT_EXISTS(x, :v)` is refused); a condition function is
//!   refused by name (`SET x = size(x)`); both take two operands; the first
//!   operand of `if_not_exists` is a document path and is not repeated among
//!   the other operands once each `#name` is resolved (measured 2026-12-24:
//!   `if_not_exists(b, b, b)` reports the count, `if_not_exists(name, name)`
//!   the reserved word); a placeholder operand of `list_append` is a list;
//! - an `ADD` or `DELETE` action: after the path and the placeholder, the
//!   value is a number or a set for `ADD` and a set for `DELETE`;
//! - a section: after its actions, the keyword may not have appeared before
//!   (`SET a = :v SET b = :q` reports `:q`, `SET a = :v SET b = :v ADD n :s`
//!   reports the repeated `SET`).
//!
//! Condition expression, per node:
//! - a document path: as in an update expression (measured 2026-12-13:
//!   `foo(a) AND l[2147483648] = :v` reports `foo`), except that a bare
//!   reserved word is checked only for a key condition;
//! - operands of a comparison, `BETWEEN`, or `IN` are walked first; a
//!   function in operand position must be `size`, and `size` in condition
//!   position is refused (`attribute_exists(pk) = :v`, `size(pk)`);
//! - an `IN`: after its operands, at most 100 of them, counted as written
//!   (measured 2026-12-15: 101 operands are refused with the count, after an
//!   undefined name before the list and an undefined value in it, and before
//!   an undefined name after it);
//! - a function call: after its operands, the name must be one of the six
//!   condition functions as written (`ATTRIBUTE_EXISTS(pk)` is refused),
//!   `if_not_exists` and `list_append` are refused by name, the operand count
//!   is fixed per function, `attribute_exists` and `attribute_not_exists`
//!   take a document path (`attribute_type(:v, :t)` is accepted), a `:value`
//!   operand of `begins_with` is a string or binary and a `size` call operand
//!   is refused as a number, the first operand checked first, the second
//!   operand of `attribute_type` is a `:value` string naming a type (a `size`
//!   call is refused as a number, a document path with the list of every
//!   type), and a `:value` operand of `size` is not a number, a BOOL or a
//!   NULL, and a `size` call operand is refused as a number (measured
//!   2026-12-18: `size(:v) < :l` names `size`);
//! - a comparison or `BETWEEN` with an ordering operator: a placeholder
//!   operand is a string, number, or binary;
//! - a `BETWEEN` with two value bounds, after the operand types: the bounds
//!   are of one type and the lower bound is not above the upper bound
//!   (measured 2026-12-14: `score BETWEEN :hi AND :lo AND a = a` reports the
//!   bounds).
//!
//! A comparison, `BETWEEN` or `IN` after the operand types, and
//! `begins_with`, `contains` or `attribute_type` after the operand count,
//! refuse a first operand that is a document path repeated among the other
//! operands once each `#name` is resolved (`a = a`, `#one = #two`, measured
//! 2026-12-12).

use super::kind::ExpressionKind;
use crate::error::DynamoDbError;

const CONDITION_FUNCTIONS: [&str; 6] = [
    "attribute_exists",
    "attribute_not_exists",
    "attribute_type",
    "begins_with",
    "contains",
    "size",
];

const UPDATE_FUNCTIONS: [&str; 2] = ["if_not_exists", "list_append"];

/// The service's refusal of `name(` in a `KeyConditionExpression` clause
/// (measured 2026-10-27). `size` is a nested operation, the other condition
/// functions are not key condition operators (the message names no function),
/// and any other name, in any case, is not a function (`Begins_With`, `foo`).
/// `begins_with` itself is accepted and never reaches this.
pub(super) fn key_condition_function_refusal(name: &str) -> String {
    if name == "size" {
        "KeyConditionExpressions cannot contain nested operations".to_owned()
    } else if CONDITION_FUNCTIONS.contains(&name) {
        "Invalid operator used in KeyConditionExpression".to_owned()
    } else {
        format!("Invalid function name; function: {name}")
    }
}

/// The refusal of a call in a condition by its name and position alone, the
/// first check on a call after its operands: a name that is not a condition
/// function, `size` in condition position, and the other condition functions
/// in operand position.
pub(super) fn check_condition_call_name(
    name: &str,
    operand_position: bool,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    if !CONDITION_FUNCTIONS.contains(&name) {
        if UPDATE_FUNCTIONS.contains(&name) {
            return Err(errors::validation(
                kind,
                &format!("The function is not allowed in a condition expression; function: {name}"),
            ));
        }
        return Err(errors::invalid_function_name(kind, name));
    }
    if operand_position != (name == "size") {
        return Err(errors::not_allowed_this_way(kind, name));
    }
    Ok(())
}

/// The refusal of a call in a SET value by its name alone: a condition
/// function (`SET x = size(x)`) and any name other than `if_not_exists` and
/// `list_append`.
pub(super) fn check_update_call_name(name: &str) -> Result<(), DynamoDbError> {
    let kind = ExpressionKind::Update;
    if UPDATE_FUNCTIONS.contains(&name) {
        return Ok(());
    }
    if CONDITION_FUNCTIONS.contains(&name) {
        return Err(errors::validation(
            kind,
            &format!("The function is not allowed in an update expression; function: {name}"),
        ));
    }
    Err(errors::invalid_function_name(kind, name))
}

mod condition_rules;
mod errors;
mod refs;
#[cfg(test)]
mod reserved_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod update_distinct_tests;
mod update_rules;

pub(crate) use condition_rules::check_call_operands;
pub use condition_rules::validate_condition_semantics;
pub(in crate::expression) use condition_rules::walk_condition_chunk;
pub(crate) use refs::check_path_refs;
pub(in crate::expression) use refs::check_value_defined;
pub use update_rules::validate_update_semantics;
pub(in crate::expression) use update_rules::walk_update_chunk;
