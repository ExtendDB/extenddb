// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The form of a `TransactWriteItems` member that its token fingerprint
//! hashes: the member's meaning, as the service compares it on a replay.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::{Display, Write as _};

use serde::Deserialize as _;
use serde_json::{Map, Value};
use sha2::{Digest as _, Sha256};

use extenddb_core::expression::{
    Expr, ExpressionMaps, PathElement, UpdateAction, parse_condition_right_nested, resolve_name_ref,
};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::partiql::parser::MAX_OPERATORS;
use extenddb_core::types::AttributeValue;

use crate::expression_helpers::{build_expression_maps, parse_update_expr, tokenize_expression};

const RVOCCF: &str = "ReturnValuesOnConditionCheckFailure";
const NAMES: &str = "ExpressionAttributeNames";
const VALUES: &str = "ExpressionAttributeValues";

/// The fewest levels a condition is parsed to here. The member an
/// `ExecuteTransaction` statement is compared as has the condition that
/// `ExprBuilder::compared` writes, which nests deeper than the statement: a
/// level of `(c AND a = 'x') = TRUE` takes two. It nests at most one level
/// for each `AND`, `OR`, `NOT` and `IS` of the statement's `WHERE`, for each
/// call that is an operand and for each run of comparisons with a boolean,
/// and one more for an `UPDATE`. Each of these is an operator of the
/// `WHERE`, and the statement parse refuses more than [`MAX_OPERATORS`], so
/// the condition nests at most one level more than that. The deepest
/// `UPDATE` of that form, 99 levels, nests 199 (measured 2026-12-17: it
/// replays when sent again with `1.0` for `1`). The member is hashed and
/// never evaluated. Its text is tokenized with the token limit of a
/// translated statement (see `partiql::translation_limits`), and the parse
/// applies no length or operator limit. A member that validation parsed
/// within `max_expression_depth` gives the same tree at a larger limit, so
/// its fingerprint does not change.
const COMPARED_DEPTH: usize = MAX_OPERATORS + 1;

/// The two sides of a node of one chain's operator, or the node itself when
/// it is another kind: the last term of the chain.
type Split = fn(Expr) -> Result<(Expr, Expr), Expr>;

/// Rewrite one member (the object under `Put`, `Update`, `Delete` or
/// `ConditionCheck`) into the form of its meaning. The service replays a
/// retry that differs from the first request only in these ways (measured
/// 2026-12-17, two sends each):
/// - `ReturnValuesOnConditionCheckFailure` `NONE` is no setting.
/// - A number counts by its value (`1`, `1.0` and `1e0`), a binary by its
///   bytes, and the members of a set count in any order, at every level of an
///   item, a key or a value.
/// - An expression counts as parsed: its spacing and its keyword case do not
///   count, a name counts by the attribute it names and a value by what it
///   holds, whatever their placeholders. Names and values with no expression
///   do not count.
/// - The actions of an `UpdateExpression` count in any order.
/// - An `AND` or `OR` chain counts as nested from the right: `a AND b AND c`
///   and `a AND (b AND c)` are one condition and `(a AND b) AND c` is another.
///   Parentheses around one term or around the whole condition do not count.
///   The terms of a chain keep their order, and so do the operands of `IN`,
///   of `BETWEEN`, of a function and of `+`.
///
/// The fingerprint is computed after validation, which parsed the member's
/// expressions with `limits`, so they parse here too. A condition is parsed
/// to [`COMPARED_DEPTH`] levels when `max_expression_depth` is lower. A
/// member whose expression does not parse keeps its text and its maps.
pub(super) fn canonical_member(member: &mut Map<String, Value>, limits: &LimitsConfig) {
    if member.get(RVOCCF).and_then(Value::as_str) == Some("NONE") {
        member.remove(RVOCCF);
    }
    for key in ["Item", "Key"] {
        if let Some(Value::Object(attributes)) = member.get_mut(key) {
            attributes.values_mut().for_each(canonical_value);
        }
    }
    let condition = member
        .get("ConditionExpression")
        .and_then(Value::as_str)
        .map(|text| {
            tokenize_expression(text, limits).and_then(|tokens| {
                let depth = limits.max_expression_depth.max(COMPARED_DEPTH);
                parse_condition_right_nested(&tokens, text, depth)
            })
        });
    let update = member
        .get("UpdateExpression")
        .and_then(Value::as_str)
        .map(|text| parse_update_expr(text, limits));
    if matches!(condition, Some(Err(_))) || matches!(update, Some(Err(_))) {
        return;
    }
    if condition.is_some() || update.is_some() {
        let Some(mut writer) = Writer::of(member) else {
            return;
        };
        if let Some(Ok(condition)) = condition {
            writer.expr(condition);
            member.insert("ConditionExpression".to_owned(), writer.take());
        }
        if let Some(Ok(actions)) = update {
            member.insert("UpdateExpression".to_owned(), writer.actions(actions));
        }
    }
    member.remove(NAMES);
    member.remove(VALUES);
}

/// An attribute value as `AttributeValue` reads and writes it: each number
/// in the form the service stores it in, each binary in padded base64 and
/// the members of each set in sorted order, at every level of a map or a
/// list. A value that does not read keeps its form: validation refuses it
/// before its token is looked up.
fn canonical_value(value: &mut Value) {
    if let Ok(read) = AttributeValue::deserialize(&*value)
        && let Ok(written) = serde_json::to_value(read)
    {
        *value = written;
    }
}

/// Writes a parsed expression as text, each `#name` replaced by the
/// attribute it names and each `:value` by the digest of the value it holds,
/// each node as `(<tag> <operand> ...)`. A name is a JSON string and a value
/// `{<digest>}`, so the text of two different expressions differs.
struct Writer {
    names: ExpressionMaps,
    /// The digest of each value of the member's `ExpressionAttributeValues`,
    /// by its placeholder without the `:`: the SHA-256 of the value's JSON as
    /// `AttributeValue` writes it, computed once. A value used many times
    /// then adds 66 bytes to the text at each use, whatever its size.
    values: HashMap<String, String>,
    out: String,
}

impl Writer {
    /// The writer of `member`'s expressions, or `None` when its names or its
    /// values do not read (validation refuses them first).
    fn of(member: &Map<String, Value>) -> Option<Self> {
        let names = match member.get(NAMES) {
            Some(names) => HashMap::<String, String>::deserialize(names).ok()?,
            None => HashMap::new(),
        };
        let mut values = HashMap::new();
        if let Some(map) = member.get(VALUES) {
            for (placeholder, value) in HashMap::<String, AttributeValue>::deserialize(map).ok()? {
                let name = placeholder.strip_prefix(':').unwrap_or(&placeholder);
                let json = serde_json::to_vec(&value).ok()?;
                values.insert(
                    name.to_owned(),
                    format!("{{{}}}", hex::encode(Sha256::digest(json))),
                );
            }
        }
        Some(Self {
            names: build_expression_maps(Some(&names), None),
            values,
            out: String::new(),
        })
    }

    /// The text written since the last call.
    fn take(&mut self) -> Value {
        Value::String(std::mem::take(&mut self.out))
    }

    /// The actions of an `UpdateExpression`, sorted, since the service
    /// replays a retry with its actions in another order (measured
    /// 2026-12-17). The order can change what ExtendDB writes: `SET l[11] =
    /// :b, l[10] = :a` on a list of one element appends the two in written
    /// order, where the service appends them in index order (#1935).
    fn actions(&mut self, actions: Vec<UpdateAction>) -> Value {
        let mut written: Vec<String> = actions
            .into_iter()
            .map(|action| {
                let (tag, path, value) = match action {
                    UpdateAction::Set { path, value } => ("SET", path, Some(value)),
                    UpdateAction::Remove { path } => ("REMOVE", path, None),
                    UpdateAction::Add { path, value } => ("ADD", path, Some(value)),
                    UpdateAction::Delete { path, value } => ("DELETE", path, Some(value)),
                };
                self.open(tag);
                self.out.push(' ');
                self.path(&path);
                self.close(value);
                std::mem::take(&mut self.out)
            })
            .collect();
        written.sort_unstable();
        Value::String(written.concat())
    }

    fn path(&mut self, path: &[PathElement]) {
        self.out.push('[');
        for (i, element) in path.iter().enumerate() {
            if i > 0 {
                self.out.push(',');
            }
            match element {
                PathElement::Attribute(name) => {
                    let name = resolve_name_ref(name, &self.names).unwrap_or(Cow::Borrowed(name));
                    self.out
                        .push_str(&serde_json::to_string(&name).unwrap_or_default());
                }
                PathElement::Index(index) => {
                    let _ = write!(self.out, "{index}");
                }
            }
        }
        self.out.push(']');
    }

    /// Write `expr`, taking it apart as it goes. The right side of an `AND`
    /// or `OR` chain is walked in a loop, so the recursion follows only the
    /// nesting of parentheses, `NOT` and function calls, which the parser
    /// bounds by `max_expression_depth` or [`COMPARED_DEPTH`], whichever is
    /// larger.
    fn expr(&mut self, expr: Expr) {
        match expr {
            Expr::Path(path) => self.path(&path),
            Expr::Placeholder(name) => match self.values.get(&name) {
                Some(value) => self.out.push_str(value),
                None => {
                    let _ = write!(self.out, ":{name}");
                }
            },
            Expr::Compare { left, op, right } => {
                self.open(format_args!("{op:?}"));
                self.close([*left, *right]);
            }
            Expr::Arithmetic { left, op, right } => {
                self.open(format_args!("{op:?}"));
                self.close([*left, *right]);
            }
            Expr::Not(inner) => {
                self.open("NOT");
                self.close([*inner]);
            }
            Expr::Function { name, args } => {
                self.open(format_args!(
                    "F {}",
                    serde_json::to_string(&name).unwrap_or_default()
                ));
                self.close(args);
            }
            Expr::Between { operand, low, high } => {
                self.open("BETWEEN");
                self.close([*operand, *low, *high]);
            }
            Expr::In { operand, list } => {
                self.open("IN");
                self.close(std::iter::once(*operand).chain(list));
            }
            Expr::And(left, right) => self.chain("AND", *left, *right, |expr| match expr {
                Expr::And(left, right) => Ok((*left, *right)),
                other => Err(other),
            }),
            Expr::Or(left, right) => self.chain("OR", *left, *right, |expr| match expr {
                Expr::Or(left, right) => Ok((*left, *right)),
                other => Err(other),
            }),
        }
    }

    /// A chain of one operator, nested from the right: its terms in order,
    /// as one node.
    fn chain(&mut self, tag: &str, mut left: Expr, mut right: Expr, split: Split) {
        self.open(tag);
        loop {
            self.out.push(' ');
            self.expr(left);
            match split(right) {
                Ok((next_left, next_right)) => (left, right) = (next_left, next_right),
                Err(last) => {
                    self.close([last]);
                    return;
                }
            }
        }
    }

    fn open(&mut self, tag: impl Display) {
        let _ = write!(self.out, "({tag}");
    }

    /// Write each operand after a space, then close the node.
    fn close(&mut self, operands: impl IntoIterator<Item = Expr>) {
        for operand in operands {
            self.out.push(' ');
            self.expr(operand);
        }
        self.out.push(')');
    }
}

#[cfg(test)]
mod tests;
