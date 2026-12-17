// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The form of a `TransactWriteItems` member that its token fingerprint
//! hashes: the member's meaning, as the service compares it on a replay.

use serde_json::{Map, Value, json};

use extenddb_core::expression::{
    ArithOp, CompareOp, Expr, PathElement, UpdateAction, parse_condition, parse_update, tokenize,
};
use extenddb_core::types::AttributeValue;

const RVOCCF: &str = "ReturnValuesOnConditionCheckFailure";

/// Rewrite one member (the object under `Put`, `Update`, `Delete` or
/// `ConditionCheck`) into the form of its meaning. The service replays a
/// retry that differs from the first request only in these ways (measured
/// 2026-12-17, two sends each):
/// - `ReturnValuesOnConditionCheckFailure` `NONE` is no setting.
/// - A number counts by its value (`1`, `1.0` and `1e0`) and the members of
///   a set count in any order, at every level of an item, a key or a value.
/// - An expression counts as parsed: its spacing, its keyword case and its
///   parentheses do not count, a name counts by the attribute it names and a
///   value by what it holds, whatever their placeholders.
/// - The actions of an `UpdateExpression` count in any order. A condition
///   keeps the order of its terms: `AND`, `OR` and `IN` operands in another
///   order are a mismatch.
///
/// A member whose expression does not parse keeps its text: validation
/// refuses it before its token is looked up, so its fingerprint is never
/// compared.
pub(super) fn canonical_member(member: &mut Map<String, Value>) {
    if member.get(RVOCCF).and_then(Value::as_str) == Some("NONE") {
        member.remove(RVOCCF);
    }
    for key in ["Item", "Key"] {
        if let Some(Value::Object(attributes)) = member.get_mut(key) {
            attributes.values_mut().for_each(canonical_value);
        }
    }
    let maps = Maps::of(member);
    let condition = expression(member, "ConditionExpression")
        .map(|text| tokenize(text).and_then(|tokens| parse_condition(&tokens)));
    let update = expression(member, "UpdateExpression")
        .map(|text| tokenize(text).and_then(|tokens| parse_update(&tokens)));
    if matches!(condition, Some(Err(_))) || matches!(update, Some(Err(_))) {
        return;
    }
    if let Some(Ok(condition)) = condition {
        member.insert("ConditionExpression".to_owned(), maps.expr(&condition));
    }
    if let Some(Ok(actions)) = update {
        member.insert("UpdateExpression".to_owned(), maps.actions(&actions));
    }
    member.remove("ExpressionAttributeNames");
    member.remove("ExpressionAttributeValues");
}

fn expression<'a>(member: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    member.get(key).and_then(Value::as_str)
}

/// An attribute value as `AttributeValue` reads and writes it: each number
/// in the form the service stores it in and the members of each set in
/// sorted order, at every level of a map or a list. A value that does not
/// read keeps its form: validation refuses it before the token is looked up.
fn canonical_value(value: &mut Value) {
    if let Ok(read) = serde_json::from_value::<AttributeValue>(value.clone())
        && let Ok(written) = serde_json::to_value(read)
    {
        *value = written;
    }
}

/// The member's `ExpressionAttributeNames` and `ExpressionAttributeValues`,
/// which a parsed expression is resolved against.
struct Maps {
    names: Map<String, Value>,
    values: Map<String, Value>,
}

impl Maps {
    fn of(member: &Map<String, Value>) -> Self {
        let map = |key| {
            member
                .get(key)
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default()
        };
        Self {
            names: map("ExpressionAttributeNames"),
            values: map("ExpressionAttributeValues"),
        }
    }

    /// A document path with each `#name` replaced by the attribute it names.
    fn path(&self, path: &[PathElement]) -> Value {
        Value::Array(
            path.iter()
                .map(|element| match element {
                    PathElement::Attribute(name) => self
                        .names
                        .get(name)
                        .filter(|_| name.starts_with('#'))
                        .cloned()
                        .unwrap_or_else(|| json!(name)),
                    PathElement::Index(index) => json!(index),
                })
                .collect(),
        )
    }

    /// A condition or an operand, each `:value` replaced by the value it
    /// holds. Each node is a list led by a tag no other node uses.
    fn expr(&self, expr: &Expr) -> Value {
        let all = |exprs: &[Expr]| exprs.iter().map(|e| self.expr(e)).collect::<Vec<_>>();
        match expr {
            Expr::Path(path) => json!(["path", self.path(path)]),
            Expr::Placeholder(name) => {
                let mut value = self
                    .values
                    .get(&format!(":{name}"))
                    .cloned()
                    .unwrap_or_else(|| json!(name));
                canonical_value(&mut value);
                json!(["value", value])
            }
            Expr::Compare { left, op, right } => {
                let op = match op {
                    CompareOp::Eq => "=",
                    CompareOp::Ne => "<>",
                    CompareOp::Lt => "<",
                    CompareOp::Le => "<=",
                    CompareOp::Gt => ">",
                    CompareOp::Ge => ">=",
                };
                json!([op, self.expr(left), self.expr(right)])
            }
            Expr::And(left, right) => json!(["AND", self.expr(left), self.expr(right)]),
            Expr::Or(left, right) => json!(["OR", self.expr(left), self.expr(right)]),
            Expr::Not(inner) => json!(["NOT", self.expr(inner)]),
            Expr::Function { name, args } => json!(["function", name, all(args)]),
            Expr::Arithmetic { left, op, right } => {
                let op = match op {
                    ArithOp::Add => "+",
                    ArithOp::Sub => "-",
                };
                json!([op, self.expr(left), self.expr(right)])
            }
            Expr::Between { operand, low, high } => json!([
                "BETWEEN",
                self.expr(operand),
                self.expr(low),
                self.expr(high)
            ]),
            Expr::In { operand, list } => json!(["IN", self.expr(operand), all(list)]),
        }
    }

    /// The actions of an `UpdateExpression`, sorted: no two actions write
    /// one path, so their order does not change the write.
    fn actions(&self, actions: &[UpdateAction]) -> Value {
        let mut rendered: Vec<Value> = actions
            .iter()
            .map(|action| match action {
                UpdateAction::Set { path, value } => {
                    json!(["SET", self.path(path), self.expr(value)])
                }
                UpdateAction::Remove { path } => json!(["REMOVE", self.path(path)]),
                UpdateAction::Add { path, value } => {
                    json!(["ADD", self.path(path), self.expr(value)])
                }
                UpdateAction::Delete { path, value } => {
                    json!(["DELETE", self.path(path), self.expr(value)])
                }
            })
            .collect();
        rendered.sort_by_cached_key(Value::to_string);
        Value::Array(rendered)
    }
}
