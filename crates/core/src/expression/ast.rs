// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Expression AST types for condition and update expressions.

/// A single element in a document path.
#[derive(Debug, Clone, PartialEq)]
pub enum PathElement {
    /// Attribute name or resolved `#name` reference.
    Attribute(String),
    /// List index dereference: `[0]`.
    Index(usize),
}

/// Comparison operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

/// Arithmetic operators (used in SET expressions).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithOp {
    Add,
    Sub,
}

/// Expression AST node.
///
/// Used for both condition expressions and value expressions within
/// update actions. The parser produces this tree; the evaluator walks it.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    /// Document path: `address.city`, `tags[0]`, `#n`.
    Path(Vec<PathElement>),
    /// Placeholder reference: `:val1`.
    Placeholder(String),
    /// Binary comparison: `price > :min`.
    Compare {
        left: Box<Expr>,
        op: CompareOp,
        right: Box<Expr>,
    },
    /// Logical AND.
    And(Box<Expr>, Box<Expr>),
    /// Logical OR.
    Or(Box<Expr>, Box<Expr>),
    /// Logical NOT.
    Not(Box<Expr>),
    /// Function call: `attribute_exists(path)`, `attribute_not_exists(path)`.
    Function { name: String, args: Vec<Expr> },
    /// Arithmetic: `price + :tax` (SET expressions only).
    Arithmetic {
        left: Box<Expr>,
        op: ArithOp,
        right: Box<Expr>,
    },
    /// `operand BETWEEN operand AND operand`.
    Between {
        operand: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    /// `operand IN (operand, operand, ...)`.
    In { operand: Box<Expr>, list: Vec<Expr> },
}

impl Expr {
    /// Join `terms` with `join` (`Expr::And` or `Expr::Or`) into a balanced
    /// tree: the terms keep their order from left to right, and the tree is
    /// `1 + ceil(log2(n))` levels deep for `n` terms, counting the terms as
    /// one level (one level for one term, 18 for 130,000). `None` when
    /// `terms` is empty.
    ///
    /// A chain built one term at a time nests one level per term, and the
    /// evaluator, the validation walks and the drop of the tree each recurse
    /// once per level, so a legacy `Expected`, `QueryFilter` or `ScanFilter`
    /// map of 100,000 entries overflowed a request thread's stack. AND and OR
    /// are associative and the evaluator stops at the first deciding term
    /// from the left, so where the chain was answered the balanced tree gives
    /// the same answer and the same error. On MongoDB a conditional write
    /// compiles the tree to a filter nested once per level, and MongoDB
    /// refuses a filter nested past 100 levels: an `UpdateItem` whose
    /// `ConditionExpression` had 100 AND or OR terms, or whose `Expected` map
    /// had 100 or more entries, answered 500 with the chain and is answered with the
    /// balanced tree, as the service answers it.
    #[must_use]
    pub fn join_balanced(
        mut terms: Vec<Expr>,
        join: fn(Box<Expr>, Box<Expr>) -> Expr,
    ) -> Option<Expr> {
        while terms.len() > 1 {
            let mut joined = Vec::with_capacity(terms.len().div_ceil(2));
            let mut rest = terms.into_iter();
            while let Some(left) = rest.next() {
                joined.push(match rest.next() {
                    Some(right) => join(Box::new(left), Box::new(right)),
                    None => left,
                });
            }
            terms = joined;
        }
        terms.pop()
    }
}

/// A single update action from an `UpdateExpression`.
#[derive(Debug, Clone, PartialEq)]
pub enum UpdateAction {
    /// `SET path = value_expr`
    Set { path: Vec<PathElement>, value: Expr },
    /// `REMOVE path`
    Remove { path: Vec<PathElement> },
    /// `ADD path value` — adds to a number or inserts into a set.
    Add { path: Vec<PathElement>, value: Expr },
    /// `DELETE path value` — removes elements from a set.
    Delete { path: Vec<PathElement>, value: Expr },
}

impl UpdateAction {
    /// Whether this action can only take data away: `REMOVE` or `DELETE`.
    #[must_use]
    pub fn removes_only(&self) -> bool {
        matches!(self, Self::Remove { .. } | Self::Delete { .. })
    }
}

/// Whether an update made of these actions writes nothing when the item does
/// not exist.
///
/// Amazon DynamoDB creates the item for `SET`, `ADD`, and for an update with
/// no actions at all (a key-only item), but an update whose actions are all
/// `REMOVE` or `DELETE` on a missing key leaves the table unchanged: no item,
/// no stream record, no `Attributes` in the response for any `ReturnValues`
/// (measured 2026-10-24, us-east-1, hash and hash-plus-range tables).
#[must_use]
pub fn removes_only(actions: &[UpdateAction]) -> bool {
    !actions.is_empty() && actions.iter().all(UpdateAction::removes_only)
}

#[cfg(test)]
mod tests {
    use super::{Expr, removes_only};
    use crate::expression::tokenizer::tokenize;
    use crate::expression::update_parser::parse_update;

    fn actions(expr: &str) -> Vec<super::UpdateAction> {
        parse_update(&tokenize(expr).expect("tokens")).expect("actions")
    }

    /// The leaves from left to right and the depth, without recursion.
    fn leaves_and_depth(expr: &Expr) -> (Vec<String>, usize) {
        let (mut leaves, mut deepest) = (Vec::new(), 0);
        let mut stack = vec![(expr, 1)];
        while let Some((node, level)) = stack.pop() {
            deepest = deepest.max(level);
            match node {
                Expr::And(l, r) | Expr::Or(l, r) => {
                    stack.push((r, level + 1));
                    stack.push((l, level + 1));
                }
                Expr::Placeholder(name) => leaves.push(name.clone()),
                other => panic!("unexpected node {other:?}"),
            }
        }
        (leaves, deepest)
    }

    #[test]
    fn join_balanced_keeps_the_order_and_bounds_the_depth() {
        assert_eq!(Expr::join_balanced(Vec::new(), Expr::And), None);
        for count in [1usize, 2, 3, 5, 8, 1000, 1025, 100_000] {
            let names: Vec<String> = (0..count).map(|i| format!("v{i}")).collect();
            let terms = names.iter().cloned().map(Expr::Placeholder).collect();
            let joined = Expr::join_balanced(terms, Expr::Or).expect("a tree");
            let (leaves, depth) = leaves_and_depth(&joined);
            assert_eq!(leaves, names, "{count} terms");
            let bound = 1 + count.next_power_of_two().trailing_zeros() as usize;
            assert_eq!(depth, bound, "{count} terms");
        }
    }

    #[test]
    fn remove_and_delete_actions_remove_only() {
        assert!(removes_only(&actions("REMOVE a")));
        assert!(removes_only(&actions("REMOVE a, b")));
        assert!(removes_only(&actions("REMOVE a.b[0]")));
        assert!(removes_only(&actions("DELETE s :v")));
        assert!(removes_only(&actions("REMOVE a DELETE s :v")));
    }

    #[test]
    fn set_add_or_no_actions_create_the_item() {
        assert!(!removes_only(&[]));
        assert!(!removes_only(&actions("SET a = :v")));
        assert!(!removes_only(&actions("ADD n :v")));
        assert!(!removes_only(&actions("REMOVE a SET b = :v")));
        assert!(!removes_only(&actions("DELETE s :v ADD n :w")));
    }
}
