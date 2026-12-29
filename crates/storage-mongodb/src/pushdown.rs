// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Compile-time analyzer for filter-pushdown eligibility.
//!
//! For a DDB [`Expr`] and its accompanying [`ExpressionMaps`], returns
//! [`Pushable::Yes`] when the expression can be safely compiled to a
//! MongoDB filter and evaluated by the storage layer, or
//! [`Pushable::No`] with a reason string when at least one subexpression
//! must fall back to session-scoped in-Rust evaluation.
//!
//! Whole-condition all-or-nothing: if any subexpression is not pushable,
//! the entire expression falls back. You cannot cherry-pick — evaluating
//! part of an `AND` / `OR` in the storage layer and part in the
//! application layer would confuse the composition semantics.
//!
//! **Pushable subset** (see `todo.md` A5 for full rationale):
//!
//! - `attribute_exists(path)`, `attribute_not_exists(path)`
//! - `attribute_type(path, :t)` for any type tag
//! - `begins_with(path, :prefix)` where `:prefix` is `S`, except as below
//! - `contains(path, :val)` where `:val` is `S`, except as below
//! - `path <op> :v` where `:v` is `S`, or `:v` is `B` and op is `Eq` / `Ne`
//! - `AND`, `OR` of pushable subexpressions
//! - `NOT attribute_exists(path)` / `NOT attribute_not_exists(path)` only
//!
//! **Not pushable** (falls back to in-Rust):
//!
//! - Any operand of type `N` in any position (numbers are stored as
//!   strings, so MongoDB comparators evaluate lexicographically —
//!   `"10" > "9"` is false string-wise, true numerically)
//! - `size(...)` (MongoDB's `$strLenBytes` and `$strLenCP` don't match
//!   DDB's UTF-16 code unit count for strings)
//! - `NOT` around anything except `attribute_exists` /
//!   `attribute_not_exists` (three-valued logic on missing paths
//!   diverges from MongoDB's `$nor` semantics)
//! - `IN` and `BETWEEN` — the compiler emits them but the analyzer
//!   currently marks them non-pushable pending proptest coverage.
//!   Restoring them is a follow-up; the in-Rust fallback path is
//!   already correct.
//! - `path <lt|le|gt|ge> :v` where `:v` is `B` (base64 string ordering
//!   ≠ bytewise byte ordering across mismatched lengths)
//! - Any operand type the analyzer doesn't yet classify
//! - A condition whose `AND`, `OR` and `NOT` nest more than
//!   64 levels deep (`MAX_LOGICAL_DEPTH`, a margin below the depth at which
//!   MongoDB refuses the compiled filter: 99 levels with equality leaves,
//!   98 with `contains` leaves)
//! - A `begins_with` or `contains` operand that holds U+0000, or whose
//!   escaped pattern (with `^` for `begins_with`) is longer than 16,384
//!   bytes (`MAX_REGEX_PATTERN_BYTES`), because MongoDB refuses such a
//!   `$regex` with error 2 or 51091

use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement};
use extenddb_core::types::AttributeValue;
use extenddb_storage::util::needs_escape;

/// Outcome of the pushdown analyzer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pushable {
    /// The expression compiles to a MongoDB filter with semantics that
    /// match `extenddb_core::expression::evaluate_condition`.
    Yes,
    /// At least one subexpression falls outside the pushable subset.
    /// The caller must evaluate the whole expression in-Rust.
    No(&'static str),
}

impl Pushable {
    pub fn is_yes(&self) -> bool {
        matches!(self, Pushable::Yes)
    }
}

/// Deepest nesting of `AND`, `OR` and `NOT` compiled to a MongoDB filter.
///
/// The compiler emits one `$and`, `$or` or `$nor` level per operator, and
/// MongoDB refuses a command nested past its BSON depth limit. Measured on
/// mongo:7.0.45 through the calls the pushdown makes (`find_one` for
/// UpdateItem, `find_one_and_delete` for DeleteItem), with the key filter
/// merged in: a condition nested 98 levels runs and 99 answers error 15,
/// "BSONObj exceeds maximum nested object depth"; with `contains` leaves, the
/// deepest leaf the compiler emits, 97 runs and 98 fails. A deeper condition
/// is evaluated in Rust instead; the margin below 97 leaves room for deeper
/// leaves the compiler may emit later.
const MAX_LOGICAL_DEPTH: usize = 64;

/// Decide whether a compiled MongoDB filter for `expr` will agree with
/// `evaluate_condition(expr, item, maps)` for every item.
///
/// Conservative: unknown constructs return `Pushable::No`.
pub fn is_pushable(expr: &Expr, maps: &ExpressionMaps) -> Pushable {
    if let Some(reason) = unsafe_attribute_reason(expr, maps) {
        return Pushable::No(reason);
    }
    if logical_depth(expr) > MAX_LOGICAL_DEPTH {
        return Pushable::No("AND, OR and NOT nest deeper than a MongoDB filter allows");
    }
    walk(expr, maps)
}

/// Nesting depth of `AND`, `OR` and `NOT` in `expr`; a leaf is 0. The parser
/// joins a chain such as `a OR b OR c` into a balanced tree
/// (`Expr::join_balanced`), so a chain of 150 terms has depth 8. Parentheses
/// nest one level each and can pass the limit.
fn logical_depth(expr: &Expr) -> usize {
    match expr {
        Expr::And(left, right) | Expr::Or(left, right) => {
            1 + logical_depth(left).max(logical_depth(right))
        }
        Expr::Not(inner) => 1 + logical_depth(inner),
        _ => 0,
    }
}

/// Return why an expression contains a literal DynamoDB attribute name that
/// cannot safely be emitted as a MongoDB field path. A dot would mean nested
/// document traversal in MongoDB, while a leading `$` would be interpreted as
/// an operator or otherwise have special meaning in a MongoDB path. A name
/// containing U+0000 or U+0001 is stored escaped in a document marked
/// `names_escaped` (see `crate::data::json_to_item_data`) and as it is in
/// another, so one field path cannot match both.
fn unsafe_attribute_reason(expr: &Expr, maps: &ExpressionMaps) -> Option<&'static str> {
    match expr {
        Expr::Path(elements) => elements.iter().find_map(|element| match element {
            PathElement::Attribute(name) => {
                let resolved = if let Some(alias) = name.strip_prefix('#') {
                    maps.resolve_name(alias).ok()
                } else {
                    Some(name.as_str())
                };
                match resolved {
                    Some(name) if name.contains('.') => Some("literal attribute name contains '.'"),
                    Some(name) if name.starts_with('$') => {
                        Some("literal attribute name begins with '$'")
                    }
                    Some(name) if needs_escape(name) => {
                        Some("literal attribute name contains U+0000 or U+0001")
                    }
                    Some(_) => None,
                    None => Some("attribute name alias is unresolved"),
                }
            }
            PathElement::Index(_) => None,
        }),
        Expr::Compare { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::Arithmetic { left, right, .. } => {
            unsafe_attribute_reason(left, maps).or_else(|| unsafe_attribute_reason(right, maps))
        }
        Expr::Not(inner) => unsafe_attribute_reason(inner, maps),
        Expr::Function { args, .. } => args
            .iter()
            .find_map(|arg| unsafe_attribute_reason(arg, maps)),
        Expr::Between { operand, low, high } => unsafe_attribute_reason(operand, maps)
            .or_else(|| unsafe_attribute_reason(low, maps))
            .or_else(|| unsafe_attribute_reason(high, maps)),
        Expr::In { operand, list } => unsafe_attribute_reason(operand, maps).or_else(|| {
            list.iter()
                .find_map(|item| unsafe_attribute_reason(item, maps))
        }),
        Expr::Placeholder(_) => None,
    }
}

fn walk(expr: &Expr, maps: &ExpressionMaps) -> Pushable {
    match expr {
        // The compiler reads the first operand of a function as a document
        // path. A PartiQL statement can give a condition function there,
        // which the evaluator reads as a BOOL (#2131).
        Expr::Function { args, .. } if !matches!(args.first(), Some(Expr::Path(_))) => {
            Pushable::No("first operand not a document path")
        }
        Expr::Function { name, args } => match name.to_lowercase().as_str() {
            "attribute_exists" | "attribute_not_exists" => {
                // Always pushable; missing-path semantics match MongoDB's
                // `$exists`.
                if args.len() == 1 {
                    Pushable::Yes
                } else {
                    Pushable::No("attribute_exists/not_exists arity")
                }
            }
            "attribute_type" => {
                if args.len() != 2 {
                    return Pushable::No("attribute_type arity");
                }
                // The type argument must resolve to a String whose
                // value is exactly one of the DDB type tags. The
                // compiler in condition.rs inserts the tag verbatim
                // into the mongo field path via
                // `format!("{field}.{type_name}")`; without this
                // whitelist a placeholder like `":t": {"S": "$ne"}`
                // would produce a filter clause with a `$`-prefixed
                // "field" that mongo would interpret as an operator.
                // Keeping the whitelist in the analyzer means the
                // compiler is only ever reached with a known-safe
                // tag. RFC-0003 §6.1 / §8 (D-M6).
                let Expr::Placeholder(name) = &args[1] else {
                    return Pushable::No("attribute_type tag not a placeholder");
                };
                let Ok(val) = maps.resolve_value(name) else {
                    return Pushable::No("attribute_type tag unresolvable");
                };
                match val {
                    AttributeValue::S(tag) => {
                        const VALID: &[&str] =
                            &["S", "N", "B", "BOOL", "NULL", "L", "M", "SS", "NS", "BS"];
                        if !VALID.contains(&tag.as_str()) {
                            return Pushable::No("attribute_type tag not a DDB type name");
                        }
                    }
                    _ => return Pushable::No("attribute_type non-string tag"),
                }
                Pushable::Yes
            }
            "begins_with" => {
                if args.len() != 2 {
                    return Pushable::No("begins_with arity");
                }
                if !arg_resolves_to_scalar_type(&args[1], maps, AttrKind::S) {
                    return Pushable::No("begins_with non-string prefix");
                }
                if !string_regex_accepted(&args[1], maps, true) {
                    return Pushable::No("begins_with prefix MongoDB cannot match as a regex");
                }
                Pushable::Yes
            }
            "contains" => {
                if args.len() != 2 {
                    return Pushable::No("contains arity");
                }
                // Only S operands. B is emittable but not yet
                // proptest-covered; N is not pushable because number
                // storage is string-based.
                match value_kind(&args[1], maps) {
                    Some(AttrKind::S) if !string_regex_accepted(&args[1], maps, false) => {
                        Pushable::No("contains string MongoDB cannot match as a regex")
                    }
                    Some(AttrKind::S) => Pushable::Yes,
                    Some(AttrKind::N) => Pushable::No("contains on N operand"),
                    Some(AttrKind::B) => Pushable::No("contains on B operand (not yet covered)"),
                    _ => Pushable::No("contains on unsupported operand type"),
                }
            }
            "size" => Pushable::No("size() — UTF-16 mismatch with MongoDB"),
            _ => Pushable::No("unknown function"),
        },
        Expr::Compare { left, op, right } => {
            // Both operands must be pushable operand types. Numbers
            // anywhere → not pushable. Sets / lists / maps in the
            // operand position → not pushable in the current subset.
            let left_kind = operand_kind(left, maps);
            let right_kind = operand_kind(right, maps);
            let (Some(lk), Some(rk)) = (left_kind, right_kind) else {
                return Pushable::No("Compare with un-inferrable operand kind");
            };
            // Number anywhere disqualifies.
            if matches!(lk, AttrKind::N) || matches!(rk, AttrKind::N) {
                return Pushable::No("Compare with N operand");
            }
            match (lk, rk, op) {
                // Field <op> S-value: any comparator OK (lex matches wire form).
                (AttrKind::Field, AttrKind::S, _) | (AttrKind::S, AttrKind::Field, _) => {
                    Pushable::Yes
                }
                // Field = / <> B-value: OK. Ordering on B not OK
                // (base64 string ordering ≠ bytewise).
                (AttrKind::Field, AttrKind::B, CompareOp::Eq | CompareOp::Ne)
                | (AttrKind::B, AttrKind::Field, CompareOp::Eq | CompareOp::Ne) => Pushable::Yes,
                (AttrKind::Field, AttrKind::B, _) | (AttrKind::B, AttrKind::Field, _) => {
                    Pushable::No("ordering comparator on B operand")
                }
                // Field = / <> BOOL / NULL: OK.
                (AttrKind::Field, AttrKind::Bool, CompareOp::Eq | CompareOp::Ne)
                | (AttrKind::Bool, AttrKind::Field, CompareOp::Eq | CompareOp::Ne)
                | (AttrKind::Field, AttrKind::Null, CompareOp::Eq | CompareOp::Ne)
                | (AttrKind::Null, AttrKind::Field, CompareOp::Eq | CompareOp::Ne) => Pushable::Yes,
                (AttrKind::Field, AttrKind::Bool | AttrKind::Null, _)
                | (AttrKind::Bool | AttrKind::Null, AttrKind::Field, _) => {
                    Pushable::No("ordering on BOOL / NULL operand")
                }
                // Field vs. Field: NOT pushable. A plain field's type is
                // unknown at compile time (its AttrKind is just `Field`), so
                // the emitted $expr compares the raw tagged subdocuments —
                // e.g. two Number fields, stored string-encoded, compare
                // lexically ("42" < "9"), giving the wrong answer in both
                // directions. Fall back to the in-Rust evaluator, consistent
                // with the N/B literal exclusions above.
                (AttrKind::Field, AttrKind::Field, _) => {
                    Pushable::No("Field vs Field — operand types unknown at compile time")
                }
                // Two literals — pushable but degenerate.
                _ => Pushable::No("Compare with unusual operand kinds"),
            }
        }
        Expr::And(l, r) => match (walk(l, maps), walk(r, maps)) {
            (Pushable::Yes, Pushable::Yes) => Pushable::Yes,
            (Pushable::No(r), _) | (_, Pushable::No(r)) => Pushable::No(r),
        },
        Expr::Or(l, r) => match (walk(l, maps), walk(r, maps)) {
            (Pushable::Yes, Pushable::Yes) => Pushable::Yes,
            (Pushable::No(r), _) | (_, Pushable::No(r)) => Pushable::No(r),
        },
        Expr::Not(inner) => {
            // Only pushable when inner is exactly an existence check.
            // Everything else — comparisons, functions, nested logic —
            // is disallowed because MongoDB's $nor on missing paths
            // returns true where DDB's three-valued logic returns false.
            match inner.as_ref() {
                Expr::Function { name, args } if args.len() == 1 => {
                    let n = name.to_lowercase();
                    if n == "attribute_exists" || n == "attribute_not_exists" {
                        Pushable::Yes
                    } else {
                        Pushable::No("NOT around non-existence function")
                    }
                }
                _ => Pushable::No("NOT around non-existence expression"),
            }
        }
        Expr::Between { .. } => Pushable::No("BETWEEN — analyzer coverage pending"),
        Expr::In { .. } => Pushable::No("IN — analyzer coverage pending"),
        Expr::Path(_) | Expr::Placeholder(_) | Expr::Arithmetic { .. } => {
            Pushable::No("bare path/placeholder/arithmetic at top level")
        }
    }
}

/// The compiler's operand-kind classification, used by the analyzer to
/// reason about type-mixing rules.
#[derive(Debug, Clone, Copy)]
enum AttrKind {
    /// Reference to a document field (`Expr::Path`).
    Field,
    S,
    N,
    B,
    Bool,
    Null,
}

fn operand_kind(expr: &Expr, maps: &ExpressionMaps) -> Option<AttrKind> {
    match expr {
        Expr::Path(_) => Some(AttrKind::Field),
        Expr::Placeholder(_) => value_kind(expr, maps),
        _ => None,
    }
}

fn value_kind(expr: &Expr, maps: &ExpressionMaps) -> Option<AttrKind> {
    let Expr::Placeholder(name) = expr else {
        return None;
    };
    let av = maps.resolve_value(name).ok()?;
    Some(match av {
        AttributeValue::S(_) => AttrKind::S,
        AttributeValue::N(_) => AttrKind::N,
        AttributeValue::B(_) => AttrKind::B,
        AttributeValue::Bool(_) => AttrKind::Bool,
        AttributeValue::Null => AttrKind::Null,
        _ => return None,
    })
}

/// Whether MongoDB accepts the `$regex` pattern the compiler builds for the
/// S value `expr` resolves to (`anchored` for `begins_with`). A string MongoDB
/// refuses as a pattern takes the evaluated path instead (#2577).
fn string_regex_accepted(expr: &Expr, maps: &ExpressionMaps, anchored: bool) -> bool {
    let Expr::Placeholder(name) = expr else {
        return false;
    };
    match maps.resolve_value(name) {
        Ok(AttributeValue::S(s)) => crate::condition::regex_pattern_accepted(s, anchored),
        _ => false,
    }
}

fn arg_resolves_to_scalar_type(expr: &Expr, maps: &ExpressionMaps, expected: AttrKind) -> bool {
    matches!(
        (value_kind(expr, maps), expected),
        (Some(AttrKind::S), AttrKind::S)
            | (Some(AttrKind::N), AttrKind::N)
            | (Some(AttrKind::B), AttrKind::B)
            | (Some(AttrKind::Bool), AttrKind::Bool)
            | (Some(AttrKind::Null), AttrKind::Null)
    )
}

#[cfg(test)]
#[path = "pushdown_tests.rs"]
mod tests;
