// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The builder of the classic expressions and placeholder maps a write is translated into.

use serde_json::{Map, Value};

use extenddb_core::error::DynamoDbError;
use extenddb_core::partiql::ast::{
    ArithOp, BooleanComparison, Operand, Path, PathStep, TypeName, WhereExpr,
};
use extenddb_core::types::AttributeValue;

use super::{av_type_label, to_json_value};
use crate::partiql::bind_parameter;
use crate::partiql::expr_bridge::compare_symbol;

fn arith_symbol(op: ArithOp) -> &'static str {
    match op {
        ArithOp::Add => "+",
        ArithOp::Sub => "-",
    }
}

/// The refusal of the operands of one arithmetic operator, left side first.
fn operand_type_refusal_here(
    left: &Operand,
    symbol: &str,
    right: &Operand,
    params: &[AttributeValue],
) -> Option<String> {
    [left, right].into_iter().find_map(|side| {
        side.not_a_number(params).map(|av| {
            format!(
                "Incorrect operand type for operator or function; operator or function: {symbol}, operand type: {}",
                av_type_label(av)
            )
        })
    })
}

/// The first operand-type refusal of an arithmetic operator anywhere in
/// `operand`. The service gives it before it reads the table (measured
/// 2026-12-13, on a table that does not exist), so the statement checks run
/// this ahead of the table lookup. The innermost operator comes first: the
/// left subtree, then the right, then the operator's own operands (measured
/// 2026-12-15).
pub(crate) fn operand_type_refusal(operand: &Operand, params: &[AttributeValue]) -> Option<String> {
    match operand {
        Operand::Arith(left, op, right) => operand_type_refusal(left, params)
            .or_else(|| operand_type_refusal(right, params))
            .or_else(|| operand_type_refusal_here(left, arith_symbol(*op), right, params)),
        Operand::Function(_, args) => args
            .iter()
            .find_map(|arg| operand_type_refusal(arg, params)),
        Operand::Literal(_) | Operand::Parameter(_) | Operand::Path(_) => None,
    }
}

// --- expression builder ---------------------------------------------------

/// Allocates `#name` / `:value` placeholders and the maps the classic handlers
/// expect, shared across a statement's update and condition expressions.
#[derive(Default)]
pub(super) struct ExprBuilder {
    pub(super) names: Map<String, Value>,
    pub(super) values: Map<String, Value>,
    next_name: usize,
    next_value: usize,
}

impl ExprBuilder {
    /// Allocate a name placeholder for a real attribute name.
    pub(super) fn name(&mut self, real: &str) -> String {
        let placeholder = format!("#n{}", self.next_name);
        self.next_name += 1;
        self.names
            .insert(placeholder.clone(), Value::String(real.to_owned()));
        placeholder
    }

    /// Allocate a value placeholder for a typed AttributeValue.
    pub(super) fn value(&mut self, av: &AttributeValue) -> Result<String, DynamoDbError> {
        let placeholder = format!(":v{}", self.next_value);
        self.next_value += 1;
        self.values.insert(placeholder.clone(), to_json_value(av)?);
        Ok(placeholder)
    }

    /// Translate a document path to placeholder form (`#n0.#n1[2]`).
    pub(super) fn path(&mut self, path: &Path) -> String {
        let mut rendered = self.name(&path.root);
        for step in &path.steps {
            match step {
                PathStep::Attribute(attr) => {
                    rendered.push('.');
                    rendered.push_str(&self.name(attr));
                }
                PathStep::Index(index) => {
                    rendered.push_str(&format!("[{index}]"));
                }
            }
        }
        rendered
    }

    /// Translate an operand to expression text.
    pub(super) fn operand(
        &mut self,
        operand: &Operand,
        params: &[AttributeValue],
    ) -> Result<String, DynamoDbError> {
        Ok(match operand {
            Operand::Literal(av) => self.value(av)?,
            Operand::Parameter(index) => {
                let av = bind_parameter(params, *index)?;
                self.value(&av)?
            }
            Operand::Path(path) => self.path(path),
            Operand::Arith(left, op, right) => {
                let symbol = arith_symbol(*op);
                // The service type-checks an inline literal operand of an
                // arithmetic expression up front, and a `?` bound to a value
                // as it does the same literal (measured 2026-12-13): a value
                // that is not a number is an operand-type error naming the
                // operator and the type, distinct from the generic runtime
                // message a string ATTRIBUTE operand produces in the classic
                // evaluator.
                if let Some(message) = operand_type_refusal_here(left, symbol, right, params) {
                    return Err(DynamoDbError::ValidationException(message));
                }
                let left = self.grouped(left, params)?;
                let right = self.grouped(right, params)?;
                format!("{left} {symbol} {right}")
            }
            Operand::Function(name, args) => {
                let mut rendered = Vec::new();
                for arg in args {
                    rendered.push(self.grouped(arg, params)?);
                }
                format!("{}({})", name, rendered.join(", "))
            }
        })
    }

    /// An operand of an arithmetic operator or an argument of a call, in
    /// parentheses when it is an arithmetic expression itself: a SET value
    /// of the classic grammar takes one operator, and parentheses group. The
    /// service runs a statement with arithmetic in an operand or an argument
    /// (measured 2026-11-06: `SET a = (a + 1) + 1`, `1 + (a + 1)`, `a - (1 -
    /// 1)`, `(a + 1) - (a - 1)` and `if_not_exists(q, (a + 1) + 1)` set the
    /// sums).
    fn grouped(
        &mut self,
        operand: &Operand,
        params: &[AttributeValue],
    ) -> Result<String, DynamoDbError> {
        let text = self.operand(operand, params)?;
        Ok(if matches!(operand, Operand::Arith(..)) {
            format!("({text})")
        } else {
            text
        })
    }

    /// A builder whose placeholders follow those of `names` and `values`, so
    /// that its maps can be added to theirs.
    pub(super) fn following(names: &Map<String, Value>, values: &Map<String, Value>) -> Self {
        Self {
            next_name: names.len(),
            next_value: values.len(),
            ..Self::default()
        }
    }

    /// The text of `expr` as the service compares an `ExecuteTransaction`
    /// statement on a token retry (measured 2026-12-17): each `AND` and `OR`
    /// in parentheses as the statement nests it (a chain from the left),
    /// `NOT` as written, `IS MISSING` as `attribute_not_exists` and
    /// `IS NOT MISSING` as its `NOT`. When `terms` is given, a term of the
    /// top `AND` chain that is not in it (a key equality) is left out, and
    /// its `AND` with it. `None` when nothing is left.
    ///
    /// A comparison with `TRUE` or `FALSE` has no form in a condition
    /// expression, so it is written as `(:equal_true = :equal_true AND c)`,
    /// with `equal` or `not_equal` and the literal in lower case, so `= TRUE`
    /// and `= true` write the same text. Its placeholder has no value, which
    /// validation refuses in a `TransactWriteItems` member, so only the same
    /// comparison compares equal (measured 2026-12-17: `(a = 'x') = TRUE`
    /// against `a = :v`, `a = 'x'` or `(a = 'x') <> FALSE` gets the mismatch,
    /// and against `(a = 'x') = true` it replays). A run of comparisons over
    /// one condition is written in one parenthesis, the outermost first:
    /// `(:equal_false = :equal_false AND :equal_true = :equal_true AND c)`
    /// for `(c) = TRUE = FALSE`. That parses to the tree of one parenthesis
    /// for each comparison and nests one level for the whole run, so a run of
    /// 155 comparisons still parses within `max_expression_depth`. A number
    /// spelt another way or `SET` actions in another order beside the run
    /// then replay, as on the service (measured 2026-12-17 with one
    /// comparison and with 155).
    ///
    /// The walk keeps its own stack, as `expr_bridge::condition_text` does.
    pub(super) fn compared(
        &mut self,
        expr: &WhereExpr,
        terms: Option<&[&WhereExpr]>,
        params: &[AttributeValue],
    ) -> Result<Option<String>, DynamoDbError> {
        enum Step<'e> {
            /// A condition to write, and whether it is in the top `AND` chain.
            Write(&'e WhereExpr, bool),
            Join(&'static str),
            Not,
            /// The condition just written, under a run of comparisons with a
            /// boolean, the outermost first.
            Compared(Vec<BooleanComparison>),
        }
        let mut steps = vec![Step::Write(expr, terms.is_some())];
        let mut written: Vec<Option<String>> = Vec::new();
        while let Some(step) = steps.pop() {
            let (expr, top) = match step {
                Step::Write(expr, top) => (expr, top),
                Step::Join(op) => {
                    let right = written.pop().flatten();
                    let left = written.pop().flatten();
                    written.push(match (left, right) {
                        (Some(left), Some(right)) => Some(format!("({left}{op}{right})")),
                        (side, None) | (None, side) => side,
                    });
                    continue;
                }
                Step::Not => {
                    let inner = written.pop().flatten();
                    written.push(inner.map(|inner| format!("NOT {inner}")));
                    continue;
                }
                Step::Compared(run) => {
                    let markers: Vec<String> = run
                        .into_iter()
                        .map(|BooleanComparison { equal, literal }| {
                            let marker =
                                format!(":{}_{literal}", if equal { "equal" } else { "not_equal" });
                            format!("{marker} = {marker}")
                        })
                        .collect();
                    let markers = markers.join(" AND ");
                    let inner = written.pop().flatten();
                    written.push(inner.map(|inner| format!("({markers} AND {inner})")));
                    continue;
                }
            };
            if let WhereExpr::And(left, right) = expr {
                steps.extend([
                    Step::Join(" AND "),
                    Step::Write(right, top),
                    Step::Write(left, top),
                ]);
                continue;
            }
            if top && !terms.is_some_and(|terms| terms.iter().any(|t| std::ptr::eq(*t, expr))) {
                written.push(None);
                continue;
            }
            match expr {
                WhereExpr::Or(left, right) => {
                    steps.extend([
                        Step::Join(" OR "),
                        Step::Write(right, false),
                        Step::Write(left, false),
                    ]);
                }
                WhereExpr::Not(inner) => steps.extend([Step::Not, Step::Write(inner, false)]),
                WhereExpr::ComparedWithBoolean(..) => {
                    let mut run = Vec::new();
                    let mut inner = expr;
                    while let WhereExpr::ComparedWithBoolean(next, comparison) = inner {
                        run.push(*comparison);
                        inner = next;
                    }
                    steps.extend([Step::Compared(run), Step::Write(inner, false)]);
                }
                WhereExpr::IsMissing(path, missing) => {
                    let test = format!("attribute_not_exists({})", self.path(path));
                    written.push(Some(if *missing {
                        test
                    } else {
                        format!("NOT {test}")
                    }));
                }
                other => written.push(Some(self.predicate(other, false, params)?)),
            }
        }
        Ok(written.pop().flatten())
    }

    /// Translate a boolean WHERE/condition expression to expression text,
    /// written by `expr_bridge::condition_text`. An OR at the top is not in
    /// parentheses: the callers put each term in parentheses themselves.
    pub(super) fn condition(
        &mut self,
        expr: &WhereExpr,
        params: &[AttributeValue],
    ) -> Result<String, DynamoDbError> {
        crate::partiql::expr_bridge::condition_text(expr, false, |predicate, negated| {
            self.predicate(predicate, negated, params)
        })
    }

    /// Translate one predicate of a condition, negated when `negated` is set.
    fn predicate(
        &mut self,
        expr: &WhereExpr,
        negated: bool,
        params: &[AttributeValue],
    ) -> Result<String, DynamoDbError> {
        let text = match expr {
            WhereExpr::Compare(left, op, right) => {
                let left = self.operand(left, params)?;
                let right = self.operand(right, params)?;
                format!("{left} {} {right}", compare_symbol(*op))
            }
            WhereExpr::Between(value, low, high) => {
                let value = self.operand(value, params)?;
                let low = self.operand(low, params)?;
                let high = self.operand(high, params)?;
                format!("{value} BETWEEN {low} AND {high}")
            }
            WhereExpr::In(value, items) => {
                let value = self.operand(value, params)?;
                let mut rendered = Vec::new();
                for item in items {
                    rendered.push(self.operand(item, params)?);
                }
                format!("{value} IN ({})", rendered.join(", "))
            }
            WhereExpr::BeginsWith(value, prefix) => {
                let value = self.operand(value, params)?;
                let prefix = self.operand(prefix, params)?;
                format!("begins_with({value}, {prefix})")
            }
            WhereExpr::Contains(value, operand) => {
                let value = self.operand(value, params)?;
                let operand = self.operand(operand, params)?;
                format!("contains({value}, {operand})")
            }
            WhereExpr::AttributeType(value, kind) => {
                let value = self.operand(value, params)?;
                let kind = self.operand(kind, params)?;
                format!("attribute_type({value}, {kind})")
            }
            WhereExpr::Function(name, args) => {
                let mut rendered = Vec::new();
                for arg in args {
                    rendered.push(self.operand(arg, params)?);
                }
                format!("{}({})", name, rendered.join(", "))
            }
            WhereExpr::IsMissing(path, missing) => {
                let rendered = self.path(path);
                return Ok(if *missing == negated {
                    format!("attribute_exists({rendered})")
                } else {
                    format!("attribute_not_exists({rendered})")
                });
            }
            // As on a read: `IS NULL` is an equality with NULL, `IS <type>`
            // an attribute_type test.
            WhereExpr::IsType(operand, ty, is_not) => {
                let value = self.operand(operand, params)?;
                let test = if *ty == TypeName::Null {
                    let null = self.value(&AttributeValue::Null)?;
                    format!("{value} = {null}")
                } else {
                    let code = ty.attribute_type().ok_or_else(|| {
                        DynamoDbError::ValidationException(ty.unsupported_filter_message())
                    })?;
                    let code = self.value(&AttributeValue::S(code.to_owned()))?;
                    format!("attribute_type({value}, {code})")
                };
                return Ok(if *is_not == negated {
                    test
                } else {
                    format!("NOT {test}")
                });
            }
            WhereExpr::And(..)
            | WhereExpr::Or(..)
            | WhereExpr::Not(_)
            | WhereExpr::ComparedWithBoolean(..) => {
                unreachable!("condition_text writes AND, OR and NOT itself")
            }
        };
        Ok(if negated { format!("NOT {text}") } else { text })
    }
}
