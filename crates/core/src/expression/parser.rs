// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Condition expression parser.
//!
//! Parses a token stream into an expression AST. Supports comparisons,
//! AND/OR/NOT, `attribute_exists`, and `attribute_not_exists`.
//!
//! Grammar (Phase 3 subset):
//! ```text
//! condition     → or_expr
//! or_expr       → and_expr ( OR and_expr )*
//! and_expr      → not_expr ( AND not_expr )*
//! not_expr      → NOT not_expr | primary
//! primary       → comparison | function_call | '(' condition ')'
//! comparison    → operand comparator operand
//! operand       → path | placeholder
//! path          → (ident | name_ref) ( '.' (ident | name_ref) | '[' number ']' )*
//! function_call → function_name '(' operand ( ',' operand )* ')'
//! ```
//!
//! A parenthesized condition, a `NOT` and a function call read as an operand
//! each nest one level, up to `max_depth`. A function call that is the
//! condition itself nests none. Past `max_depth`, the call that crosses the
//! limit is checked by name, as an operand, and a call the semantic pass
//! refuses there gets that refusal instead of the depth error. No other call
//! is checked. The handlers answer such an expression with `deep_nest`, which
//! reads it to the end in chunks.

use super::ast::{CompareOp, Expr};
use super::deep_nest::{self, Cuts};
use super::kind::ExpressionKind;
use super::parser_common;
use super::semantics::check_condition_call_name;
use super::syntax_error::{is_operator_or_keyword, syntax_error};
use super::tokenizer::Token;
use crate::error::DynamoDbError;

/// Why the condition parser refused a token stream. A caller that reads a
/// key condition with the condition grammar first keeps a `Syntax` refusal
/// and leaves any other refusal to the key condition parser, which reports
/// it in its own words.
#[derive(Debug)]
pub enum ConditionFault {
    /// A repeated or misplaced operator, keyword or path, worded as the
    /// service words it (`Syntax error; token: "=", near: "= = :v"`).
    Syntax(DynamoDbError),
    /// Any other refusal: redundant parentheses, the nesting depth, a bare
    /// operand, a token the grammar has no rule for.
    Other(DynamoDbError),
}

impl From<ConditionFault> for DynamoDbError {
    fn from(fault: ConditionFault) -> Self {
        match fault {
            ConditionFault::Syntax(err) | ConditionFault::Other(err) => err,
        }
    }
}

impl From<DynamoDbError> for ConditionFault {
    fn from(err: DynamoDbError) -> Self {
        Self::Other(err)
    }
}

/// Parse a condition expression token stream into an AST.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors.
pub fn parse_condition(tokens: &[Token]) -> Result<Expr, DynamoDbError> {
    parse_condition_with_depth_limit(tokens, 150)
}

/// Parse a condition expression with an explicit depth limit.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or depth exceeded.
pub fn parse_condition_with_depth_limit(
    tokens: &[Token],
    max_depth: usize,
) -> Result<Expr, DynamoDbError> {
    parse_condition_from(tokens, "", max_depth)
}

/// Parse a condition expression whose tokens came from `source`, so a syntax
/// error can quote the source window around the offending token as Amazon
/// `DynamoDB` does (`Syntax error; token: "=", near: "= = :v"`). An empty
/// `source` joins the token texts instead.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or depth exceeded.
pub fn parse_condition_from(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
) -> Result<Expr, DynamoDbError> {
    parse_condition_classified(tokens, source, max_depth).map_err(DynamoDbError::from)
}

/// Parse as [`parse_condition_from`] does, and tell a syntax error in the
/// service's wording apart from the parser's other refusals.
///
/// # Errors
///
/// Returns [`ConditionFault::Syntax`] for a repeated or misplaced operator,
/// keyword or path, and [`ConditionFault::Other`] for every other refusal.
pub fn parse_condition_classified(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
) -> Result<Expr, ConditionFault> {
    parse_condition_joined(tokens, source, max_depth, Join::Balanced)
}

/// Parse as [`parse_condition_from`] does, with the terms of each `AND` and
/// `OR` chain nested from the right: `a AND b AND c` gives the tree of
/// `a AND (b AND c)`, and a chain in parentheses stays one term of the chain
/// around it, so `(a AND b) AND c` gives another tree. The service compares a
/// condition in this form when a transaction is sent again under its
/// `ClientRequestToken` (measured 2026-12-17). A chain of `n` terms nests `n`
/// levels deep, so a caller walks the right side of each chain in a loop and
/// takes the tree apart as it goes. The evaluator gets the balanced tree of
/// [`parse_condition_from`].
///
/// # Errors
///
/// The errors of [`parse_condition_from`].
pub fn parse_condition_right_nested(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
) -> Result<Expr, DynamoDbError> {
    parse_condition_joined(tokens, source, max_depth, Join::Right).map_err(DynamoDbError::from)
}

/// How `parse_or` and `parse_and` join the terms of one chain.
#[derive(Clone, Copy)]
enum Join {
    /// A balanced tree, not a chain nested once per term: see
    /// `Expr::join_balanced`.
    Balanced,
    /// Nested from the right: see [`parse_condition_right_nested`].
    Right,
}

impl Join {
    fn join(self, terms: Vec<Expr>, node: fn(Box<Expr>, Box<Expr>) -> Expr) -> Expr {
        match self {
            Self::Balanced => Expr::join_balanced(terms, node),
            Self::Right => {
                let mut rest = terms.into_iter().rev();
                rest.next().map(|last| {
                    rest.fold(last, |right, left| node(Box::new(left), Box::new(right)))
                })
            }
        }
        .expect("one term or more")
    }
}

fn parse_condition_joined(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    join: Join,
) -> Result<Expr, ConditionFault> {
    parse_joined_with(tokens, source, max_depth, join, &mut Depth::default())
}

/// [`parse_condition_classified`] cutting the expression into chunks at the
/// function operands that cross `max_depth` (see `deep_nest`).
pub(super) fn parse_condition_cutting(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    cuts: &mut Cuts,
) -> Result<Expr, DynamoDbError> {
    let mut depth = Depth {
        level: 0,
        cuts: Some(cuts),
    };
    parse_joined_with(tokens, source, max_depth, Join::Balanced, &mut depth).map_err(Into::into)
}

/// Parse the function operand at `*pos`, a call that crossed `max_depth`,
/// as a chunk of its own (see `deep_nest`).
pub(super) fn parse_operand_call_cutting(
    tokens: &[Token],
    source: &str,
    pos: &mut usize,
    max_depth: usize,
    cuts: &mut Cuts,
) -> Result<Expr, DynamoDbError> {
    let mut depth = Depth {
        level: 1,
        cuts: Some(cuts),
    };
    parse_function_call(tokens, source, pos, &mut depth, max_depth).map_err(Into::into)
}

/// The nesting levels a parse has entered. With chunks, a function operand
/// that crosses the limit ends the chunk (see `deep_nest`).
#[derive(Default)]
struct Depth<'c> {
    level: usize,
    cuts: Option<&'c mut Cuts>,
}

fn too_deep() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "Invalid ConditionExpression: expression nesting depth exceeded".to_owned(),
    )
}

fn parse_joined_with(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    join: Join,
    depth: &mut Depth<'_>,
) -> Result<Expr, ConditionFault> {
    parser_common::check_redundant_parens(tokens)
        .map_err(|body| validation_err(&format!("Invalid ConditionExpression: {body}")))?;
    let mut pos = 0;
    let expr = parse_or(tokens, source, &mut pos, depth, max_depth, join)?;
    if pos < tokens.len() {
        // A token after a complete condition. Measured 2026-10-25 for an
        // operator (`#v = :v =`) and a path (`#v = :v #v = :v`); other tokens
        // keep the previous text.
        if is_operator_or_keyword(&tokens[pos])
            || matches!(tokens[pos], Token::Ident(_) | Token::NameRef(_))
        {
            return Err(syntax_fault(source, tokens, pos));
        }
        return Err(validation_err(&format!(
            "Invalid ConditionExpression: unexpected token at position {pos}"
        )));
    }
    Ok(expr)
}

fn parse_or(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    depth: &mut Depth<'_>,
    max_depth: usize,
    join: Join,
) -> Result<Expr, ConditionFault> {
    let mut terms = vec![parse_and(tokens, src, pos, depth, max_depth, join)?];
    while *pos < tokens.len() && tokens[*pos] == Token::Or {
        *pos += 1;
        terms.push(parse_and(tokens, src, pos, depth, max_depth, join)?);
    }
    Ok(join.join(terms, Expr::Or))
}

fn parse_and(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    depth: &mut Depth<'_>,
    max_depth: usize,
    join: Join,
) -> Result<Expr, ConditionFault> {
    let mut terms = vec![parse_not(tokens, src, pos, depth, max_depth, join)?];
    while *pos < tokens.len() && tokens[*pos] == Token::And {
        *pos += 1;
        terms.push(parse_not(tokens, src, pos, depth, max_depth, join)?);
    }
    Ok(join.join(terms, Expr::And))
}

fn parse_not(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    depth: &mut Depth<'_>,
    max_depth: usize,
    join: Join,
) -> Result<Expr, ConditionFault> {
    if *pos < tokens.len() && tokens[*pos] == Token::Not {
        *pos += 1;
        depth.level += 1;
        if depth.level > max_depth {
            return Err(too_deep().into());
        }
        let expr = parse_not(tokens, src, pos, depth, max_depth, join)?;
        depth.level -= 1;
        return Ok(Expr::Not(Box::new(expr)));
    }
    parse_primary(tokens, src, pos, depth, max_depth, join)
}

fn parse_primary(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    depth: &mut Depth<'_>,
    max_depth: usize,
    join: Join,
) -> Result<Expr, ConditionFault> {
    if *pos >= tokens.len() {
        if tokens.is_empty() {
            return Err(validation_err(
                "Invalid ConditionExpression: unexpected end of expression",
            ));
        }
        // Input ends where a condition is required (`#v = :v AND`): measured
        // 2026-10-25 as token "<EOF>" with the last token as the window.
        return Err(syntax_fault(src, tokens, *pos));
    }

    // Parenthesized expression
    if tokens[*pos] == Token::LParen {
        *pos += 1;
        depth.level += 1;
        if depth.level > max_depth {
            return Err(too_deep().into());
        }
        let expr = parse_or(tokens, src, pos, depth, max_depth, join)?;
        depth.level -= 1;
        parser_common::expect_token(tokens, pos, &Token::RParen, ")", "ConditionExpression")?;
        return Ok(expr);
    }

    // Operand (a path, a placeholder, or a function call), then a comparator,
    // BETWEEN, or IN. A function call with nothing after it is the condition
    // itself. This pass checks grammar only: whether that function may stand
    // alone, whether its name exists, and how many operands it takes are
    // checked afterwards by `validate_condition_semantics`, over the whole
    // parsed tree. Amazon DynamoDB reports every syntax error before any
    // semantic error, so `foo(pk) AND` is reported as the syntax error at the
    // end, not as the unknown function name that comes first in the text.
    // Deferring the semantic checks here gives the same precedence.
    //
    // `parse_operand` counts a function call as one nesting level. A call
    // that is the condition itself is not an operand and nests no level, so
    // it is parsed here directly.
    let left = if is_condition_call(tokens, *pos) {
        parse_function_call(tokens, src, pos, depth, max_depth)?
    } else {
        parse_operand(tokens, src, pos, depth, max_depth)?
    };

    if *pos < tokens.len() {
        if let Some(op) = try_comparator(&tokens[*pos]) {
            *pos += 1;
            let right = parse_operand(tokens, src, pos, depth, max_depth)?;
            return Ok(Expr::Compare {
                left: Box::new(left),
                op,
                right: Box::new(right),
            });
        }

        // BETWEEN operand AND operand
        if tokens[*pos] == Token::Between {
            *pos += 1;
            let low = parse_operand(tokens, src, pos, depth, max_depth)?;
            parser_common::expect_token(tokens, pos, &Token::And, "AND", "ConditionExpression")?;
            let high = parse_operand(tokens, src, pos, depth, max_depth)?;
            return Ok(Expr::Between {
                operand: Box::new(left),
                low: Box::new(low),
                high: Box::new(high),
            });
        }

        // IN (operand, operand, ...)
        if tokens[*pos] == Token::In {
            *pos += 1;
            // Any token but `(` after IN, and the end of input, answer the
            // syntax error (measured 2026-11-19: `#v IN IN (:v)` answers token
            // "IN", near "IN IN ("; `#v IN :v` token ":v"; `#v IN` token
            // "<EOF>", near "IN").
            if tokens.get(*pos) != Some(&Token::LParen) {
                return Err(syntax_fault(src, tokens, *pos));
            }
            *pos += 1;
            let mut list = vec![parse_operand(tokens, src, pos, depth, max_depth)?];
            while *pos < tokens.len() && tokens[*pos] == Token::Comma {
                *pos += 1;
                list.push(parse_operand(tokens, src, pos, depth, max_depth)?);
            }
            parser_common::expect_token(tokens, pos, &Token::RParen, ")", "ConditionExpression")?;
            return Ok(Expr::In {
                operand: Box::new(left),
                list,
            });
        }
    }

    if matches!(left, Expr::Function { .. }) {
        return Ok(left);
    }

    // Bare operand is not a valid condition on its own
    Err(validation_err(
        "Invalid ConditionExpression: expected comparison operator or function call",
    ))
}

fn parse_operand(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    depth: &mut Depth<'_>,
    max_depth: usize,
) -> Result<Expr, ConditionFault> {
    if *pos >= tokens.len() {
        // Input ends where an operand is required (`#v = :v AND NOT`).
        return Err(syntax_fault(src, tokens, *pos));
    }

    match &tokens[*pos] {
        Token::Placeholder(name) => {
            let expr = Expr::Placeholder(name.clone());
            *pos += 1;
            Ok(expr)
        }
        Token::Ident(name) => {
            // A function call, `size(path)` or any other name, nests one
            // level. Its name is checked by `validate_condition_semantics`.
            // When this call crosses the limit, that pass never runs, so its
            // name is checked here (see `depth_tests.rs`).
            if *pos + 1 < tokens.len() && tokens[*pos + 1] == Token::LParen {
                if depth.level >= max_depth {
                    if let Some(cuts) = depth.cuts.as_deref_mut() {
                        cuts.cross(pos, too_deep())?;
                        return Ok(deep_nest::leaf(name));
                    }
                    check_condition_call_name(name, true, ExpressionKind::Condition)?;
                    return Err(too_deep().into());
                }
                depth.level += 1;
                let call = parse_function_call(tokens, src, pos, depth, max_depth)?;
                depth.level -= 1;
                return Ok(call);
            }
            let elements = parser_common::parse_path(tokens, pos)?;
            Ok(Expr::Path(elements))
        }
        Token::NameRef(_) => {
            let elements = parser_common::parse_path(tokens, pos)?;
            Ok(Expr::Path(elements))
        }
        // An operator or keyword where an operand is required (`#v = = :v`,
        // `#v = :v AND AND #v = :v`, `AND #v = :v`): measured 2026-10-25.
        token if is_operator_or_keyword(token) => Err(syntax_fault(src, tokens, *pos)),
        _ => Err(validation_err(
            "Invalid ConditionExpression: expected attribute path or value placeholder",
        )),
    }
}

fn parse_function_call(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    depth: &mut Depth<'_>,
    max_depth: usize,
) -> Result<Expr, ConditionFault> {
    let name = match &tokens[*pos] {
        Token::Ident(n) => n.clone(),
        _ => {
            return Err(validation_err(
                "Invalid ConditionExpression: expected function name",
            ));
        }
    };
    *pos += 1;

    parser_common::expect_token(tokens, pos, &Token::LParen, "(", "ConditionExpression")?;

    // The grammar requires at least one operand between the parentheses. A
    // call with an empty operand list, `foo()` or `attribute_exists()`, is a
    // grammar error on the service, reported at the `)` with the text below,
    // before the function name or its operand count is looked at (measured
    // 2026-10-14 and again 2026-10-23, where `attribute_exists()` and `foo()`
    // both answered this text; `begins_with(pk)` with one operand is instead
    // the semantic operand-count error from `validate_condition_semantics`).
    if *pos < tokens.len() && tokens[*pos] == Token::RParen {
        return Err(validation_err(
            "Invalid ConditionExpression: Syntax error; token: \")\", near: \"()\"",
        ));
    }
    let mut args = vec![parse_operand(tokens, src, pos, depth, max_depth)?];
    while *pos < tokens.len() && tokens[*pos] == Token::Comma {
        *pos += 1;
        args.push(parse_operand(tokens, src, pos, depth, max_depth)?);
    }

    parser_common::expect_token(tokens, pos, &Token::RParen, ")", "ConditionExpression")?;

    Ok(Expr::Function { name, args })
}

fn try_comparator(token: &Token) -> Option<CompareOp> {
    match token {
        Token::Eq => Some(CompareOp::Eq),
        Token::Ne => Some(CompareOp::Ne),
        Token::Lt => Some(CompareOp::Lt),
        Token::Le => Some(CompareOp::Le),
        Token::Gt => Some(CompareOp::Gt),
        Token::Ge => Some(CompareOp::Ge),
        _ => None,
    }
}

/// Whether the tokens at `pos` start a function call with no comparator,
/// `BETWEEN` or `IN` after its closing parenthesis, that is, a call that is
/// the condition itself and not an operand.
fn is_condition_call(tokens: &[Token], pos: usize) -> bool {
    if !matches!(tokens.get(pos), Some(Token::Ident(_)))
        || tokens.get(pos + 1) != Some(&Token::LParen)
    {
        return false;
    }
    let mut open = 0_usize;
    for (i, token) in tokens.iter().enumerate().skip(pos + 1) {
        match token {
            Token::LParen => open += 1,
            Token::RParen => {
                open -= 1;
                if open == 0 {
                    return !tokens.get(i + 1).is_some_and(|next| {
                        try_comparator(next).is_some() || matches!(next, Token::Between | Token::In)
                    });
                }
            }
            _ => {}
        }
    }
    false
}

fn validation_err(msg: &str) -> ConditionFault {
    ConditionFault::Other(DynamoDbError::ValidationException(msg.to_owned()))
}

/// The service's syntax error at `pos`, as a [`ConditionFault::Syntax`].
fn syntax_fault(src: &str, tokens: &[Token], pos: usize) -> ConditionFault {
    ConditionFault::Syntax(syntax_error(ExpressionKind::Condition, src, tokens, pos))
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod tests;
