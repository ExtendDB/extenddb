// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Update expression parser.
//!
//! Parses `UpdateExpression` strings into a list of `UpdateAction`s.
//! Phase 3 supports SET and REMOVE actions.
//!
//! Grammar:
//! ```text
//! update_expr → action_clause ( action_clause )*
//! action_clause → SET set_action ( ',' set_action )*
//!               | REMOVE remove_action ( ',' remove_action )*
//! set_action → path '=' value_expr
//! value_expr → operand ( ('+' | '-') operand )?
//! remove_action → path
//! ```
//!
//! A parenthesized value and a function call each nest one level. Past
//! `max_expression_depth` levels the expression is refused before the parser
//! recurses further, so the stack a parse takes stays bounded whatever the
//! size and token limits allow. The call that crosses the limit is checked by
//! name, and a call the semantic pass refuses gets that refusal instead of the
//! depth error. No other call is checked. The handlers answer such an
//! expression with `deep_nest`, which reads it to the end in chunks.

use super::ast::{ArithOp, Expr, UpdateAction};
use super::deep_nest::{self, Cuts};
use super::kind::ExpressionKind;
use super::parser_common;
use super::reserved_words::validate_no_reserved_words;
use super::semantics::check_update_call_name;
use super::syntax_error::{is_operator_or_keyword, syntax_error};
use super::tokenizer::Token;
use crate::error::DynamoDbError;

const KIND: ExpressionKind = ExpressionKind::Update;

/// The nesting depth `parse_update` allows, the default of
/// `max_expression_depth`.
const DEFAULT_MAX_DEPTH: usize = 150;

/// The nesting levels a parse has entered, and the most it may enter.
struct Nesting<'c> {
    depth: usize,
    max_depth: usize,
    /// Report a reserved word written ahead of the crossing before the
    /// refusal of the crossing (see [`parse_update_sections_reserved`]).
    reserved_ahead: bool,
    /// Let a group that is a function operand or an operand of `+` or `-`
    /// hold a sum, as the `PartiQL` translation writes one (see
    /// [`parse_single_operand`]).
    sums_in_groups: bool,
    /// With chunks, a call that crosses the limit ends the chunk (see
    /// `deep_nest`).
    cuts: Option<&'c mut Cuts>,
}

impl<'c> Nesting<'c> {
    fn new(max_depth: usize, reserved_ahead: bool, sums_in_groups: bool) -> Self {
        Self {
            depth: 0,
            max_depth,
            reserved_ahead,
            sums_in_groups,
            cuts: None,
        }
    }

    fn cutting(max_depth: usize, sums_in_groups: bool, cuts: &'c mut Cuts) -> Self {
        Self {
            depth: 0,
            max_depth,
            reserved_ahead: false,
            sums_in_groups,
            cuts: Some(cuts),
        }
    }

    /// Called before entering a level: at the crossing, a reserved word
    /// written ahead of it comes first, as on Amazon `DynamoDB`.
    fn check_ahead(&self, tokens: &[Token], end: usize) -> Result<(), DynamoDbError> {
        if self.reserved_ahead && self.depth >= self.max_depth {
            validate_no_reserved_words(&tokens[..end])?;
        }
        Ok(())
    }

    /// Enter one level, refusing the expression past `max_depth`.
    fn enter(&mut self) -> Result<(), DynamoDbError> {
        self.depth += 1;
        if self.depth > self.max_depth {
            return Err(too_deep());
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.depth -= 1;
    }
}

/// One `SET`, `REMOVE`, `ADD`, or `DELETE` section of a parsed update
/// expression: its keyword and the range of actions it holds, in expression
/// order. A keyword may appear more than once in the parse; the semantic pass
/// reports the repetition after it has checked the section's own actions, as
/// Amazon DynamoDB does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateSection {
    pub keyword: &'static str,
    pub actions: std::ops::Range<usize>,
}

/// The grammar-level result of parsing an `UpdateExpression`: the actions in
/// expression order and the sections that group them.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedUpdate {
    pub actions: Vec<UpdateAction>,
    pub sections: Vec<UpdateSection>,
}

/// Parse an update expression token stream into a list of actions, with the
/// grammar-only checks plus the repeated-section rule, and the default depth
/// limit.
///
/// Callers that go on to run [`validate_update_semantics`](super::semantics::validate_update_semantics) should use
/// [`parse_update_sections`] instead; this entry point serves the storage
/// crates' tests and other callers that need only a parsed action list.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or depth exceeded.
pub fn parse_update(tokens: &[Token]) -> Result<Vec<UpdateAction>, DynamoDbError> {
    let parsed = parse_update_sections(tokens, "", DEFAULT_MAX_DEPTH)?;
    check_sections_unique(&parsed.sections)?;
    Ok(parsed.actions)
}

/// Parse an update expression whose tokens came from `source`, with the
/// repeated-section rule, nesting at most `max_depth` levels of parentheses
/// and function calls. A syntax error quotes the source window around the
/// offending token as Amazon `DynamoDB` does. An empty `source` joins the
/// token texts instead.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or depth exceeded.
pub fn parse_update_from(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
) -> Result<Vec<UpdateAction>, DynamoDbError> {
    let parsed = parse_update_sections(tokens, source, max_depth)?;
    check_sections_unique(&parsed.sections)?;
    Ok(parsed.actions)
}

/// [`parse_update_from`] for an update translated from a `PartiQL`
/// statement, where a group may hold a sum: the service runs
/// `SET a = if_not_exists(q, (a + 1) + 1)` in a statement (measured
/// 2026-11-06), and the translation writes the argument as
/// `((a + 1) + 1)`. It runs `SET a = (n + 1) + 1` and `SET a = n + (1 + 1)`
/// too (measured 2026-12-25).
///
/// # Errors
///
/// As [`parse_update_from`].
pub fn parse_translated_update(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
) -> Result<Vec<UpdateAction>, DynamoDbError> {
    let parsed = parse_update_sections_reserved(tokens, source, max_depth, false, true)?;
    check_sections_unique(&parsed.sections)?;
    Ok(parsed.actions)
}

/// Grammar pass over an `UpdateExpression`.
///
/// Only syntax is checked here: the section keywords, the shape of each
/// action, and balanced parentheses. Any identifier followed by `(` parses
/// as a function call with its name kept as written, operand counts are not
/// checked, and a section keyword may repeat. Amazon DynamoDB reports every
/// syntax error ahead of every semantic one, so the semantic rules (function
/// names, operand counts and types, undefined references, repeated sections,
/// overlapping paths) run afterwards in [`validate_update_semantics`](super::semantics::validate_update_semantics) over
/// the returned tree.
///
/// A syntax error quotes the window of `source` around the offending token
/// as Amazon `DynamoDB` does. An empty `source` joins the token texts
/// instead.
///
/// The parse nests at most `max_depth` levels of parentheses and function
/// calls.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors or depth exceeded.
pub fn parse_update_sections(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
) -> Result<ParsedUpdate, DynamoDbError> {
    parse_update_sections_reserved(tokens, source, max_depth, false, false)
}

/// [`parse_update_sections`], and with `reserved_ahead` a reserved word
/// written ahead of the call or parenthesis that crosses `max_depth` is
/// reported instead of the crossing's own refusal (measured 2026-12-16:
/// `SET out = :n, b = ` and 151 nested `list_append(b, ` report `out`).
/// With `sums_in_groups` a group that is a function operand or an operand
/// of `+` or `-` may hold a sum, as in an update translated from `PartiQL` (see
/// [`parse_translated_update`]).
///
/// # Errors
///
/// As [`parse_update_sections`], and the reserved-word error above.
pub fn parse_update_sections_reserved(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    reserved_ahead: bool,
    sums_in_groups: bool,
) -> Result<ParsedUpdate, DynamoDbError> {
    parse_sections(
        tokens,
        source,
        &mut Nesting::new(max_depth, reserved_ahead, sums_in_groups),
    )
}

/// [`parse_update_sections`] cutting the expression into chunks at the
/// calls that cross `max_depth` (see `deep_nest`).
pub(super) fn parse_sections_cutting(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    sums_in_groups: bool,
    cuts: &mut Cuts,
) -> Result<ParsedUpdate, DynamoDbError> {
    parse_sections(
        tokens,
        source,
        &mut Nesting::cutting(max_depth, sums_in_groups, cuts),
    )
}

/// Parse the SET operand at `*pos`, a call that crossed `max_depth`, as a
/// chunk of its own (see `deep_nest`).
pub(super) fn parse_operand_cutting(
    tokens: &[Token],
    source: &str,
    pos: &mut usize,
    max_depth: usize,
    sums_in_groups: bool,
    cuts: &mut Cuts,
) -> Result<Expr, DynamoDbError> {
    let nesting = &mut Nesting::cutting(max_depth, sums_in_groups, cuts);
    parse_set_operand(tokens, source, pos, nesting)
}

fn parse_sections(
    tokens: &[Token],
    source: &str,
    nesting: &mut Nesting<'_>,
) -> Result<ParsedUpdate, DynamoDbError> {
    parser_common::check_redundant_parens(tokens).map_err(|msg| {
        DynamoDbError::ValidationException(format!("Invalid UpdateExpression: {msg}"))
    })?;

    let mut pos = 0;
    let mut actions = Vec::new();
    let mut sections: Vec<UpdateSection> = Vec::new();

    while pos < tokens.len() {
        let start = actions.len();
        let keyword = match &tokens[pos] {
            Token::Set => {
                pos += 1;
                parse_set_actions(tokens, source, &mut pos, &mut actions, nesting)?;
                "SET"
            }
            Token::Remove => {
                pos += 1;
                parse_remove_actions(tokens, source, &mut pos, &mut actions)?;
                "REMOVE"
            }
            Token::Add => {
                pos += 1;
                parse_add_actions(tokens, source, &mut pos, &mut actions)?;
                "ADD"
            }
            Token::Delete => {
                pos += 1;
                parse_delete_actions(tokens, source, &mut pos, &mut actions)?;
                "DELETE"
            }
            // A token where a section keyword is required, such as the second
            // `+` of `SET #v = :v + :v + :v`, which answers token "+", near
            // ":v + :v" (measured 2026-10-25).
            _ => return Err(syntax_error(KIND, source, tokens, pos)),
        };
        sections.push(UpdateSection {
            keyword,
            actions: start..actions.len(),
        });
    }

    if actions.is_empty() {
        return Err(validation_err(
            "Invalid UpdateExpression: expression must contain at least one action",
        ));
    }

    Ok(ParsedUpdate { actions, sections })
}

/// Each of SET, REMOVE, ADD, and DELETE may open one section. The first
/// repeated section in order of appearance is named.
pub(crate) fn check_sections_unique(sections: &[UpdateSection]) -> Result<(), DynamoDbError> {
    for (i, section) in sections.iter().enumerate() {
        if sections[..i].iter().any(|s| s.keyword == section.keyword) {
            return Err(repeated_section_err(section.keyword));
        }
    }
    Ok(())
}

pub(crate) fn repeated_section_err(keyword: &str) -> DynamoDbError {
    validation_err(&format!(
        "Invalid UpdateExpression: The \"{keyword}\" section can only be used once in an update expression;"
    ))
}

/// Parse the path that starts an action. Input that ends here (`REMOVE`,
/// `SET #v = :v,`) or an operator here (`SET = :v`) is a syntax error in the
/// service's wording (measured 2026-10-25).
fn parse_action_path(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
) -> Result<Vec<super::ast::PathElement>, DynamoDbError> {
    match tokens.get(*pos) {
        None => Err(syntax_error(KIND, src, tokens, *pos)),
        Some(token) if is_operator_or_keyword(token) => Err(syntax_error(KIND, src, tokens, *pos)),
        _ => parser_common::parse_path(tokens, pos),
    }
}

fn parse_set_actions(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    actions: &mut Vec<UpdateAction>,
    nesting: &mut Nesting<'_>,
) -> Result<(), DynamoDbError> {
    loop {
        let path = parse_action_path(tokens, src, pos)?;
        // `SET #v :v` answers token ":v", near "#v :v" (measured 2026-10-25);
        // end of input and an operator or keyword here follow the same rule.
        // Any other token keeps the previous text.
        match tokens.get(*pos) {
            Some(Token::Eq) => {}
            None | Some(Token::Placeholder(_)) => {
                return Err(syntax_error(KIND, src, tokens, *pos));
            }
            Some(token) if is_operator_or_keyword(token) => {
                return Err(syntax_error(KIND, src, tokens, *pos));
            }
            Some(_) => {
                parser_common::expect_token(tokens, pos, &Token::Eq, "=", "UpdateExpression")?;
            }
        }
        *pos += 1;
        let value = parse_value_expr(tokens, src, pos, nesting)?;
        actions.push(UpdateAction::Set { path, value });

        if *pos < tokens.len() && tokens[*pos] == Token::Comma {
            *pos += 1;
        } else {
            break;
        }
    }
    Ok(())
}

fn parse_remove_actions(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    actions: &mut Vec<UpdateAction>,
) -> Result<(), DynamoDbError> {
    loop {
        let path = parse_action_path(tokens, src, pos)?;
        actions.push(UpdateAction::Remove { path });

        if *pos < tokens.len() && tokens[*pos] == Token::Comma {
            *pos += 1;
        } else {
            break;
        }
    }
    Ok(())
}

/// Parse a SET value expression: `operand` or `operand +/- operand`.
///
/// A group that holds a sum is a whole SET value, never an operand of `+`
/// or `-`: `SET a = (z + :v) + s` answers token "+", near ") + s", and
/// `SET a = s + (z + :v)` answers token "+", near "z + :v" (measured
/// 2026-12-25).
fn parse_value_expr(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    nesting: &mut Nesting<'_>,
) -> Result<Expr, DynamoDbError> {
    let left = parse_set_operand(tokens, src, pos, nesting)?;

    if *pos < tokens.len() {
        let arith_op = match &tokens[*pos] {
            Token::Plus => Some(ArithOp::Add),
            Token::Minus => Some(ArithOp::Sub),
            _ => None,
        };
        if let Some(op) = arith_op {
            // Only a group yields an Arithmetic operand here.
            if !nesting.sums_in_groups && matches!(left, Expr::Arithmetic { .. }) {
                return Err(syntax_error(KIND, src, tokens, *pos));
            }
            *pos += 1;
            let right = parse_single_operand(tokens, src, pos, nesting)?;
            return Ok(Expr::Arithmetic {
                left: Box::new(left),
                op,
                right: Box::new(right),
            });
        }
    }

    Ok(left)
}

/// Parse a SET operand: path, placeholder, or function call.
///
/// Any identifier followed by `(` is a function call, with the name kept as
/// written. This pass checks grammar only: whether the name exists, its case,
/// and its operand count are checked afterwards by
/// `validate_update_semantics`, over the whole parsed expression. The call
/// that crosses the depth limit is the exception: that pass never runs, so its
/// name is checked here (see `depth_tests.rs`). Amazon DynamoDB reports every
/// syntax error before any semantic error (measured 2026-10-14: `SET x =
/// foo(x), b = ` reports the syntax error at the end, not the unknown function
/// name), and deferring the semantic checks gives the same precedence.
fn parse_set_operand(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    nesting: &mut Nesting<'_>,
) -> Result<Expr, DynamoDbError> {
    if *pos >= tokens.len() {
        // `SET #v = :v +` answers token "<EOF>", near "+" (measured 2026-10-25).
        return Err(syntax_error(KIND, src, tokens, *pos));
    }

    match &tokens[*pos] {
        Token::Placeholder(name) => {
            let expr = Expr::Placeholder(name.clone());
            *pos += 1;
            Ok(expr)
        }
        Token::Ident(name) => {
            if *pos + 1 < tokens.len() && tokens[*pos + 1] == Token::LParen {
                nesting.check_ahead(tokens, *pos)?;
                if nesting.depth >= nesting.max_depth {
                    if let Some(cuts) = nesting.cuts.as_deref_mut() {
                        cuts.cross(pos, too_deep())?;
                        return Ok(deep_nest::leaf(name));
                    }
                    check_update_call_name(name)?;
                }
                nesting.enter()?;
                let call = parse_set_function_call(tokens, src, pos, nesting)?;
                nesting.leave();
                Ok(call)
            } else {
                parser_common::parse_path(tokens, pos).map(Expr::Path)
            }
        }
        Token::NameRef(_) => parser_common::parse_path(tokens, pos).map(Expr::Path),
        Token::LParen => {
            *pos += 1; // consume '('
            nesting.check_ahead(tokens, *pos)?;
            nesting.enter()?;
            let expr = parse_value_expr(tokens, src, pos, nesting)?;
            nesting.leave();
            if *pos >= tokens.len() || tokens[*pos] != Token::RParen {
                return Err(validation_err(
                    "Invalid UpdateExpression: expected closing ')'",
                ));
            }
            *pos += 1; // consume ')'
            Ok(expr)
        }
        // An operator where an operand is required: `SET #v = = :v` answers
        // token "=", near "= = :v"; `SET #v = :v + + :v` answers token "+",
        // near "+ + :v" (measured 2026-10-25).
        token if is_operator_or_keyword(token) => Err(syntax_error(KIND, src, tokens, *pos)),
        _ => Err(validation_err(
            "Invalid UpdateExpression: expected path, placeholder, or function",
        )),
    }
}

fn parse_set_function_call(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    nesting: &mut Nesting<'_>,
) -> Result<Expr, DynamoDbError> {
    let name = match &tokens[*pos] {
        Token::Ident(n) => n.clone(),
        _ => {
            return Err(validation_err(
                "Invalid UpdateExpression: expected function name",
            ));
        }
    };
    *pos += 1;
    parser_common::expect_token(tokens, pos, &Token::LParen, "(", "UpdateExpression")?;

    // The grammar requires at least one operand between the parentheses. A
    // call with an empty operand list, `foo()`, is a grammar error on the
    // service, reported at the `)` with the text below, before the function
    // name is looked at (measured 2026-10-14).
    if *pos < tokens.len() && tokens[*pos] == Token::RParen {
        return Err(validation_err(
            "Invalid UpdateExpression: Syntax error; token: \")\", near: \"()\"",
        ));
    }
    let mut args = vec![parse_single_operand(tokens, src, pos, nesting)?];
    while *pos < tokens.len() && tokens[*pos] == Token::Comma {
        *pos += 1;
        args.push(parse_single_operand(tokens, src, pos, nesting)?);
    }

    parser_common::expect_token(tokens, pos, &Token::RParen, ")", "UpdateExpression")?;
    Ok(Expr::Function { name, args })
}

/// Parse a function operand or the right operand of `+` or `-`. A group
/// here holds one operand, never a sum: `if_not_exists(a, (:n + :n))`
/// answers token "+", near ":n + :n", where `if_not_exists(a, (:n))` and
/// `SET a = (:n + :n)` are accepted (measured 2026-12-24).
fn parse_single_operand(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    nesting: &mut Nesting<'_>,
) -> Result<Expr, DynamoDbError> {
    if nesting.sums_in_groups || tokens.get(*pos) != Some(&Token::LParen) {
        return parse_set_operand(tokens, src, pos, nesting);
    }
    *pos += 1; // consume '('
    nesting.check_ahead(tokens, *pos)?;
    nesting.enter()?;
    let expr = parse_single_operand(tokens, src, pos, nesting)?;
    nesting.leave();
    if tokens.get(*pos) != Some(&Token::RParen) {
        return Err(syntax_error(KIND, src, tokens, *pos));
    }
    *pos += 1; // consume ')'
    Ok(expr)
}

/// Parse ADD actions: `ADD path value (, path value)*`
fn parse_add_actions(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    actions: &mut Vec<UpdateAction>,
) -> Result<(), DynamoDbError> {
    loop {
        let path = parse_action_path(tokens, src, pos)?;
        let value = parse_add_delete_value(tokens, src, pos)?;
        actions.push(UpdateAction::Add { path, value });
        if *pos < tokens.len() && tokens[*pos] == Token::Comma {
            *pos += 1;
        } else {
            break;
        }
    }
    Ok(())
}

/// Parse DELETE actions: `DELETE path value (, path value)*`
fn parse_delete_actions(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
    actions: &mut Vec<UpdateAction>,
) -> Result<(), DynamoDbError> {
    loop {
        let path = parse_action_path(tokens, src, pos)?;
        let value = parse_add_delete_value(tokens, src, pos)?;
        actions.push(UpdateAction::Delete { path, value });
        if *pos < tokens.len() && tokens[*pos] == Token::Comma {
            *pos += 1;
        } else {
            break;
        }
    }
    Ok(())
}

/// Parse the value of an ADD or DELETE action, which must be a placeholder.
/// Any other token, and the end of input, answer the service's syntax error
/// (measured 2026-11-19: `ADD #v = :v` and `DELETE #v = :v` answer token
/// "=", near "#v = :v"; `ADD #v` answers token "<EOF>", near "#v"; `ADD #v
/// #w` answers token "#w", near "#v #w").
fn parse_add_delete_value(
    tokens: &[Token],
    src: &str,
    pos: &mut usize,
) -> Result<Expr, DynamoDbError> {
    match tokens.get(*pos) {
        Some(Token::Placeholder(name)) => {
            let expr = Expr::Placeholder(name.clone());
            *pos += 1;
            Ok(expr)
        }
        _ => Err(syntax_error(KIND, src, tokens, *pos)),
    }
}

fn too_deep() -> DynamoDbError {
    validation_err("Invalid UpdateExpression: expression nesting depth exceeded")
}

fn validation_err(msg: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(msg.to_owned())
}

#[cfg(test)]
#[path = "update_parser_tests.rs"]
mod tests;
