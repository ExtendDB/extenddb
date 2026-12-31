// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared parsing utilities for condition and update expression parsers.

use super::ast::PathElement;
use super::kind::ExpressionKind;
use super::syntax_error::syntax_error;
use super::tokenizer::Token;
use crate::error::DynamoDbError;

/// Parse a document path from a token stream.
///
/// Handles `ident`, `#name`, `.attr`, and `[index]` syntax.
/// Used by both the condition expression parser and the update expression parser.
///
/// A token the path grammar does not take, and the end of input where the
/// grammar needs a token, answer the service's syntax error at that token,
/// labelled with `kind`. A name
/// starts with a letter, so a number where a name belongs is such a token
/// (measured 2026-12-24: `1 = :v` answers token "1", near "1 ="; `a.1 = :v`
/// answers token "1", near ".1 ="). `source` is the text the tokens came
/// from, or empty.
///
/// The tokenizer reads `0` as a number of its own, so `l[01]` is the index `0`
/// and then the token `1`, a syntax error at the `1` (measured 2026-11-14,
/// 2026-11-17 and 2026-12-24). An index above 2147483647 parses here. The
/// semantic pass refuses it in an update or condition expression,
/// `Projection::compile` in a projection, and [`check_list_indexes`] in a key
/// condition.
pub fn parse_path(
    kind: ExpressionKind,
    tokens: &[Token],
    source: &str,
    pos: &mut usize,
) -> Result<Vec<PathElement>, DynamoDbError> {
    let mut elements = vec![parse_name(kind, tokens, source, pos)?];

    while *pos < tokens.len() {
        if tokens[*pos] == Token::Dot {
            *pos += 1;
            elements.push(parse_name(kind, tokens, source, pos)?);
        } else if tokens[*pos] == Token::LBracket {
            *pos += 1;
            match tokens.get(*pos) {
                Some(Token::Ident(digits)) if digits.bytes().all(|b| b.is_ascii_digit()) => {
                    elements.push(PathElement::Index(digits.parse().unwrap_or(usize::MAX)));
                    *pos += 1;
                }
                _ => return Err(syntax_error(kind, source, tokens, *pos)),
            }
            expect(kind, tokens, source, pos, &Token::RBracket)?;
        } else {
            break;
        }
    }

    Ok(elements)
}

/// Whether an identifier can name an attribute or a function: it does not start
/// with a digit. The service reads `1(a)` as the number `1` and refuses it at
/// the `1` (measured 2026-12-30: `1(a) = :v` answers token "1", near "1(").
#[must_use]
pub fn starts_like_a_name(name: &str) -> bool {
    !name.starts_with(|c: char| c.is_ascii_digit())
}

/// One attribute name of a path: an identifier that starts with a letter, or a
/// `#name`.
fn parse_name(
    kind: ExpressionKind,
    tokens: &[Token],
    source: &str,
    pos: &mut usize,
) -> Result<PathElement, DynamoDbError> {
    let element = match tokens.get(*pos) {
        Some(Token::Ident(name)) if starts_like_a_name(name) => {
            PathElement::Attribute(name.clone())
        }
        Some(Token::NameRef(name)) => PathElement::Attribute(format!("#{name}")),
        _ => return Err(syntax_error(kind, source, tokens, *pos)),
    };
    *pos += 1;
    Ok(element)
}

/// Take `expected` at the current position, or answer the service's syntax
/// error at that token, labelled with `kind`.
pub fn expect(
    kind: ExpressionKind,
    tokens: &[Token],
    source: &str,
    pos: &mut usize,
    expected: &Token,
) -> Result<(), DynamoDbError> {
    if tokens.get(*pos) != Some(expected) {
        return Err(syntax_error(kind, source, tokens, *pos));
    }
    *pos += 1;
    Ok(())
}

/// The first list index of an expression above 2147483647, the largest one
/// Amazon DynamoDB takes, as the request wrote it.
pub fn list_index_out_of_range(tokens: &[Token]) -> Option<&str> {
    tokens.windows(3).find_map(|window| match window {
        [Token::LBracket, Token::Ident(index), Token::RBracket]
            if index.parse::<i32>().is_err() =>
        {
            Some(index.as_str())
        }
        _ => None,
    })
}

/// Refuse [`list_index_out_of_range`] in a key condition. Run it once the
/// expression parses: DynamoDB answers a syntax error anywhere in the
/// expression first (measured 2026-11-17: `l[99999999999], l[01]` gets the
/// syntax error of `l[01]`).
pub fn check_list_indexes(tokens: &[Token]) -> Result<(), DynamoDbError> {
    list_index_out_of_range(tokens).map_or(Ok(()), |index| {
        Err(validation_err(&list_index_range_refusal(index)))
    })
}

/// Amazon DynamoDB's refusal of a list index out of range.
pub(crate) fn list_index_range_refusal(index: &str) -> String {
    format!("List index is not within the allowable range; index: [{index}]")
}

/// Expect a specific token at the current position.
pub fn expect_token(
    tokens: &[Token],
    pos: &mut usize,
    expected: &Token,
    label: &str,
    context: &str,
) -> Result<(), DynamoDbError> {
    if *pos >= tokens.len() || tokens[*pos] != *expected {
        return Err(DynamoDbError::ValidationException(format!(
            "Invalid {context}: expected '{label}'"
        )));
    }
    *pos += 1;
    Ok(())
}

/// Reject redundant parentheses: a parenthesised group whose
/// entire content is itself a single parenthesised group, such as `((x))`.
/// Returns the bare error body so each parser can prefix its own expression type.
pub fn check_redundant_parens(tokens: &[Token]) -> Result<(), String> {
    // Single-pass stack: one bool per unmatched '('.
    // true = the preceding token was also '(' (double-open), and that '(' is
    // not the parenthesis of a call or of an IN list: the service does not
    // count `size((a))`, `attribute_exists((a))` or `a IN ((:v))` (measured
    // 2026-12-30), and counts `size(((a)))`.
    // On ')', if popped is true AND the next token is ')', the group is redundant.
    let mut stack: Vec<bool> = Vec::new();
    let opens_a_call = |i: usize| i > 0 && matches!(tokens[i - 1], Token::Ident(_) | Token::In);

    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => {
                stack.push(i > 0 && tokens[i - 1] == Token::LParen && !opens_a_call(i - 1));
            }
            Token::RParen => {
                if let Some(true) = stack.pop()
                    && tokens.get(i + 1) == Some(&Token::RParen)
                {
                    return Err("The expression has redundant parentheses;".to_owned());
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn validation_err(msg: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(format!("Invalid expression: {msg}"))
}

#[cfg(test)]
#[path = "parser_common_tests.rs"]
mod tests;
