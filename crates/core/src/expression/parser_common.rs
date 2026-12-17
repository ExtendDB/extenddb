// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared parsing utilities for condition and update expression parsers.

use super::ast::PathElement;
use super::syntax_error::token_text;
use super::tokenizer::{Token, syntax_error};
use crate::error::DynamoDbError;

/// The most levels a document path may have: its first attribute and each
/// attribute or index step after it. The service refuses a path with 33
/// levels and accepts one with 32 (measured 2026-12-07 on a `SET` and a
/// `REMOVE` path in `UpdateItem` and PartiQL `UPDATE`, and on a condition, a
/// filter, a key condition and a projection).
pub const MAX_PATH_LEVELS: usize = 32;

/// Refuse a document path of more than [`MAX_PATH_LEVELS`] levels, naming its
/// level count.
///
/// # Errors
///
/// Returns the service's message, without an expression prefix.
pub fn check_path_levels(levels: usize) -> Result<(), String> {
    if levels > MAX_PATH_LEVELS {
        return Err(format!(
            "The document path has too many nesting levels; nesting levels: {levels}"
        ));
    }
    Ok(())
}

/// Parse a document path from a token stream.
///
/// Handles `ident`, `#name`, `.attr`, and `[index]` syntax. It does not count
/// levels: the service counts each path once its `#name` elements resolve, in
/// written order, ahead of every other check but the syntax, so the semantic
/// passes and `Projection::compile` check the count first.
/// Used by the condition, update and projection expression parsers.
///
/// An index of two or more digits that starts with `0` is a syntax error (see
/// [`leading_zero_error`]). An index above 2147483647 parses here. The
/// semantic pass refuses it in an update or condition expression,
/// `Projection::compile` in a projection, and [`check_list_indexes`] in a key
/// condition.
pub fn parse_path(tokens: &[Token], pos: &mut usize) -> Result<Vec<PathElement>, DynamoDbError> {
    let mut elements = Vec::new();

    match &tokens.get(*pos) {
        Some(Token::Ident(name)) => {
            elements.push(PathElement::Attribute(name.clone()));
            *pos += 1;
        }
        Some(Token::NameRef(name)) => {
            elements.push(PathElement::Attribute(format!("#{name}")));
            *pos += 1;
        }
        _ => {
            return Err(validation_err("expected attribute name"));
        }
    }

    while *pos < tokens.len() {
        if tokens[*pos] == Token::Dot {
            *pos += 1;
            match &tokens.get(*pos) {
                Some(Token::Ident(name)) => {
                    elements.push(PathElement::Attribute(name.clone()));
                    *pos += 1;
                }
                Some(Token::NameRef(name)) => {
                    elements.push(PathElement::Attribute(format!("#{name}")));
                    *pos += 1;
                }
                _ => {
                    return Err(validation_err("expected attribute name after '.'"));
                }
            }
        } else if tokens[*pos] == Token::LBracket {
            *pos += 1;
            match tokens.get(*pos) {
                Some(Token::Ident(digits)) if digits.bytes().all(|b| b.is_ascii_digit()) => {
                    if digits.len() > 1 && digits.starts_with('0') {
                        return Err(leading_zero_error(digits, tokens.get(*pos + 1)));
                    }
                    elements.push(PathElement::Index(digits.parse().unwrap_or(usize::MAX)));
                    *pos += 1;
                }
                _ => return Err(validation_err("expected numeric index in brackets")),
            }
            expect_token(tokens, pos, &Token::RBracket, "]", "expression")?;
        } else {
            break;
        }
    }

    Ok(elements)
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

/// The syntax error of a list index of two or more digits that starts with
/// `0`. Amazon DynamoDB reads an index as `0` or as a number that starts with
/// 1 to 9, so `l[01]` is the index `0` followed by the token `1` (measured
/// 2026-11-14 and 2026-11-17). The near text is the token before, the token
/// and the token after. `next` is the token after the digits. The tokens keep
/// no white space, so `l[01 ]` is near `01]` here and near `01 ]` on DynamoDB.
fn leading_zero_error(digits: &str, next: Option<&Token>) -> DynamoDbError {
    fn first(text: &str) -> (&str, &str) {
        text.split_at(if text.starts_with('0') { 1 } else { text.len() })
    }
    let (token, rest) = first(&digits[1..]);
    let after = if rest.is_empty() {
        next.map(token_text).unwrap_or_default()
    } else {
        first(rest).0.to_owned()
    };
    validation_err(&syntax_error(token, &format!("0{token}{after}")))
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
    // true = the preceding token was also '(' (double-open).
    // On ')', if popped is true AND the next token is ')', the group is redundant.
    let mut stack: Vec<bool> = Vec::new();

    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => {
                stack.push(i > 0 && tokens[i - 1] == Token::LParen);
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
