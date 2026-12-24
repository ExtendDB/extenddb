// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared parsing utilities for condition and update expression parsers.

use super::ast::PathElement;
use super::syntax_error::token_text;
use super::tokenizer::{Token, syntax_error};
use crate::error::DynamoDbError;

/// Parse a document path from a token stream.
///
/// Handles `ident`, `#name`, `.attr`, and `[index]` syntax.
/// Used by both the condition expression parser and the update expression parser.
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

/// Whether Amazon `DynamoDB` reports redundant parentheses in `tokens`, the
/// tokens read before a character the tokenizer refuses. The service answers
/// the parentheses only once its grammar has settled what the group is;
/// otherwise it answers the refused character. Measured 2026-12-24 in
/// us-east-1, 377 request shapes, each twice:
///
/// - The `(` of a function call or an `IN` list does not double the next
///   `(`: `attribute_exists((a)) $` and `a IN ((:v)) $` answer the `$`.
/// - A group inside an unclosed function call is not settled:
///   `list_append(((b)), :v $` answers the `$`.
/// - In an `UpdateExpression`, a run of `(` that opens the value after `=`
///   and is still open, with only `)` after the group, is not settled:
///   `SET a = (((:v)) $` answers the `$`, `SET a = :w + (((:v)) $` the
///   parentheses.
/// - In a condition, a run of `(` at the start of a condition (first, or
///   after `AND`, `OR` or `NOT`) that holds no comparison or logic keyword
///   is not settled when the run is still open or holds no function call:
///   `((a)) $` and `(((size(a))) $` answer the `$`, `((size(a))) $` and
///   `((a = :v)) $` the parentheses.
///
/// shortcut: fitted to the measured shapes, not a copy of the service's
/// parser; revisit when a new measured shape disagrees.
pub fn prefix_has_redundant_parens(tokens: &[Token], update: bool) -> bool {
    let opens_list = |i: usize| i > 0 && matches!(tokens[i - 1], Token::Ident(_) | Token::In);
    let opens_call = |i: usize| i > 0 && matches!(tokens[i - 1], Token::Ident(_));
    // (index of the '(', whether it doubles the '(' before it)
    let mut stack: Vec<(usize, bool)> = Vec::new();
    // (index of the inner ')', index of its doubled '(')
    let mut groups = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => {
                let doubled = i > 0 && tokens[i - 1] == Token::LParen && !opens_list(i - 1);
                stack.push((i, doubled));
            }
            Token::RParen => {
                if let Some((open, true)) = stack.pop()
                    && tokens.get(i + 1) == Some(&Token::RParen)
                {
                    groups.push((i, open));
                }
            }
            _ => {}
        }
    }
    let still_open = |k: usize| stack.iter().any(|&(open, _)| open == k);
    groups.into_iter().any(|(close, open)| {
        if stack.iter().any(|&(o, _)| o < open && opens_call(o)) {
            return false;
        }
        let mut start = open;
        while start > 0 && tokens[start - 1] == Token::LParen && !opens_list(start - 1) {
            start -= 1;
        }
        let unsettled = if update {
            let only_closing = tokens[close + 1..].iter().all(|t| *t == Token::RParen);
            still_open(start) && start > 0 && tokens[start - 1] == Token::Eq && only_closing
        } else {
            let body = &tokens[start..];
            let at_condition =
                start == 0 || matches!(tokens[start - 1], Token::And | Token::Or | Token::Not);
            let decided = body.iter().any(|t| {
                matches!(
                    t,
                    Token::Eq
                        | Token::Ne
                        | Token::Lt
                        | Token::Le
                        | Token::Gt
                        | Token::Ge
                        | Token::And
                        | Token::Or
                        | Token::Not
                        | Token::Between
                        | Token::In
                )
            });
            let has_call = body
                .windows(2)
                .any(|w| matches!(w[0], Token::Ident(_)) && w[1] == Token::LParen);
            at_condition && !decided && (still_open(start) || !has_call)
        };
        !unsettled
    })
}

fn validation_err(msg: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(format!("Invalid expression: {msg}"))
}

#[cfg(test)]
#[path = "parser_common_tests.rs"]
mod tests;
