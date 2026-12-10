// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared parsing utilities for condition and update expression parsers.

use super::ast::PathElement;
use super::tokenizer::Token;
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

/// Whether `message` is the refusal [`check_path_levels`] builds, behind its
/// `Invalid <Kind>: ` prefix. Only the sentence right after the prefix counts:
/// a later error can quote a resolved attribute name that holds the same words.
#[must_use]
pub fn is_path_levels_error(message: &str) -> bool {
    message.strip_prefix("Invalid ").is_some_and(|rest| {
        rest.split_once(": ").is_some_and(|(_, body)| {
            body.starts_with("The document path has too many nesting levels;")
        })
    })
}

/// Parse a document path from a token stream.
///
/// Handles `ident`, `#name`, `.attr`, and `[index]` syntax. It does not count
/// levels: the service counts each path once its `#name` elements resolve, in
/// written order, ahead of every other check but the syntax, so the semantic
/// passes and `Projection::compile` check the count first.
/// Used by the condition, update and projection expression parsers.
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
            if let Some(Token::Ident(idx_str)) = tokens.get(*pos) {
                let idx: usize = idx_str
                    .parse()
                    .map_err(|_| validation_err("expected numeric index in brackets"))?;
                elements.push(PathElement::Index(idx));
                *pos += 1;
            } else {
                return Err(validation_err("expected numeric index in brackets"));
            }
            expect_token(tokens, pos, &Token::RBracket, "]", "expression")?;
        } else {
            break;
        }
    }

    Ok(elements)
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
mod path_levels_tests {
    use super::*;

    #[test]
    fn only_the_sentence_after_the_prefix_is_the_levels_refusal() {
        let own = format!(
            "Invalid UpdateExpression: {}",
            check_path_levels(33).unwrap_err()
        );
        assert!(is_path_levels_error(&own));
        for other in [
            "Invalid UpdateExpression: Two document paths overlap with each other; must remove \
             or rewrite one of these paths; path one: [too many nesting levels]",
            "Invalid UpdateExpression: Syntax error; token: \": The document path has too many \
             nesting levels;\"",
            "The document path has too many nesting levels; nesting levels: 33",
        ] {
            assert!(!is_path_levels_error(other), "{other}");
        }
    }
}
