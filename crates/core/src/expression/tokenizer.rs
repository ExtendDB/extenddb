// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Expression tokenizer: converts expression strings into token streams.
//!
//! Handles the complete `DynamoDB` expression grammar including identifiers,
//! `#name` references, `:value` placeholders, operators, and keywords.

use crate::error::DynamoDbError;

/// Token produced by the tokenizer.
#[derive(Debug, Clone, PartialEq)]
pub enum Token {
    /// Bare identifier (attribute name).
    Ident(String),
    /// `#name` reference.
    NameRef(String),
    /// `:value` placeholder.
    Placeholder(String),
    // Operators
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Comma,
    Dot,
    LBracket,
    RBracket,
    LParen,
    RParen,
    // Keywords (case-insensitive)
    And,
    Or,
    Not,
    Between,
    In,
    Set,
    Remove,
    Add,
    Delete,
}

/// Tokenize an expression string into a sequence of tokens.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for invalid characters or
/// unterminated tokens.
pub fn tokenize(input: &str) -> Result<Vec<Token>, DynamoDbError> {
    tokenize_with_limit(input, 4096)
}

/// Tokenize with an explicit token count limit.
///
/// # Errors
///
/// Returns `ValidationException` if the token count exceeds `max_tokens`, or
/// for input that is not empty and holds only spaces, tabs, line feeds or
/// carriage returns (the syntax error with the whole input in `near`).
pub fn tokenize_with_limit(input: &str, max_tokens: usize) -> Result<Vec<Token>, DynamoDbError> {
    let mut tokens = Vec::new();
    let bytes = input.as_bytes();
    let mut i = 0;

    let mut prev_start: Option<usize> = None;
    while i < bytes.len() {
        let tok_start = i;
        let before = tokens.len();
        match bytes[i] {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'(' => {
                push_token(&mut tokens, Token::LParen, max_tokens)?;
                i += 1;
            }
            b')' => {
                push_token(&mut tokens, Token::RParen, max_tokens)?;
                i += 1;
            }
            b'[' => {
                push_token(&mut tokens, Token::LBracket, max_tokens)?;
                i += 1;
            }
            b']' => {
                push_token(&mut tokens, Token::RBracket, max_tokens)?;
                i += 1;
            }
            b',' => {
                push_token(&mut tokens, Token::Comma, max_tokens)?;
                i += 1;
            }
            b'.' => {
                push_token(&mut tokens, Token::Dot, max_tokens)?;
                i += 1;
            }
            b'+' => {
                push_token(&mut tokens, Token::Plus, max_tokens)?;
                i += 1;
            }
            b'-' => {
                push_token(&mut tokens, Token::Minus, max_tokens)?;
                i += 1;
            }
            b'=' => {
                push_token(&mut tokens, Token::Eq, max_tokens)?;
                i += 1;
            }
            b'<' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    push_token(&mut tokens, Token::Ne, max_tokens)?;
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    push_token(&mut tokens, Token::Le, max_tokens)?;
                    i += 2;
                } else {
                    push_token(&mut tokens, Token::Lt, max_tokens)?;
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    push_token(&mut tokens, Token::Ge, max_tokens)?;
                    i += 2;
                } else {
                    push_token(&mut tokens, Token::Gt, max_tokens)?;
                    i += 1;
                }
            }
            b'#' => {
                i += 1;
                let start = i;
                while i < bytes.len() && is_ident_char(bytes[i]) {
                    i += 1;
                }
                if i == start {
                    parens_ahead(&tokens, None)?;
                    return Err(validation_err(
                        "Invalid expression: empty name reference '#'",
                    ));
                }
                push_token(
                    &mut tokens,
                    Token::NameRef(input[start..i].to_owned()),
                    max_tokens,
                )?;
            }
            b':' => {
                i += 1;
                let start = i;
                while i < bytes.len() && is_ident_char(bytes[i]) {
                    i += 1;
                }
                if i == start {
                    parens_ahead(&tokens, None)?;
                    return Err(validation_err(
                        "Invalid expression: empty value placeholder ':'",
                    ));
                }
                push_token(
                    &mut tokens,
                    Token::Placeholder(input[start..i].to_owned()),
                    max_tokens,
                )?;
            }
            c if is_ident_start(c) => {
                let start = i;
                while i < bytes.len() && is_ident_char(bytes[i]) {
                    i += 1;
                }
                let word = &input[start..i];
                push_token(&mut tokens, keyword_or_ident(word), max_tokens)?;
            }
            c if c.is_ascii_digit() => {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                // List index numbers are parsed as identifiers for bracket access
                push_token(
                    &mut tokens,
                    Token::Ident(input[start..i].to_owned()),
                    max_tokens,
                )?;
            }
            _ => {
                parens_ahead(&tokens, None)?;
                let (ch, near) = unknown_character(input, i, prev_start);
                return Err(validation_err(&format!(
                    "Syntax error; token: \"{ch}\", near: \"{near}\""
                )));
            }
        }
        if tokens.len() > before {
            prev_start = Some(tok_start);
        }
    }

    // The empty string passes as an empty list: a caller gives it its own
    // message first (`parse_condition_checked`), or passes an absent
    // expression as `""` (`check_unused_names` for a SearchVectors request
    // with names and no expression). Only whitespace is refused here.
    if tokens.is_empty() && !input.is_empty() {
        return Err(validation_err(&end_of_expression_error(input)));
    }
    Ok(tokens)
}

pub(super) fn syntax_error(token: &str, near: &str) -> String {
    format!("Syntax error; token: \"{token}\", near: \"{near}\"")
}

/// Tokenize with an expression type prefix for DynamoDB-compatible error messages.
///
/// On invalid characters, produces: `"Invalid {expr_type}: Syntax error; token: "{tok}", near: "{near}"`
/// On empty input, produces: `"Invalid {expr_type}: The expression can not be empty;"`
/// On input of spaces, tabs, line feeds and carriage returns only, produces
/// `"Invalid {expr_type}: "` and the syntax error with the whole input in `near`.
pub fn tokenize_for(
    input: &str,
    max_tokens: usize,
    kind: super::ExpressionKind,
) -> Result<Vec<Token>, DynamoDbError> {
    if input.is_empty() {
        return Err(DynamoDbError::ValidationException(format!(
            "Invalid {kind}: The expression can not be empty;"
        )));
    }
    let mut tokens = Vec::new();
    let bytes = input.as_bytes();
    let mut i = 0;

    let mut prev_start: Option<usize> = None;
    while i < bytes.len() {
        let tok_start = i;
        let before = tokens.len();
        match bytes[i] {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'(' => {
                push_token(&mut tokens, Token::LParen, max_tokens)?;
                i += 1;
            }
            b')' => {
                push_token(&mut tokens, Token::RParen, max_tokens)?;
                i += 1;
            }
            b'[' => {
                push_token(&mut tokens, Token::LBracket, max_tokens)?;
                i += 1;
            }
            b']' => {
                push_token(&mut tokens, Token::RBracket, max_tokens)?;
                i += 1;
            }
            b',' => {
                push_token(&mut tokens, Token::Comma, max_tokens)?;
                i += 1;
            }
            b'.' => {
                push_token(&mut tokens, Token::Dot, max_tokens)?;
                i += 1;
            }
            b'+' => {
                push_token(&mut tokens, Token::Plus, max_tokens)?;
                i += 1;
            }
            b'-' => {
                push_token(&mut tokens, Token::Minus, max_tokens)?;
                i += 1;
            }
            b'=' => {
                push_token(&mut tokens, Token::Eq, max_tokens)?;
                i += 1;
            }
            b'<' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'>' {
                    push_token(&mut tokens, Token::Ne, max_tokens)?;
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    push_token(&mut tokens, Token::Le, max_tokens)?;
                    i += 2;
                } else {
                    push_token(&mut tokens, Token::Lt, max_tokens)?;
                    i += 1;
                }
            }
            b'>' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'=' {
                    push_token(&mut tokens, Token::Ge, max_tokens)?;
                    i += 2;
                } else {
                    push_token(&mut tokens, Token::Gt, max_tokens)?;
                    i += 1;
                }
            }
            b'#' => {
                i += 1;
                let start = i;
                while i < bytes.len() && is_ident_char(bytes[i]) {
                    i += 1;
                }
                if i == start {
                    parens_ahead(&tokens, Some(kind))?;
                    return Err(DynamoDbError::ValidationException(format!(
                        "Invalid {kind}: Syntax error; token: \"#\", near: \"#\""
                    )));
                }
                push_token(
                    &mut tokens,
                    Token::NameRef(input[start..i].to_owned()),
                    max_tokens,
                )?;
            }
            b':' => {
                i += 1;
                let start = i;
                while i < bytes.len() && is_ident_char(bytes[i]) {
                    i += 1;
                }
                if i == start {
                    parens_ahead(&tokens, Some(kind))?;
                    return Err(DynamoDbError::ValidationException(format!(
                        "Invalid {kind}: Syntax error; token: \":\", near: \":\""
                    )));
                }
                push_token(
                    &mut tokens,
                    Token::Placeholder(input[start..i].to_owned()),
                    max_tokens,
                )?;
            }
            c if is_ident_start(c) => {
                let start = i;
                while i < bytes.len() && is_ident_char(bytes[i]) {
                    i += 1;
                }
                let word = &input[start..i];
                push_token(&mut tokens, keyword_or_ident(word), max_tokens)?;
            }
            c if c.is_ascii_digit() => {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                push_token(
                    &mut tokens,
                    Token::Ident(input[start..i].to_owned()),
                    max_tokens,
                )?;
            }
            _ => {
                parens_ahead(&tokens, Some(kind))?;
                let (ch, near) = unknown_character(input, i, prev_start);
                return Err(DynamoDbError::ValidationException(format!(
                    "Invalid {kind}: Syntax error; token: \"{ch}\", near: \"{near}\""
                )));
            }
        }
        if tokens.len() > before {
            prev_start = Some(tok_start);
        }
    }
    if tokens.is_empty() {
        return Err(DynamoDbError::ValidationException(format!(
            "Invalid {kind}: {}",
            end_of_expression_error(input)
        )));
    }
    Ok(tokens)
}

/// The syntax error for an expression of spaces, tabs, line feeds and
/// carriage returns only, the characters the tokenizers skip. Amazon
/// `DynamoDB` reads the end of the expression where it expects the first
/// token, and reports the whole input as the `near` window. Recorded in
/// #1817 for `" "` on five members: `FilterExpression` (Query, Scan),
/// `KeyConditionExpression` (Query), `ConditionExpression` (`PutItem`,
/// `UpdateItem`, `DeleteItem`, `TransactWriteItems`), `UpdateExpression`
/// (`UpdateItem`, `TransactWriteItems`) and `ProjectionExpression` (Query,
/// Scan, `GetItem`, `BatchGetItem`, `TransactGetItems`). The comment of
/// 2026-12-10 on #839 and a comparison with us-east-1 on 2026-12-12, each
/// request twice, give the same text with the whole input in `near` for two
/// spaces, a tab, a line feed, a carriage return, a mix of the four and runs
/// of spaces up to 4096. The same comparison covers `SearchVectors`. Each
/// caller gives an empty expression its own message first.
fn end_of_expression_error(input: &str) -> String {
    syntax_error("<EOF>", input)
}

/// Amazon `DynamoDB` reports redundant parentheses written before a character
/// the tokenizer refuses (or a bare `#` or `:`) ahead of that character. On
/// `UpdateExpression`, `ConditionExpression`, `FilterExpression` and
/// `KeyConditionExpression`, `SET a = ((:v)) $` answers the parentheses and
/// `SET a = $ ((:v))` and `SET a = ((:v) $)` answer the `$` (measured
/// 2026-12-24 in us-east-1, each request twice). The rule for which groups
/// count is on [`super::parser_common::prefix_has_redundant_parens`]. A
/// `ProjectionExpression` is left as it is. With no `kind` the tokens are a
/// condition's and the caller adds the prefix.
fn parens_ahead(
    tokens: &[Token],
    kind: Option<super::ExpressionKind>,
) -> Result<(), DynamoDbError> {
    use super::ExpressionKind::{Projection, Update};
    if kind == Some(Projection)
        || !super::parser_common::prefix_has_redundant_parens(tokens, kind == Some(Update))
    {
        return Ok(());
    }
    let body = "The expression has redundant parentheses;";
    Err(validation_err(&match kind {
        Some(kind) => format!("Invalid {kind}: {body}"),
        None => body.to_owned(),
    }))
}

fn push_token(
    tokens: &mut Vec<Token>,
    token: Token,
    max_tokens: usize,
) -> Result<(), DynamoDbError> {
    if tokens.len() >= max_tokens {
        return Err(validation_err(&format!(
            "Expression exceeds maximum token count ({max_tokens})"
        )));
    }
    tokens.push(token);
    Ok(())
}

/// A name written in an expression starts with a letter. Amazon `DynamoDB`
/// refuses a name that starts with `_` as a syntax error at the `_`, and
/// takes `_` after the first character and in a `#name` or `:value`
/// (measured 2026-11-14 and 2026-11-18).
fn is_ident_start(c: u8) -> bool {
    c.is_ascii_alphabetic()
}

fn is_ident_char(c: u8) -> bool {
    c.is_ascii_alphanumeric() || c == b'_'
}

/// The token text and the `near` window the service reports for a character
/// the expression grammar does not accept, at byte offset `at` of `input`.
///
/// Measured 2026-10-25 on `FilterExpression`, `ConditionExpression`,
/// `KeyConditionExpression`, `UpdateExpression` and `ProjectionExpression`:
/// the token is the character as sent (a whole code point, `é` or an emoji),
/// and the window is the source text from the start of the previous token to
/// the end of the next one, whitespace kept. Every character outside the
/// grammar is a token of its own, so `#v = ééé` answers
/// `token: "é", near: "= éé"`, and a name stops at the first such character,
/// so `abéc = :v` answers `near: "abéc"`.
///
/// When no token comes before the character the window starts at the start
/// of the expression, leading whitespace kept (`  é = :v` answers
/// `near: "  é ="`). When no token follows the character the window runs to
/// the end of the expression, trailing whitespace kept (`#v = é   ` answers
/// `near: "= é   "`, measured 2026-11-24). U+0000 is removed from the token
/// and the window (`#v = \0x` answers `token: "", near: "= x"`).
///
/// `prev_start` is the byte offset where the previous token starts.
fn unknown_character(input: &str, at: usize, prev_start: Option<usize>) -> (String, String) {
    let ch = input[at..].chars().next().unwrap_or('?');
    let after = at + ch.len_utf8();
    let end = next_token_end(input, after).unwrap_or(input.len());
    let start = prev_start.unwrap_or(0);
    let token = if ch == '\0' {
        String::new()
    } else {
        ch.to_string()
    };
    (token, input[start..end].replace('\0', ""))
}

/// The byte offset where the next token after `from` ends, skipping the
/// tokenizer's whitespace, or `None` at the end of input. Mirrors the token
/// rules of [`tokenize_with_limit`], with a character outside the grammar
/// counted as one token. A bare `#` or `:`, which the tokenizer refuses,
/// counts as a one-byte token, as the service counts it.
fn next_token_end(input: &str, from: usize) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut i = from;
    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t' | b'\n' | b'\r') {
        i += 1;
    }
    let first = *bytes.get(i)?;
    let run = |mut j: usize, pred: fn(u8) -> bool| {
        while j < bytes.len() && pred(bytes[j]) {
            j += 1;
        }
        j
    };
    Some(match first {
        b'<' if matches!(bytes.get(i + 1), Some(b'>' | b'=')) => i + 2,
        b'>' if bytes.get(i + 1) == Some(&b'=') => i + 2,
        b'(' | b')' | b'[' | b']' | b',' | b'.' | b'+' | b'-' | b'=' | b'<' | b'>' => i + 1,
        b'#' | b':' => run(i + 1, is_ident_char),
        c if is_ident_start(c) => run(i, is_ident_char),
        c if c.is_ascii_digit() => run(i, |b| b.is_ascii_digit()),
        _ => i + input[i..].chars().next().map_or(1, char::len_utf8),
    })
}

fn keyword_or_ident(word: &str) -> Token {
    match word.to_ascii_uppercase().as_str() {
        "AND" => Token::And,
        "OR" => Token::Or,
        "NOT" => Token::Not,
        "SET" => Token::Set,
        "REMOVE" => Token::Remove,
        "BETWEEN" => Token::Between,
        "IN" => Token::In,
        "ADD" => Token::Add,
        "DELETE" => Token::Delete,
        _ => Token::Ident(word.to_owned()),
    }
}

fn validation_err(msg: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(msg.to_owned())
}

#[cfg(test)]
#[path = "tokenizer_tests.rs"]
mod tests;
