// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Redundant parentheses written before a character the tokenizer refuses.

use super::ExpressionKind::{self, Projection, Update};
use super::tokenizer::Token;
use crate::error::DynamoDbError;

/// Amazon `DynamoDB` reports redundant parentheses written before a character
/// the tokenizer refuses (or a bare `#` or `:`) ahead of that character. On
/// `UpdateExpression`, `ConditionExpression`, `FilterExpression` and
/// `KeyConditionExpression`, `SET a = ((:v)) $` answers the parentheses and
/// `SET a = $ ((:v))` and `SET a = ((:v) $)` answer the `$` (measured
/// 2026-12-24 in us-east-1, each request twice). The rule for which groups
/// count is on [`prefix_has_redundant_parens`]. A `ProjectionExpression` is
/// left as it is. With no `kind` the tokens are a condition's and the caller
/// adds the prefix.
pub(super) fn parens_ahead(
    tokens: &[Token],
    kind: Option<ExpressionKind>,
) -> Result<(), DynamoDbError> {
    if kind == Some(Projection) || !prefix_has_redundant_parens(tokens, kind == Some(Update)) {
        return Ok(());
    }
    let body = "The expression has redundant parentheses;";
    Err(DynamoDbError::ValidationException(match kind {
        Some(kind) => format!("Invalid {kind}: {body}"),
        None => body.to_owned(),
    }))
}

/// Whether Amazon `DynamoDB` reports redundant parentheses in `tokens`, the
/// tokens read before a character the tokenizer refuses. The service answers
/// the parentheses only once its grammar has settled what the group is;
/// otherwise it answers the refused character. Measured 2026-12-24 and
/// 2026-12-31 in us-east-1, each request twice:
///
/// - The `(` of a function call or an `IN` list does not double the next
///   `(`: `attribute_exists((a)) $` and `a IN ((:v)) $` answer the `$`.
/// - A group inside an unclosed function call is not settled:
///   `list_append(((b)), :v $` answers the `$`.
/// - In an `UpdateExpression`, only a group in the value of a `SET` action
///   counts: `SET ((a)) = :v $` and `REMOVE ((a)) $` answer the `$`. A run
///   of `(` that opens the value after `=` and is still open is not settled
///   unless `+` or `-` follows the group: `SET a = (((:v)) $` and
///   `SET a = (((:v)) , b = :w $` answer the `$`, `SET a = (((:v)) + :v $`
///   and `SET a = :w + (((:v)) $` the parentheses.
/// - In a condition, a run of `(` at the start of a condition (first, or
///   after `AND`, `OR` or `NOT`, but not the `AND` of a `BETWEEN`) is not
///   settled when the group holds no comparison or logic keyword, no
///   comparison, `BETWEEN` or `IN` follows it, no `AND` or `OR` follows a
///   group that holds a function call, and the run is still open or the
///   group holds no function call: `((a)) $`, `((a)) AND $` and
///   `(((size(a))) $` answer the `$`; `((size(a))) $`, `((a = :v)) $`,
///   `((a)) IN (:v) $`, `(((size(a))) AND $` and
///   `a BETWEEN :v AND ((:w)) $` the parentheses.
///
/// Each step is one pass over `tokens`, so the cost is linear in their
/// number.
///
/// shortcut: fitted to the measured shapes, not a copy of the service's
/// parser; revisit when a new measured shape disagrees.
fn prefix_has_redundant_parens(tokens: &[Token], update: bool) -> bool {
    use Token::{
        Add, And, Between, Comma, Delete, Eq, Ge, Gt, In, LParen, Le, Lt, Minus, Ne, Not, Or, Plus,
        RParen, Remove, Set,
    };
    let n = tokens.len();
    let opens_list = |i: usize| i > 0 && matches!(tokens[i - 1], Token::Ident(_) | In);
    let opens_call = |i: usize| i > 0 && matches!(tokens[i - 1], Token::Ident(_));
    // Per `(`: the first `(` of its run, and whether it is in a SET value.
    let mut run_start = vec![0; n];
    let mut in_value = vec![false; n];
    // Per `AND`: whether it closes a BETWEEN.
    let mut between_and = vec![false; n];
    // Comparison or logic keywords, and call `(`, before each position.
    let mut words = vec![0_usize; n + 1];
    let mut calls = vec![0_usize; n + 1];
    // Per depth, whether a BETWEEN waits for its AND.
    let mut pending = vec![false];
    let mut value = false;
    // (index of the '(', whether it doubles the '(' before it)
    let mut stack: Vec<(usize, bool)> = Vec::new();
    // (index of the inner ')', index of its doubled '(')
    let mut groups = Vec::new();
    for (i, token) in tokens.iter().enumerate() {
        let word = matches!(
            token,
            Eq | Ne | Lt | Le | Gt | Ge | And | Or | Not | Between | In
        );
        words[i + 1] = words[i] + usize::from(word);
        calls[i + 1] = calls[i] + usize::from(*token == LParen && opens_call(i));
        match token {
            LParen => {
                let doubled = i > 0 && tokens[i - 1] == LParen && !opens_list(i - 1);
                run_start[i] = if doubled { run_start[i - 1] } else { i };
                in_value[i] = value;
                stack.push((i, doubled));
                pending.push(false);
            }
            RParen => {
                if pending.len() > 1 {
                    pending.pop();
                }
                if let Some((open, true)) = stack.pop()
                    && tokens.get(i + 1) == Some(&RParen)
                {
                    groups.push((i, open));
                }
            }
            Between => *pending.last_mut().expect("depth") = true,
            And if pending.last() == Some(&true) => {
                between_and[i] = true;
                *pending.last_mut().expect("depth") = false;
            }
            Eq => value = true,
            Comma if stack.is_empty() => value = false,
            Set | Remove | Add | Delete => value = false,
            _ => {}
        }
    }
    let mut open_at_end = vec![false; n];
    for &(open, _) in &stack {
        open_at_end[open] = true;
    }
    let first_open_call = stack.iter().map(|&(open, _)| open).find(|&o| opens_call(o));
    // The first token at or after each position that is not ')'.
    let mut next = vec![None; n + 1];
    for i in (0..n).rev() {
        next[i] = if tokens[i] == RParen {
            next[i + 1]
        } else {
            Some(i)
        };
    }
    groups.into_iter().any(|(close, open)| {
        if first_open_call.is_some_and(|o| o < open) {
            return false;
        }
        let start = run_start[open];
        let after = next[close + 1].map(|k| &tokens[k]);
        let unsettled = if update {
            let open_value = open_at_end[start] && start > 0 && tokens[start - 1] == Eq;
            !in_value[start] || open_value && !matches!(after, Some(Plus | Minus))
        } else {
            let at_condition = start == 0
                || matches!(tokens[start - 1], And | Or | Not) && !between_and[start - 1];
            let has_call = calls[close + 1] > calls[open];
            let decided = words[close + 1] > words[open]
                || matches!(after, Some(Eq | Ne | Lt | Le | Gt | Ge | Between | In))
                || has_call && matches!(after, Some(And | Or));
            at_condition && !decided && (open_at_end[start] || !has_call)
        };
        !unsettled
    })
}

#[cfg(test)]
#[path = "redundant_parens_tests.rs"]
mod tests;
