// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The answer to an expression whose function calls nest past
//! `max_expression_depth`.
//!
//! Amazon `DynamoDB` applies no such limit: it reads the whole expression and
//! answers its first fault, a syntax error first and then the semantic walk
//! in written order (measured 2026-12-24 at 150, 151 and 300 nested calls:
//! `SET a = ` 151 nested `list_append(a, ` answers the nested `list_append`,
//! 151 nested `foo(` around an undefined `:u` answers `:u`, and a filter of
//! 150 nested `foo(` around `size(a)` answers `foo`). The parsers recurse
//! once per level, so they stop at the limit to keep the stack bounded.
//!
//! Here the parse cuts the expression into chunks instead. A call that
//! crosses the limit ends its chunk: the parse takes the call as a leaf, a
//! call with no operands, which the parsers never produce, and goes on after
//! the call's closing parenthesis. Each call cut this way is then parsed as
//! a chunk of its own from depth 0, once. Each chunk nests at most
//! `max_depth` levels, so no parse or walk recurses deeper than that, and
//! each token is parsed in one chunk only. The first syntax error in written
//! order is that of the first chunk cut ahead of a parse's own error. The
//! semantic walk then visits the chunks in the order of one walk over the
//! whole tree: the walk of a chunk records each leaf it passes, and the
//! faults of the chunks behind the leaves it passed come before its own
//! fault.
//!
//! When no chunk has a fault, the expression keeps the nesting depth
//! refusal, as its evaluation would recurse once per level. A parenthesis or
//! a `NOT` that crosses the limit keeps the refusal too, unless a call
//! inside it crosses the limit first. With a limit of 0 no expression is
//! cut, and each keeps the answer of the parse that stops at the limit.

use std::cell::RefCell;
use std::collections::HashMap;

use super::ast::Expr;
use super::kind::ExpressionKind;
use super::parser;
use super::resolver::ExpressionMaps;
use super::semantics;
use super::tokenizer::Token;
use super::update_parser;
use crate::error::DynamoDbError;

/// The calls a cutting parse took as leaves.
#[derive(Default)]
pub(super) struct Cuts {
    /// The first token of each call the parse took as a leaf, in written
    /// order.
    used: Vec<usize>,
}

impl Cuts {
    /// The call at `*pos`, a name and its `(`, crosses the limit. Take it as
    /// a leaf and move `*pos` past its closing parenthesis, or to the end
    /// when it has none.
    pub(super) fn cross(&mut self, tokens: &[Token], pos: &mut usize) {
        self.used.push(*pos);
        *pos += 1;
        let mut open = 0_usize;
        while let Some(token) = tokens.get(*pos) {
            *pos += 1;
            match token {
                Token::LParen => open += 1,
                Token::RParen if open <= 1 => return,
                Token::RParen => open -= 1,
                _ => {}
            }
        }
    }
}

/// A chunk leaf as the parsers return it.
pub(super) fn leaf(name: &str) -> Expr {
    Expr::Function {
        name: name.to_owned(),
        args: Vec::new(),
    }
}

thread_local! {
    /// The context of each chunk leaf the current walk has passed, while
    /// [`walk_recording`] runs.
    static PASSED: RefCell<Option<Vec<bool>>> = const { RefCell::new(None) };
}

/// Called by the semantic walks on a call with no operands, with the walk's
/// context there. True when the call is a chunk leaf, which the walk takes
/// as checked.
pub(super) fn passed_leaf(context: bool) -> bool {
    PASSED.with_borrow_mut(|passed| passed.as_mut().map(|p| p.push(context)).is_some())
}

/// Run `walk` and return its result with the contexts of the leaves it
/// passed before it returned.
fn walk_recording(
    walk: impl FnOnce() -> Result<(), DynamoDbError>,
) -> (Option<DynamoDbError>, Vec<bool>) {
    PASSED.with_borrow_mut(|passed| *passed = Some(Vec::new()));
    let result = walk();
    let passed = PASSED.with_borrow_mut(Option::take).unwrap_or_default();
    (result.err(), passed)
}

struct Chunk {
    expr: Expr,
    leaves: Vec<usize>,
}

/// A parse cut into chunks: the root, the chunks it takes as leaves, and
/// every chunk.
struct Chunked<R> {
    root: R,
    leaves: Vec<usize>,
    chunks: Vec<Chunk>,
}

/// Parse every chunk: `parse_root` parses the whole expression and
/// `parse_chunk` the call at a position, each cutting with the `Cuts` it is
/// given. Returns the root, its leaves and the chunks, `Ok(None)` when the
/// parse cut no call, or the first syntax error in written order.
fn parse_chunks<R>(
    parse_root: impl FnOnce(&mut Cuts) -> Result<R, DynamoDbError>,
    mut parse_chunk: impl FnMut(&mut Cuts, &mut usize) -> Result<Expr, DynamoDbError>,
) -> Result<Option<Chunked<R>>, DynamoDbError> {
    /// A chunk whose leaves are not all parsed yet.
    struct Open {
        start: usize,
        parsed: Result<Expr, DynamoDbError>,
        leaves: Vec<usize>,
        next: usize,
    }
    let mut cuts = Cuts::default();
    let root = parse_root(&mut cuts);
    let mut root_leaves = std::mem::take(&mut cuts.used);
    if root_leaves.is_empty() {
        return Ok(None);
    }
    let mut chunks = Vec::new();
    let mut index = HashMap::new();
    let mut open: Vec<Open> = Vec::new();
    let mut root_next = 0;
    loop {
        let (leaves, next) = match open.last_mut() {
            Some(chunk) => (&chunk.leaves, &mut chunk.next),
            None => (&root_leaves, &mut root_next),
        };
        if let Some(&start) = leaves.get(*next) {
            *next += 1;
            let mut pos = start;
            let parsed = parse_chunk(&mut cuts, &mut pos);
            open.push(Open {
                start,
                parsed,
                leaves: std::mem::take(&mut cuts.used),
                next: 0,
            });
            continue;
        }
        // Every chunk cut ahead of this parse's own error is parsed, and
        // none has an error.
        let Some(done) = open.pop() else { break };
        index.insert(done.start, chunks.len());
        chunks.push(Chunk {
            expr: done.parsed?,
            leaves: done.leaves,
        });
    }
    let root = root?;
    // A leaf is the first token of its call until here, then its chunk.
    for leaves in chunks
        .iter_mut()
        .map(|chunk| &mut chunk.leaves)
        .chain([&mut root_leaves])
    {
        for leaf in leaves {
            *leaf = index[leaf];
        }
    }
    Ok(Some(Chunked {
        root,
        leaves: root_leaves,
        chunks,
    }))
}

/// The first fault of the walk over the whole tree: `walk_root` walks the
/// root and `walk_chunk` a chunk with the context its leaf was passed in.
fn first_fault(
    root_leaves: &[usize],
    chunks: &[Chunk],
    walk_root: impl FnOnce() -> Result<(), DynamoDbError>,
    walk_chunk: impl Fn(&Expr, bool) -> Result<(), DynamoDbError>,
) -> Option<DynamoDbError> {
    struct Frame<'a> {
        fault: Option<DynamoDbError>,
        passed: Vec<bool>,
        leaves: &'a [usize],
        next: usize,
    }
    let (fault, passed) = walk_recording(walk_root);
    let mut stack = vec![Frame {
        fault,
        passed,
        leaves: root_leaves,
        next: 0,
    }];
    while let Some(frame) = stack.last_mut() {
        if frame.next < frame.passed.len() {
            let chunk = &chunks[frame.leaves[frame.next]];
            let context = frame.passed[frame.next];
            frame.next += 1;
            let (fault, passed) = walk_recording(|| walk_chunk(&chunk.expr, context));
            stack.push(Frame {
                fault,
                passed,
                leaves: &chunk.leaves,
                next: 0,
            });
            continue;
        }
        let frame = stack.pop().expect("a frame");
        if frame.fault.is_some() {
            return frame.fault;
        }
    }
    None
}

/// The answer to an `UpdateExpression` whose function calls nest past
/// `max_depth`, `None` when no call crosses the limit. The first syntax
/// error, then the first fault of `validate_update_semantics` over the whole
/// tree, then the nesting depth refusal. `translated` is set for an update
/// translated from a `PartiQL` statement (see `parse_translated_update`).
/// With a limit of 0, `None`.
#[must_use]
pub fn update_past_depth(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    enforce_reserved: bool,
    translated: bool,
) -> Option<DynamoDbError> {
    // A chunk parse at a limit of 0 would cut its own call again.
    if max_depth == 0 {
        return None;
    }
    let parsed = parse_chunks(
        |cuts| update_parser::parse_sections_cutting(tokens, source, max_depth, translated, cuts),
        |cuts, pos| {
            update_parser::parse_operand_cutting(tokens, source, pos, max_depth, translated, cuts)
        },
    );
    let Chunked {
        root,
        leaves,
        chunks,
    } = match parsed {
        Ok(None) => return None,
        Ok(Some(parsed)) => parsed,
        Err(err) => return Some(err),
    };
    let fault = first_fault(
        &leaves,
        &chunks,
        || semantics::validate_update_semantics(&root, list_index, maps, enforce_reserved),
        |expr, nested| {
            semantics::walk_update_chunk(expr, list_index, maps, enforce_reserved, nested)
        },
    );
    Some(fault.unwrap_or_else(|| {
        DynamoDbError::ValidationException(
            "Invalid UpdateExpression: expression nesting depth exceeded".to_owned(),
        )
    }))
}

/// The answer to a `ConditionExpression` or `FilterExpression` whose
/// function operands nest past `max_depth`, `None` when no call crosses the
/// limit. The first syntax error, then the first fault of
/// `validate_condition_semantics` over the whole tree, then the nesting
/// depth refusal. Syntax errors carry the `ConditionExpression` prefix, as
/// the parser words them. With a limit of 0, `None`.
#[must_use]
pub fn condition_past_depth(
    tokens: &[Token],
    source: &str,
    max_depth: usize,
    list_index: Option<&str>,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    function_operands: bool,
) -> Option<DynamoDbError> {
    // A chunk parse at a limit of 0 would cut its own call again.
    if max_depth == 0 {
        return None;
    }
    let parsed = parse_chunks(
        |cuts| parser::parse_condition_cutting(tokens, source, max_depth, cuts),
        |cuts, pos| parser::parse_operand_call_cutting(tokens, source, pos, max_depth, cuts),
    );
    let Chunked {
        root,
        leaves,
        chunks,
    } = match parsed {
        Ok(None) => return None,
        Ok(Some(parsed)) => parsed,
        Err(err) => return Some(err),
    };
    let fault = first_fault(
        &leaves,
        &chunks,
        || {
            semantics::validate_condition_semantics(
                &root,
                list_index,
                maps,
                kind,
                function_operands,
                false,
            )
        },
        |expr, function_operands| {
            semantics::walk_condition_chunk(expr, list_index, maps, kind, function_operands, false)
        },
    );
    Some(fault.unwrap_or_else(|| {
        DynamoDbError::ValidationException(
            "Invalid ConditionExpression: expression nesting depth exceeded".to_owned(),
        )
    }))
}

#[cfg(test)]
#[path = "deep_nest_tests.rs"]
mod tests;
