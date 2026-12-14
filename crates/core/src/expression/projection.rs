// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `ProjectionExpression` parser and evaluator.
//!
//! Parses a comma-separated list of document paths and applies them to an item,
//! returning only the requested attributes.

use std::collections::BTreeMap;

use super::ast::PathElement;
use super::kind::ExpressionKind;
use super::resolver::{ExpressionMaps, resolve_name_ref};
use super::semantics::check_path_refs;
use super::syntax_error::{is_operator_or_keyword, syntax_error};
use super::tokenizer::Token;
use crate::error::DynamoDbError;
use crate::types::{AttributeValue, Item};

/// Parse a `ProjectionExpression` token stream into a list of document paths.
///
/// Grammar: `path ( ',' path )*`
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors.
pub fn parse_projection(tokens: &[Token]) -> Result<Vec<Vec<PathElement>>, DynamoDbError> {
    parse_projection_from(tokens, "")
}

/// Parse a `ProjectionExpression` whose tokens came from `source`, so a syntax
/// error can quote the source window around the offending token as Amazon
/// `DynamoDB` does. An empty `source` joins the token texts instead.
///
/// # Errors
///
/// Returns `ValidationException` for syntax errors.
pub fn parse_projection_from(
    tokens: &[Token],
    source: &str,
) -> Result<Vec<Vec<PathElement>>, DynamoDbError> {
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let mut pos = 0;
    let mut paths = vec![parse_projection_path(tokens, source, &mut pos)?];
    while pos < tokens.len() {
        // Any token but a comma after a path answers the syntax error
        // (measured 2026-11-19: `#v = #v` answers token "=", near "#v = #v";
        // `#v AND #v` token "AND"; `#v #w` token "#w").
        if tokens[pos] != Token::Comma {
            return Err(syntax_error(
                ExpressionKind::Projection,
                source,
                tokens,
                pos,
            ));
        }
        pos += 1;
        paths.push(parse_projection_path(tokens, source, &mut pos)?);
    }
    Ok(paths)
}

/// Parse one projected path. Input that ends where a path is required (`#v,`)
/// and a comma, operator or keyword there (`#v, , #v`) answer the service's
/// syntax error (measured 2026-10-25: token ",", near ", , #v"; token "<EOF>",
/// near ","). Input that ends inside a path (`#v.`, `#v[`, `#v[1`) and an
/// operator or keyword after a dot (`#v.=`) answer it too (measured
/// 2026-11-19: `#v.` answers token "<EOF>", near "."; `#v.=` answers token
/// "=", near ".="). Any other token keeps the previous text.
fn parse_projection_path(
    tokens: &[Token],
    source: &str,
    pos: &mut usize,
) -> Result<Vec<PathElement>, DynamoDbError> {
    match tokens.get(*pos) {
        None | Some(Token::Comma) => Err(syntax_error(
            ExpressionKind::Projection,
            source,
            tokens,
            *pos,
        )),
        Some(token) if is_operator_or_keyword(token) => Err(syntax_error(
            ExpressionKind::Projection,
            source,
            tokens,
            *pos,
        )),
        Some(_) => super::parser_common::parse_path(tokens, pos).map_err(|err| {
            let after_dot = *pos > 0 && tokens[*pos - 1] == Token::Dot;
            match tokens.get(*pos) {
                None => syntax_error(ExpressionKind::Projection, source, tokens, *pos),
                Some(token) if after_dot && is_operator_or_keyword(token) => {
                    syntax_error(ExpressionKind::Projection, source, tokens, *pos)
                }
                Some(_) => err,
            }
        }),
    }
}

/// A node in the projection trie.
///
/// Each node selects part of the item. `terminal` means the whole value at
/// this position is projected. Otherwise the node descends via `attrs` (for a
/// map) or `indices` (for a list). A value is either a map or a list, so only
/// one of the two child maps is populated on a given node in practice.
///
/// `indices` is a `BTreeMap` so selected list elements come out in ascending
/// original-index order, which is how DynamoDB compacts list projections.
#[derive(Default)]
struct ProjNode {
    terminal: bool,
    attrs: BTreeMap<String, ProjNode>,
    indices: BTreeMap<usize, ProjNode>,
}

/// A compiled projection: `#name` references resolved and paths merged into a
/// trie. Compile once per request, then apply to any number of items.
pub struct Projection {
    root: ProjNode,
}

impl Projection {
    /// Compile parsed paths into a trie, resolving `#name` references once.
    /// The paths are read one at a time in written order, as DynamoDB reads
    /// them: the `#name` elements and list indexes of a path in written
    /// order (`check_path_refs`, where `list_index` is the first list index
    /// of the expression above 2147483647 as written), then, with
    /// `reject_overlap`, its overlap with an earlier path (DynamoDB's rule);
    /// pass `false` for desugared `AttributesToGet`. Measured 2026-12-13:
    /// `#n, l[2147483648]` reports `#n`, `l[2147483648], #n` reports the
    /// index, and `a, a, l[2147483648]` and `a, a, #n` report the overlap of
    /// `a` and `a`.
    pub fn compile(
        paths: &[Vec<PathElement>],
        list_index: Option<&str>,
        maps: &ExpressionMaps,
        reject_overlap: bool,
    ) -> Result<Self, DynamoDbError> {
        let mut resolved = Vec::with_capacity(paths.len());
        for path in paths.iter().filter(|path| !path.is_empty()) {
            check_path_refs(path, list_index, maps, ExpressionKind::Projection)?;
            let path = resolve_path(path, maps)?;
            if reject_overlap {
                check_overlap(&resolved, &path)?;
            }
            resolved.push(path);
        }
        Ok(Self {
            root: build_trie(resolved),
        })
    }

    /// Apply the projection to an item, returning only the requested attributes.
    ///
    /// List elements selected by index are returned in a new list compacted in
    /// ascending original-index order (matching Amazon DynamoDB), not in the
    /// order the indices appear in the expression. Map keys not on a projected
    /// path are dropped. The structure of the original item is otherwise
    /// preserved.
    #[must_use]
    pub fn apply(&self, item: &Item) -> Item {
        let mut result = BTreeMap::new();
        for (name, child) in &self.root.attrs {
            if let Some(val) = item.get(name)
                && let Some(projected) = project_value(val, child)
            {
                result.insert(name.clone(), projected);
            }
        }
        result
    }
}

/// Compile (no overlap rejection) and apply to one item. Test-only helper;
/// production callers compile once via `Projection::compile` and apply per item.
#[cfg(test)]
fn apply_projection(
    item: &Item,
    paths: &[Vec<PathElement>],
    maps: &ExpressionMaps,
) -> Result<Item, DynamoDbError> {
    Ok(Projection::compile(paths, None, maps, false)?.apply(item))
}

/// A path element after `#name` resolution.
#[derive(Debug, PartialEq, Eq)]
pub enum ResolvedElement {
    Attr(String),
    Index(usize),
}

/// Resolve `#name` references in parsed paths, rejecting index-start paths.
pub(crate) fn resolve_paths(
    paths: &[Vec<PathElement>],
    maps: &ExpressionMaps,
) -> Result<Vec<Vec<ResolvedElement>>, DynamoDbError> {
    paths
        .iter()
        .filter(|path| !path.is_empty())
        .map(|path| resolve_path(path, maps))
        .collect()
}

/// Resolve the `#name` references of one path, rejecting an index-start path.
fn resolve_path(
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<Vec<ResolvedElement>, DynamoDbError> {
    let mut elems = Vec::with_capacity(path.len());
    for (i, element) in path.iter().enumerate() {
        match element {
            PathElement::Attribute(raw) => {
                elems.push(ResolvedElement::Attr(
                    resolve_name_ref(raw, maps)?.into_owned(),
                ));
            }
            PathElement::Index(idx) => {
                if i == 0 {
                    return Err(DynamoDbError::ValidationException(
                        "Invalid expression: path cannot start with an index".to_owned(),
                    ));
                }
                elems.push(ResolvedElement::Index(*idx));
            }
        }
    }
    Ok(elems)
}

/// Reject `path` when it and an earlier path overlap, one a prefix of the
/// other (DynamoDB's overlap rule), naming the first such earlier path.
/// Siblings are fine. Measured 2026-12-13: `a, b, b, a.x` reports `[b]` and
/// `[b]`.
fn check_overlap(
    earlier: &[Vec<ResolvedElement>],
    path: &[ResolvedElement],
) -> Result<(), DynamoDbError> {
    for one in earlier {
        if is_prefix(one, path) || is_prefix(path, one) {
            return Err(DynamoDbError::ValidationException(format!(
                "Invalid ProjectionExpression: {}",
                paths_meet_message("overlap", one, path)
            )));
        }
    }
    Ok(())
}

/// Return true when `a` is a prefix of `b` (equal paths included).
fn is_prefix(a: &[ResolvedElement], b: &[ResolvedElement]) -> bool {
    a.len() <= b.len() && a == &b[..a.len()]
}

/// How two resolved paths meet, as the service's refusal words it:
/// `"overlap"` when one is the other or leads into it, `"conflict"` when they
/// part at one element that one names as a map member and the other as a list
/// element, `None` otherwise.
#[must_use]
pub fn paths_meeting(a: &[ResolvedElement], b: &[ResolvedElement]) -> Option<&'static str> {
    for (x, y) in a.iter().zip(b) {
        if x != y {
            return match (x, y) {
                (ResolvedElement::Attr(_), ResolvedElement::Index(_))
                | (ResolvedElement::Index(_), ResolvedElement::Attr(_)) => Some("conflict"),
                _ => None,
            };
        }
    }
    Some("overlap")
}

/// The service's refusal of two paths that meet, without an expression
/// prefix.
#[must_use]
pub fn paths_meet_message(
    meeting: &str,
    one: &[ResolvedElement],
    two: &[ResolvedElement],
) -> String {
    format!(
        "Two document paths {meeting} with each other; must remove or rewrite one of these \
         paths; path one: {}, path two: {}",
        render_path(one),
        render_path(two)
    )
}

/// Render a resolved path as DynamoDB does: `[a, [0], b]`.
pub fn render_path(path: &[ResolvedElement]) -> String {
    let parts: Vec<String> = path
        .iter()
        .map(|el| match el {
            ResolvedElement::Attr(name) => name.clone(),
            ResolvedElement::Index(idx) => format!("[{idx}]"),
        })
        .collect();
    format!("[{}]", parts.join(", "))
}

/// Build the projection trie from resolved paths.
fn build_trie(resolved: Vec<Vec<ResolvedElement>>) -> ProjNode {
    let mut root = ProjNode::default();
    for path in resolved {
        let mut node = &mut root;
        for element in path {
            node = match element {
                ResolvedElement::Attr(name) => node.attrs.entry(name).or_default(),
                ResolvedElement::Index(idx) => node.indices.entry(idx).or_default(),
            };
        }
        node.terminal = true;
    }
    root
}

/// Project a single value against a trie node.
///
/// Returns `None` when nothing is selected (missing key, out-of-bounds index,
/// or a path that does not match the value's type), so the caller omits the
/// attribute entirely.
fn project_value(value: &AttributeValue, node: &ProjNode) -> Option<AttributeValue> {
    if node.terminal {
        return Some(value.clone());
    }

    if !node.attrs.is_empty() {
        let AttributeValue::M(map) = value else {
            return None;
        };
        let mut out = BTreeMap::new();
        for (name, child) in &node.attrs {
            if let Some(child_val) = map.get(name)
                && let Some(projected) = project_value(child_val, child)
            {
                out.insert(name.clone(), projected);
            }
        }
        return (!out.is_empty()).then_some(AttributeValue::M(out));
    }

    if !node.indices.is_empty() {
        let AttributeValue::L(list) = value else {
            return None;
        };
        let mut out = Vec::new();
        // BTreeMap iterates indices ascending, compacting the projected list.
        for (idx, child) in &node.indices {
            if let Some(element) = list.get(*idx)
                && let Some(projected) = project_value(element, child)
            {
                out.push(projected);
            }
        }
        return (!out.is_empty()).then_some(AttributeValue::L(out));
    }

    None
}

#[cfg(test)]
#[path = "projection_tests.rs"]
mod tests;
