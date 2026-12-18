// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Expression parameter kinds.

use std::collections::HashMap;
use std::fmt;

use crate::error::DynamoDbError;
use crate::expression::{ExpressionMaps, Token, tokenize_with_limit};
use crate::limits::LimitsConfig;
use crate::types::{AttributeValue, attribute_value_size};

/// A `DynamoDB` expression parameter.
///
/// The string form is the exact wire-format parameter name `DynamoDB` uses in
/// error messages (`Invalid <Kind>: ...`). Centralizing it here keeps those
/// labels typo-safe instead of repeating string literals at each call site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpressionKind {
    Projection,
    Condition,
    Filter,
    KeyCondition,
    Update,
    /// The `SearchConditionExpression` of a `SearchVectors` request.
    SearchCondition,
}

impl ExpressionKind {
    /// The canonical `DynamoDB` parameter name.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Projection => "ProjectionExpression",
            Self::Condition => "ConditionExpression",
            Self::Filter => "FilterExpression",
            Self::KeyCondition => "KeyConditionExpression",
            Self::Update => "UpdateExpression",
            Self::SearchCondition => "SearchConditionExpression",
        }
    }

    /// Whether the size-limit error appends `; expression size: N`. Amazon
    /// `DynamoDB` appends it for `Filter` and `Condition` only.
    ///
    /// `Condition` MUST stay in this set: `Filter` size errors are built as
    /// `Condition` then relabelled by `prefix_expression_error`, inheriting the
    /// suffix.
    #[must_use]
    pub fn size_error_includes_length(self) -> bool {
        matches!(self, Self::Filter | Self::Condition)
    }
}

impl fmt::Display for ExpressionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Reject an expression over the byte-size limit, measured on the raw text
/// before `#name` / `:value` substitution (Amazon `DynamoDB`: 4096). The error
/// carries the per-parameter prefix and, for Filter/Condition, the byte length.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when `expr` is over the limit.
pub fn check_expression_size(
    expr: &str,
    kind: ExpressionKind,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    check_expression_size_with(expr, kind, limits, kind.size_error_includes_length())
}

/// `check_expression_size` with the length suffix decided by the caller.
///
/// Amazon DynamoDB appends ` expression size: N` for a `ConditionExpression`
/// inside a transaction and for a Scan `FilterExpression`, and omits it for a
/// `ConditionExpression` on PutItem, UpdateItem, or DeleteItem and for a Query
/// `FilterExpression` (measured 2026-10-14). The suffix is therefore a property
/// of the operation, not of the expression kind alone.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when the expression is over
/// the configured byte limit.
pub fn check_expression_size_with(
    expr: &str,
    kind: ExpressionKind,
    limits: &LimitsConfig,
    include_length: bool,
) -> Result<(), DynamoDbError> {
    if expr.len() > limits.max_expression_length_bytes {
        return Err(expression_size_exceeded(
            kind,
            include_length.then_some(expr.len()),
        ));
    }
    Ok(())
}

/// The over-size refusal of an expression, with ` expression size: N` when
/// `length` is given.
fn expression_size_exceeded(kind: ExpressionKind, length: Option<usize>) -> DynamoDbError {
    let mut msg = format!("Invalid {kind}: Expression size has exceeded the maximum allowed size;");
    if let Some(length) = length {
        use std::fmt::Write as _;
        let _ = write!(msg, " expression size: {length}");
    }
    DynamoDbError::ValidationException(msg)
}

/// Reject a request's `ExpressionAttributeValues` over
/// `max_expression_values_bytes`, sized as an item whose attribute names are
/// the placeholders (`:a` is 2 bytes). Amazon `DynamoDB` checks this after the
/// attribute name sizes, the mixed-parameter check, a value of 33 wrappers or
/// more and the numbers of the values, and ahead of the other expression
/// checks, an empty expression included, and the table lookup (measured
/// 2026-12-13, and 2026-12-15 for an empty `Query` or `Scan` expression).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when the values are over the
/// limit.
pub fn check_expression_values_size(
    values: Option<&HashMap<String, AttributeValue>>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let size: usize = values
        .into_iter()
        .flatten()
        .map(|(placeholder, value)| placeholder.len() + attribute_value_size(value))
        .sum();
    if size > limits.max_expression_values_bytes {
        return Err(DynamoDbError::ValidationException(
            "ExpressionAttributeValues exceeds max size".to_owned(),
        ));
    }
    Ok(())
}

/// Reject a condition or filter over `max_resolved_expression_bytes`: the
/// bytes of its text plus, for each `#name` and `:value` in it, the bytes of
/// the name or the size of the value it stands for, once per use (measured
/// 2026-12-13: 33 bytes of text and a value of 1,048,543 bytes are served,
/// one byte more is refused). Amazon `DynamoDB` checks this after the syntax,
/// the semantic checks and the operator count of the expression (measured
/// 2026-12-15: 301 operators with a value of 1 MiB answer the count), and
/// never appends the length.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when the expression is over
/// the limit.
pub fn check_resolved_expression_size(
    expr: &str,
    maps: &ExpressionMaps,
    kind: ExpressionKind,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let mut size = expr.len();
    for token in tokenize_with_limit(expr, limits.max_expression_tokens)? {
        size += match token {
            Token::NameRef(name) => maps.names.get(&name).map_or(0, String::len),
            Token::Placeholder(value) => maps.values.get(&value).map_or(0, attribute_value_size),
            _ => 0,
        };
        if size > limits.max_resolved_expression_bytes {
            return Err(expression_size_exceeded(kind, None));
        }
    }
    Ok(())
}
