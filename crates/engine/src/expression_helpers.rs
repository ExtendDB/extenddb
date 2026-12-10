// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for building expression maps and parsing expressions.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    Expr, ExpressionKind, ExpressionMaps, KeyCondition, PathElement, Token, UpdateAction,
    check_expression_size, check_expression_size_with, parse_condition_with_depth_limit,
    parse_key_condition_with_maps, parse_projection, parse_update_from, parse_update_sections,
    tokenize_for, tokenize_with_limit, validate_condition_semantics, validate_no_reserved_words,
    validate_update_semantics,
};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, ConditionalOperator, ExpectedAttributeValue};

use crate::expected::desugar_expected;

/// Tokenize an expression and optionally validate reserved keywords.
pub fn tokenize_expression(
    input: &str,
    limits: &LimitsConfig,
) -> Result<Vec<Token>, DynamoDbError> {
    let tokens = tokenize_with_limit(input, limits.max_expression_tokens)?;
    if limits.enforce_reserved_keywords {
        validate_no_reserved_words(&tokens)?;
    }
    Ok(tokens)
}

/// Build `ExpressionMaps` from optional request fields.
///
/// Pre-parses all numeric placeholder values into `BigDecimal` so that
/// filter expressions comparing a placeholder against many items parse
/// the placeholder only once per request.
pub fn build_expression_maps(
    names: Option<&HashMap<String, String>>,
    values: Option<&HashMap<String, AttributeValue>>,
) -> ExpressionMaps {
    ExpressionMaps::new(
        names
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.strip_prefix('#').unwrap_or(k).to_owned(), v.clone()))
                    .collect()
            })
            .unwrap_or_default(),
        values
            .map(|m| {
                m.iter()
                    .map(|(k, v)| (k.strip_prefix(':').unwrap_or(k).to_owned(), v.clone()))
                    .collect()
            })
            .unwrap_or_default(),
    )
}

/// Amazon DynamoDB wraps the expression-stage errors of the single-item write
/// APIs (PutItem, UpdateItem, DeleteItem) in `1 validation error detected: `:
/// every `Invalid ConditionExpression:` and `Invalid UpdateExpression:` message,
/// the unused-name and unused-value messages, and the names-or-values-without-
/// expression messages. The read APIs, the batch APIs, and the transactions
/// return the same messages bare. Apply this at the expression stage of those
/// three handlers only; other validation messages there ("Cannot update
/// attribute pk", key schema, item size) carry no prefix on the service.
pub fn single_item_write_prefix(err: DynamoDbError) -> DynamoDbError {
    match err {
        DynamoDbError::ValidationException(msg)
            if !msg.starts_with("1 validation error detected")
                && SINGLE_ITEM_WRITE_WRAPPED
                    .iter()
                    .any(|start| msg.starts_with(start)) =>
        {
            DynamoDbError::ValidationException(format!("1 validation error detected: {msg}"))
        }
        other => other,
    }
}

/// The starts of the messages [`single_item_write_prefix`] wraps.
const SINGLE_ITEM_WRITE_WRAPPED: [&str; 5] = [
    "Invalid ConditionExpression:",
    "Invalid UpdateExpression:",
    "Value provided in ExpressionAttribute",
    "ExpressionAttributeNames can only be specified",
    "ExpressionAttributeValues can only be specified",
];

/// Undo [`single_item_write_prefix`] on a message it wrapped, and leave every
/// other message as it is. A PartiQL statement runs through the single-item
/// write handlers and reports these messages without the wrapper (see
/// `partiql::bare_expression_error`).
#[cfg_attr(not(feature = "partiql"), allow(dead_code))]
pub fn strip_single_item_write_prefix(err: DynamoDbError) -> DynamoDbError {
    match err {
        DynamoDbError::ValidationException(msg) => {
            let bare = msg
                .strip_prefix("1 validation error detected: ")
                .filter(|rest| {
                    SINGLE_ITEM_WRITE_WRAPPED
                        .iter()
                        .any(|start| rest.starts_with(start))
                })
                .map(str::to_owned);
            DynamoDbError::ValidationException(bare.unwrap_or(msg))
        }
        other => other,
    }
}

/// Tokenize, reserved-word check, and parse a required `ConditionExpression`,
/// with the size-error length suffix decided by the caller (see
/// `check_expression_size_with`).
///
/// Errors carry the `ConditionExpression` prefix, matching Amazon DynamoDB.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for over-size, syntax, or
/// reserved-word errors.
pub fn parse_condition_expr_with(
    expr: &str,
    limits: &LimitsConfig,
    include_length: bool,
) -> Result<Expr, DynamoDbError> {
    check_expression_size_with(expr, ExpressionKind::Condition, limits, include_length)?;
    tokenize_expression(expr, limits)
        .and_then(|tokens| parse_condition_with_depth_limit(&tokens, limits.max_expression_depth))
        .map_err(|e| prefix_expression_error(e, ExpressionKind::Condition))
}

/// Tokenize, reserved-word check, and parse an `UpdateExpression`, with the
/// grammar checks and the repeated-section rule only.
///
/// The handlers use [`parse_update_expr_checked`]. This serves the PartiQL
/// write translation, which reads the actions for its key and index checks
/// before the statement runs as `UpdateItem`, so the semantic refusals come
/// from the handler, in its order.
///
/// Errors carry the `UpdateExpression` prefix, matching Amazon DynamoDB.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for syntax or reserved-word errors.
#[cfg_attr(not(feature = "partiql"), allow(dead_code))]
pub fn parse_update_expr(
    update_expr: &str,
    limits: &LimitsConfig,
) -> Result<Vec<UpdateAction>, DynamoDbError> {
    check_expression_size(update_expr, ExpressionKind::Update, limits)?;
    tokenize_for(
        update_expr,
        limits.max_expression_tokens,
        ExpressionKind::Update,
    )
    .and_then(|update_tokens| {
        if limits.enforce_reserved_keywords {
            validate_no_reserved_words(&update_tokens)?;
        }
        parse_update_from(&update_tokens, update_expr, limits.max_expression_depth)
    })
    .map_err(|e| prefix_expression_error(e, ExpressionKind::Update))
}

/// Size-check, tokenize, parse, and semantically validate an
/// `UpdateExpression` against the request's expression maps: every syntax
/// error first, then the service's single ordered walk (function names,
/// operand counts and types, undefined references, repeated sections), then
/// overlapping paths. See `extenddb_core::expression::validate_update_semantics`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the `Invalid
/// UpdateExpression:` prefix.
pub fn parse_update_expr_checked(
    update_expr: &str,
    maps: &ExpressionMaps,
    limits: &LimitsConfig,
) -> Result<Vec<UpdateAction>, DynamoDbError> {
    check_expression_size(update_expr, ExpressionKind::Update, limits)?;
    let parsed = tokenize_for(
        update_expr,
        limits.max_expression_tokens,
        ExpressionKind::Update,
    )
    .and_then(|update_tokens| {
        if limits.enforce_reserved_keywords {
            validate_no_reserved_words(&update_tokens)?;
        }
        parse_update_sections(
            &update_tokens,
            Some(update_expr),
            limits.max_expression_depth,
        )
    })
    .map_err(|e| prefix_expression_error(e, ExpressionKind::Update))?;
    validate_update_semantics(&parsed, maps)?;
    Ok(parsed.actions)
}

/// Size-check, tokenize, parse, and semantically validate a condition-grammar
/// expression (`ConditionExpression` or `FilterExpression`) against the
/// request's expression maps. Syntax errors come first, then the service's
/// ordered walk: undefined references, function names, operand counts and
/// types, and functions in the wrong position. See
/// `extenddb_core::expression::validate_condition_semantics`.
///
/// `kind` labels the messages; `include_length` decides the size-error suffix
/// (see [`check_expression_size_with`]).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the `Invalid {kind}:` prefix.
pub fn parse_condition_checked(
    expr: &str,
    maps: &ExpressionMaps,
    limits: &LimitsConfig,
    include_length: bool,
    kind: ExpressionKind,
) -> Result<Expr, DynamoDbError> {
    if expr.is_empty() {
        return Err(DynamoDbError::ValidationException(format!(
            "Invalid {kind}: The expression can not be empty;"
        )));
    }
    let parsed = parse_condition_expr_with(expr, limits, include_length)
        .map_err(|e| prefix_expression_error(e, kind))?;
    validate_condition_semantics(&parsed, maps, kind)?;
    Ok(parsed)
}

/// Parse an optional filter expression (grammar only, `FilterExpression`
/// prefix). The handlers run the semantic pass through
/// [`parse_condition_checked`]; this remains for the parser tests.
#[cfg(test)]
pub fn parse_optional_filter(
    expr: Option<&str>,
    limits: &LimitsConfig,
    include_length: bool,
) -> Result<Option<Expr>, DynamoDbError> {
    match expr {
        Some(s) if !s.is_empty() => parse_condition_expr_with(s, limits, include_length)
            .map(Some)
            .map_err(|e| prefix_expression_error(e, ExpressionKind::Filter)),
        _ => Ok(None),
    }
}

/// Resolve a condition from either `ConditionExpression` or legacy `Expected`.
///
/// `DynamoDB` rejects requests that specify both. Returns the parsed condition
/// AST and the expression maps to use for evaluation.
///
/// # Errors
///
/// Returns `ValidationException` if both `ConditionExpression` and `Expected` are set,
/// or for any parsing/desugaring errors.
pub fn resolve_condition(
    condition_expression: Option<&str>,
    names: Option<&HashMap<String, String>>,
    values: Option<&HashMap<String, AttributeValue>>,
    expected: Option<&HashMap<String, ExpectedAttributeValue>>,
    conditional_operator: Option<ConditionalOperator>,
    limits: &LimitsConfig,
) -> Result<(Option<Expr>, ExpressionMaps), DynamoDbError> {
    let has_condition = condition_expression.is_some_and(|s| !s.is_empty());
    let has_expected = expected.is_some_and(|m| !m.is_empty());

    extenddb_core::validation::validate_no_expression_param_mixing(
        &[("Expected", has_expected)],
        &[("ConditionExpression", has_condition)],
    )?;

    if let Some(exp) = expected.filter(|m| !m.is_empty()) {
        let (expr, mut maps) = desugar_expected(exp, conditional_operator.unwrap_or_default())?;
        // Merge request-level ExpressionAttributeNames/Values so UpdateExpression
        // placeholders still resolve when Expected is used for the condition.
        if let Some(n) = names {
            for (k, v) in n {
                maps.names
                    .entry(k.strip_prefix('#').unwrap_or(k).to_owned())
                    .or_insert_with(|| v.clone());
            }
        }
        if let Some(v) = values {
            for (k, val) in v {
                maps.values
                    .entry(k.strip_prefix(':').unwrap_or(k).to_owned())
                    .or_insert_with(|| val.clone());
            }
        }
        // Re-parse numerics after merging additional values.
        maps.pre_parse_numerics();
        return Ok((Some(expr), maps));
    }

    let maps = build_expression_maps(names, values);
    // The single-item write APIs report an over-size condition without the
    // length suffix; transactions keep it (see `check_expression_size_with`).
    // The whole condition, syntax and semantics, is checked here before the
    // caller looks at any other expression, as the service does.
    let condition = match condition_expression {
        Some(s) if !s.is_empty() => Some(parse_condition_checked(
            s,
            &maps,
            limits,
            false,
            ExpressionKind::Condition,
        )?),
        _ => None,
    };
    Ok((condition, maps))
}

/// Tokenize, reserved-word check, and parse a `ProjectionExpression`.
///
/// Errors carry the `ProjectionExpression` prefix, matching Amazon `DynamoDB`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for syntax or reserved-word errors.
pub fn parse_projection_expr(
    proj_str: &str,
    limits: &LimitsConfig,
) -> Result<Vec<Vec<PathElement>>, DynamoDbError> {
    check_expression_size(proj_str, ExpressionKind::Projection, limits)?;
    let result = tokenize_for(
        proj_str,
        limits.max_expression_tokens,
        ExpressionKind::Projection,
    )
    .and_then(|tokens| {
        if limits.enforce_reserved_keywords {
            validate_no_reserved_words(&tokens)?;
        }
        parse_projection(&tokens)
    });
    result.map_err(|e| prefix_expression_error(e, ExpressionKind::Projection))
}

/// Size-check, tokenize, reserved-word check, and parse a
/// `KeyConditionExpression`, then reject a `#name` or `:value` the request
/// does not define.
///
/// `maps` holds the request's `ExpressionAttributeNames` and
/// `ExpressionAttributeValues`. The parse reads them to refuse an undefined
/// reference, a `begins_with` operand of the wrong type and a second
/// condition on one key attribute.
///
/// Errors carry the `KeyConditionExpression` prefix, matching Amazon
/// `DynamoDB`. The references are checked once the whole expression parses,
/// in the order they stand in the text, names and values alike (measured
/// 2026-10-27: `pk = :q AND #n = :v` names `:q`, `#b = :p AND #a > :q` names
/// `#b`). The check runs before the key schema is consulted, so an undefined
/// `#n` is reported as such rather than as a key schema mismatch (measured
/// 2026-10-14).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for over-size, syntax, or
/// reserved-word errors, and for the faults above. A fault in the key
/// condition's shape is the `Err` inside `Ok`, as
/// [`parse_key_condition_with_maps`] returns it.
pub fn parse_key_condition_expr(
    expr: &str,
    maps: &ExpressionMaps,
    limits: &LimitsConfig,
) -> Result<Result<KeyCondition, DynamoDbError>, DynamoDbError> {
    check_expression_size(expr, ExpressionKind::KeyCondition, limits)?;
    tokenize_for(
        expr,
        limits.max_expression_tokens,
        ExpressionKind::KeyCondition,
    )
    .and_then(|tokens| {
        if limits.enforce_reserved_keywords {
            validate_no_reserved_words(&tokens)?;
        }
        parse_key_condition_with_maps(&tokens, maps)
    })
    .map_err(|e| prefix_expression_error(e, ExpressionKind::KeyCondition))
}

/// Prefix an expression error with the expression type, matching `DynamoDB`'s format.
///
/// `FilterExpression` shares the condition parser, so its errors arrive labelled
/// `ConditionExpression`; those are relabelled to `expr_type`. Errors already
/// labelled with another expression type, or non-expression validation errors,
/// are returned unchanged.
pub fn prefix_expression_error(err: DynamoDbError, kind: ExpressionKind) -> DynamoDbError {
    match err {
        DynamoDbError::ValidationException(msg) => {
            if let Some(rest) = msg.strip_prefix("Invalid ConditionExpression:") {
                DynamoDbError::ValidationException(format!("Invalid {kind}:{rest}"))
            } else if let Some(rest) = msg.strip_prefix("Invalid expression:") {
                DynamoDbError::ValidationException(format!("Invalid {kind}:{rest}"))
            } else if msg.starts_with("Invalid ") || msg.starts_with("1 validation") {
                DynamoDbError::ValidationException(msg)
            } else {
                DynamoDbError::ValidationException(format!("Invalid {kind}: {msg}"))
            }
        }
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::limits::LimitsConfig;

    const CONDITION_REDUNDANT: &str =
        "Invalid ConditionExpression: The expression has redundant parentheses;";

    #[test]
    fn condition_redundant_parens_rejected_with_canonical_message() {
        let limits = LimitsConfig::default();
        for expr in [
            "((a = :v))",
            "(((a = :v)))",
            "((a = :v AND b = :v2))",
            "((NOT (a = :v)))",
        ] {
            let err = parse_condition_expr_with(expr, &limits, true).unwrap_err();
            assert!(
                matches!(&err, DynamoDbError::ValidationException(msg) if msg == CONDITION_REDUNDANT),
                "expr {expr}: got {err:?}"
            );
        }
    }

    #[test]
    fn condition_valid_parens_accepted() {
        let limits = LimitsConfig::default();
        for expr in [
            "(a = :v)",
            "(a = :v) AND (b = :v2)",
            "((a = :v) AND (b = :v2))",
            "(NOT (a = :v))",
        ] {
            assert!(
                parse_condition_expr_with(expr, &limits, true).is_ok(),
                "expr {expr} should parse"
            );
        }
    }

    #[test]
    fn filter_redundant_parens_rejected_with_filter_label() {
        let limits = LimitsConfig::default();
        let err = parse_optional_filter(Some("((a = :v))"), &limits, true).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid FilterExpression: The expression has redundant parentheses;"),
            "got {err:?}"
        );
    }

    #[test]
    fn filter_parser_errors_carry_filter_label() {
        let limits = LimitsConfig::default();
        let err = parse_optional_filter(Some("a"), &limits, true).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg.starts_with("Invalid FilterExpression:")),
            "got {err:?}"
        );
    }

    /// A name that starts with `_` in a filter and in a `PutItem` condition, in
    /// the parse each runs, with Amazon `DynamoDB`'s answers (measured
    /// 2026-11-14 and 2026-11-18). The condition of a single-item write counts
    /// the refusal: `single_item_write_prefix` adds the count, as `PutItem`
    /// does.
    #[test]
    fn a_name_that_starts_with_an_underscore_is_refused_as_the_service_refuses_it() {
        use ExpressionKind::{Condition, Filter};
        let limits = LimitsConfig::default();
        let counted = "1 validation error detected: ";
        let filter = parse_optional_filter(Some("attribute_exists(_x)"), &limits, false).map(drop);
        let put = Some("attribute_not_exists(_x)");
        let condition = resolve_condition(put, None, None, None, None, &limits)
            .map(drop)
            .map_err(single_item_write_prefix);
        let rows = [
            (filter, "", Filter, "(_x"),
            (condition, counted, Condition, "(_x"),
        ];
        for (answer, count_text, kind, near) in rows {
            let expected =
                format!("{count_text}Invalid {kind}: Syntax error; token: \"_\", near: \"{near}\"");
            assert!(
                matches!(&answer, Err(DynamoDbError::ValidationException(m)) if *m == expected),
                "got {answer:?}, expected {expected}"
            );
        }
    }

    #[test]
    fn filter_over_size_limit_keeps_size_suffix_through_relabel() {
        // Filter relabels through Condition; the size suffix must survive.
        let limits = LimitsConfig::default();
        let path = "a".to_owned() + &"z".repeat(limits.max_expression_length_bytes);
        let expr = format!("{path} = :v");
        let err = parse_optional_filter(Some(&expr), &limits, true).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if *msg == format!(
                    "Invalid FilterExpression: Expression size has exceeded the \
                     maximum allowed size; expression size: {}", expr.len())),
            "got {err:?}"
        );
    }

    #[test]
    fn condition_over_size_limit_keeps_size_suffix() {
        let limits = LimitsConfig::default();
        let path = "a".to_owned() + &"z".repeat(limits.max_expression_length_bytes);
        let expr = format!("attribute_not_exists({path})");
        let err = parse_condition_expr_with(&expr, &limits, true).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if *msg == format!(
                    "Invalid ConditionExpression: Expression size has exceeded the \
                     maximum allowed size; expression size: {}", expr.len())),
            "got {err:?}"
        );
    }

    #[test]
    fn projection_over_size_limit_omits_size_suffix() {
        let limits = LimitsConfig::default();
        let expr = "a".to_owned() + &"z".repeat(limits.max_expression_length_bytes);
        let err = parse_projection_expr(&expr, &limits).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid ProjectionExpression: Expression size has exceeded \
                           the maximum allowed size;"),
            "got {err:?}"
        );
    }

    #[test]
    fn expression_size_limit_is_bytes_not_chars() {
        // Over the limit in bytes but not in chars: still rejected.
        let limits = LimitsConfig::default();
        let half = limits.max_expression_length_bytes / 2;
        let path = "\u{00e9}".repeat(half + 1); // 'é' = 2 bytes; (half+1)*2 > limit
        assert!(path.chars().count() <= limits.max_expression_length_bytes);
        assert!(path.len() > limits.max_expression_length_bytes);
        let err = parse_projection_expr(&path, &limits).unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg.contains("Expression size has exceeded the maximum allowed size")),
            "got {err:?}"
        );
    }

    fn too_deep(kind: &str, levels: usize) -> String {
        format!(
            "Invalid {kind}: The document path has too many nesting levels; \
             nesting levels: {levels}"
        )
    }

    fn deep_path(levels: usize) -> String {
        (1..levels).fold("a".to_owned(), |p, i| format!("{p}.b{i}"))
    }

    #[test]
    fn a_projection_path_of_more_than_32_levels_is_refused_after_the_overlap() {
        let limits = LimitsConfig::default();
        let maps = build_expression_maps(None, None);
        let compile = |expr: &str| {
            let paths = parse_projection_expr(expr, &limits).unwrap();
            extenddb_core::expression::Projection::compile(&paths, &maps, true)
                .err()
                .map(|e| e.message().to_owned())
        };
        assert_eq!(compile(&deep_path(32)), None);
        assert_eq!(
            compile(&deep_path(33)),
            Some(too_deep("ProjectionExpression", 33))
        );
        assert!(
            compile(&format!("q, q, {}", deep_path(33)))
                .is_some_and(|m| m.contains("Two document paths overlap"))
        );
        // The path is counted once its names resolve, ahead of a later name.
        assert_eq!(
            compile(&format!("{}, #zz", deep_path(33))),
            Some(too_deep("ProjectionExpression", 33))
        );
        assert!(
            compile(&format!("#zz.{}", deep_path(33)))
                .is_some_and(|m| m.contains("attribute name") && m.contains("#zz"))
        );
    }

    #[test]
    fn a_key_condition_path_of_more_than_32_levels_is_refused_with_its_levels() {
        let limits = LimitsConfig::default();
        let values = HashMap::from([(":k".to_owned(), AttributeValue::S("x".to_owned()))]);
        let maps = build_expression_maps(None, Some(&values));
        let parse = |expr: &str| {
            parse_key_condition_expr(expr, &maps, &limits)
                .err()
                .map(|e| e.message().to_owned())
        };
        assert_eq!(
            parse(&format!("{} = :k", deep_path(32))),
            Some(
                "Invalid KeyConditionExpression: KeyConditionExpressions cannot have conditions on nested attributes"
                    .to_owned()
            )
        );
        assert_eq!(
            parse(&format!("{} = :k", deep_path(33))),
            Some(too_deep("KeyConditionExpression", 33))
        );
        assert!(
            parse(&format!("pk = :k AND {} junk", deep_path(33)))
                .is_some_and(|m| !m.contains("nesting levels"))
        );
        // Index steps count: a and 32 steps are 33 levels.
        let indexed = |steps: usize| (1..=steps).fold("a".to_owned(), |p, i| format!("{p}[{i}]"));
        assert_eq!(
            parse(&format!("pk = :k AND {} = :k", indexed(32))),
            Some(too_deep("KeyConditionExpression", 33))
        );
        // One pass in text order (#597, measured 2026-11-12): a path's names,
        // then its levels, then the next value or path.
        for expr in [
            format!("{} = :k AND pk = :nope", deep_path(33)),
            format!("{} = :k AND #zz = :k", deep_path(33)),
            format!("pk = :k AND {} = :nope", deep_path(33)),
            format!("pk = :k AND begins_with({}, :nope)", deep_path(33)),
        ] {
            assert_eq!(
                parse(&expr),
                Some(too_deep("KeyConditionExpression", 33)),
                "{expr}"
            );
        }
        // The names are read before the levels are counted.
        for expr in [
            format!("pk = :k AND #zz.{} = :k", deep_path(33)),
            format!("#zz = :k AND {} = :k", deep_path(33)),
        ] {
            assert!(
                parse(&expr).is_some_and(|m| m.contains("not defined") && m.contains("#zz")),
                "{expr}"
            );
        }
    }

    /// `parse_key_condition_expr` reads the request's `ExpressionAttributeNames`
    /// and `ExpressionAttributeValues`, keyed with `#` and `:` as a request
    /// carries them: a duplicate written through `#p` and an undefined `#u`
    /// each answer the service's message. The core tests cover the other
    /// rows.
    #[test]
    fn key_condition_parse_reads_the_request_maps() {
        let names: HashMap<String, String> = [("#p".to_owned(), "pk".to_owned())].into();
        let values: HashMap<String, AttributeValue> = [":a", ":b", ":c"]
            .into_iter()
            .map(|k| (k.to_owned(), AttributeValue::S("v".to_owned())))
            .collect();
        let maps = build_expression_maps(Some(&names), Some(&values));
        for (expr, want) in [
            (
                "#p = :a AND pk = :b",
                "Invalid KeyConditionExpression: KeyConditionExpressions must only contain \
                 one condition per key",
            ),
            (
                "pk = :a AND pk = :b AND #u = :c",
                "Invalid KeyConditionExpression: An expression attribute name used in the \
                 document path is not defined; attribute name: #u",
            ),
        ] {
            let got = parse_key_condition_expr(expr, &maps, &LimitsConfig::default());
            assert!(
                matches!(&got, Err(DynamoDbError::ValidationException(msg)) if msg == want),
                "expr {expr}: got {got:?}"
            );
        }
    }

    /// Size and token limits raised so only the depth limit refuses the
    /// expressions below.
    fn raised() -> LimitsConfig {
        LimitsConfig {
            max_expression_length_bytes: 4 << 20,
            max_expression_tokens: 1 << 20,
            ..LimitsConfig::default()
        }
    }

    /// Run `parse` on a thread with half a server worker's 2 MiB stack,
    /// failing the test after 10 seconds instead of hanging.
    fn on_small_stack(
        what: &'static str,
        parse: impl FnOnce() -> Result<(), DynamoDbError> + Send + 'static,
    ) -> Result<(), DynamoDbError> {
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::Builder::new()
            .stack_size(1 << 20)
            .spawn(move || {
                let _ = tx.send(parse());
            })
            .expect("spawn the parse thread");
        match rx.recv_timeout(std::time::Duration::from_secs(10)) {
            Ok(answer) => answer,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(worker.join().expect_err("no answer and no panic"))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("{what} ran for 10 s"),
        }
    }

    #[test]
    fn update_expression_past_the_depth_limit_is_refused() {
        let limits = raised();
        let nested = |levels: usize| {
            format!(
                "SET qty = {}:v{}",
                "(qty + ".repeat(levels),
                ")".repeat(levels)
            )
        };
        let at_limit = nested(limits.max_expression_depth);
        assert!(parse_update_expr(&at_limit, &limits).is_ok());
        for levels in [limits.max_expression_depth + 1, 50_000] {
            let expr = nested(levels);
            let err = on_small_stack("deep update", move || {
                parse_update_expr(&expr, &raised()).map(drop)
            })
            .unwrap_err();
            assert!(
                matches!(&err, DynamoDbError::ValidationException(msg)
                    if msg == "Invalid UpdateExpression: expression nesting depth exceeded"),
                "{levels} levels: got {err:?}"
            );
        }
    }

    #[test]
    fn update_expression_calls_past_the_depth_limit_are_refused() {
        let expr = format!(
            "SET qty = {}:v{}",
            "list_append(qty, ".repeat(50_000),
            ")".repeat(50_000)
        );
        let err = on_small_stack("deep update calls", move || {
            parse_update_expr(&expr, &raised()).map(drop)
        })
        .unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid UpdateExpression: expression nesting depth exceeded"),
            "got {err:?}"
        );
    }

    #[test]
    fn condition_and_filter_size_calls_past_the_depth_limit_are_refused() {
        let expr = format!("{}qty{} > :v", "size(".repeat(50_000), ")".repeat(50_000));
        let condition = expr.clone();
        let err = on_small_stack("deep condition", move || {
            parse_condition_expr_with(&condition, &raised(), true).map(drop)
        })
        .unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid ConditionExpression: expression nesting depth exceeded"),
            "got {err:?}"
        );
        let err = on_small_stack("deep filter", move || {
            parse_optional_filter(Some(&expr), &raised(), true).map(drop)
        })
        .unwrap_err();
        assert!(
            matches!(&err, DynamoDbError::ValidationException(msg)
                if msg == "Invalid FilterExpression: expression nesting depth exceeded"),
            "got {err:?}"
        );
    }
}
