// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for building expression maps and parsing expressions.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    ConditionFault, Expr, ExpressionKind, ExpressionMaps, KeyCondition, PathElement, Token,
    UpdateAction, check_expression_size, check_expression_size_with, check_redundant_parens,
    check_resolved_expression_size, list_index_out_of_range, parse_condition_classified,
    parse_key_condition_with_maps, parse_projection_from, parse_translated_update,
    parse_update_sections_reserved, syntax_error_after_call, tokenize_for, tokenize_with_limit,
    validate_condition_semantics, validate_no_reserved_words, validate_operator_count,
    validate_update_semantics,
};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, ConditionalOperator, ExpectedAttributeValue};

use crate::expected::desugar_expected;

pub(crate) mod empty;

/// Tokenize an expression and optionally validate reserved keywords.
pub fn tokenize_expression(
    input: &str,
    limits: &LimitsConfig,
) -> Result<Vec<Token>, DynamoDbError> {
    let tokens = tokenize_with_limit(input, limits.max_expression_tokens)?;
    check_reserved_words(&tokens, limits)?;
    Ok(tokens)
}

/// The reserved-word check, when `enforce_reserved_keywords` is set.
fn check_reserved_words(tokens: &[Token], limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    if limits.enforce_reserved_keywords {
        validate_no_reserved_words(tokens)?;
    }
    Ok(())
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
/// the unused-name and unused-value messages, the names-or-values-without-
/// expression messages, and the size refusal of the values (measured
/// 2026-12-13), and the two `ConditionalOperator` count refusals (measured
/// 2026-12-19). The read APIs, the batch APIs, and the transactions
/// return the same messages bare. Apply this at the expression stage and the
/// `ConditionalOperator` count check of those three handlers only; other
/// validation messages there ("Cannot update attribute pk", key schema, item
/// size) carry no prefix on the service.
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
const SINGLE_ITEM_WRITE_WRAPPED: [&str; 7] = [
    "Invalid ConditionExpression:",
    "Invalid UpdateExpression:",
    "Value provided in ExpressionAttribute",
    "ExpressionAttributeNames can only be specified",
    "ExpressionAttributeValues can only be specified",
    "ExpressionAttributeValues exceeds max size",
    "ConditionalOperator can",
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

/// The answer to a call refused by its name where it crosses the depth
/// limit: a syntax error anywhere, then a reserved word written up to the end
/// of the call, then the refusal (measured 2026-12-31: `NOT` x150 `foo(a) =
/// :w AND name = :w AND` answers the syntax error, `NOT` x150 `foo(name) =
/// :w` the reserved word, and `NOT` x150 `foo(pk) = :w AND name = :w` as a
/// key condition the function name).
fn call_at_depth(
    fault: ConditionFault,
    tokens: &[Token],
    expr: &str,
    limits: &LimitsConfig,
) -> DynamoDbError {
    let ConditionFault::CallAtDepth { err, start, end } = fault else {
        return fault.into();
    };
    if let Some(syntax) = syntax_error_after_call(tokens, expr, start, limits.max_expression_depth)
    {
        return syntax;
    }
    if limits.enforce_reserved_keywords
        && let Err(reserved) = validate_no_reserved_words(&tokens[..end])
    {
        return reserved;
    }
    err
}

fn is_redundant_parentheses(err: &DynamoDbError) -> bool {
    matches!(err, DynamoDbError::ValidationException(msg) if msg.contains("redundant parentheses"))
}

/// Tokenize and parse a required `ConditionExpression`,
/// with the size-error length suffix decided by the caller (see
/// `check_expression_size_with`). Also returns the first list index of the
/// expression above 2147483647, which the semantic pass refuses.
///
/// A reserved word is a fault of the semantic walk, after every syntax error
/// (see `validate_condition_semantics`).
///
/// Errors carry the `ConditionExpression` prefix, matching Amazon DynamoDB.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for over-size and syntax errors.
pub fn parse_condition_expr_with(
    expr: &str,
    limits: &LimitsConfig,
    include_length: bool,
) -> Result<(Expr, Option<String>), DynamoDbError> {
    check_expression_size_with(expr, ExpressionKind::Condition, limits, include_length)?;
    tokenize_with_limit(expr, limits.max_expression_tokens)
        .and_then(|tokens| {
            let parsed =
                match parse_condition_classified(&tokens, expr, limits.max_expression_depth) {
                    Ok(parsed) => parsed,
                    Err(fault @ ConditionFault::CallAtDepth { .. }) => {
                        return Err(call_at_depth(fault, &tokens, expr, limits));
                    }
                    // The service words a syntax error itself, and it refuses
                    // redundant parentheses while it parses. Any other parser text
                    // is ExtendDB's own, and the service has no depth limit, so a
                    // reserved word anywhere comes first (as on main).
                    Err(ConditionFault::Other(err))
                        if limits.enforce_reserved_keywords && !is_redundant_parentheses(&err) =>
                    {
                        validate_no_reserved_words(&tokens)?;
                        return Err(err);
                    }
                    Err(fault) => return Err(fault.into()),
                };
            Ok((parsed, list_index_out_of_range(&tokens).map(str::to_owned)))
        })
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
        parse_translated_update(&update_tokens, update_expr, limits.max_expression_depth)
    })
    .map_err(|e| prefix_expression_error(e, ExpressionKind::Update))
}

/// Size-check, tokenize, parse, and semantically validate an
/// `UpdateExpression` against the request's expression maps: every syntax
/// error first, then the service's single ordered walk (function names,
/// operand counts and types, undefined references, repeated sections), then
/// overlapping paths. See `extenddb_core::expression::validate_update_semantics`.
/// `translated` is set for an update translated from a `PartiQL` statement,
/// whose function operands may be sums in parentheses (see
/// `extenddb_core::expression::parse_translated_update`).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the `Invalid
/// UpdateExpression:` prefix.
pub fn parse_update_expr_checked(
    update_expr: &str,
    maps: &ExpressionMaps,
    limits: &LimitsConfig,
    translated: bool,
) -> Result<Vec<UpdateAction>, DynamoDbError> {
    check_expression_size(update_expr, ExpressionKind::Update, limits)?;
    let (parsed, list_index) = tokenize_for(
        update_expr,
        limits.max_expression_tokens,
        ExpressionKind::Update,
    )
    .and_then(|update_tokens| {
        let parsed = parse_update_sections_reserved(
            &update_tokens,
            update_expr,
            limits.max_expression_depth,
            limits.enforce_reserved_keywords,
            translated,
        )?;
        Ok((
            parsed,
            list_index_out_of_range(&update_tokens).map(str::to_owned),
        ))
    })
    .map_err(|e| prefix_expression_error(e, ExpressionKind::Update))?;
    validate_update_semantics(
        &parsed,
        list_index.as_deref(),
        maps,
        limits.enforce_reserved_keywords,
    )?;
    Ok(parsed.actions)
}

/// Size-check, tokenize, parse, and semantically validate a condition-grammar
/// expression (`ConditionExpression` or `FilterExpression`) against the
/// request's expression maps. Syntax errors come first, then the service's
/// ordered walk: reserved words, undefined references, function names,
/// operand counts and types, and functions in the wrong position, each where
/// it is written. See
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
    empty::refuse_empty_expression(Some(expr), kind)?;
    let (parsed, list_index) = parse_condition_expr_with(expr, limits, include_length)
        .map_err(|e| prefix_expression_error(e, kind))?;
    validate_condition_semantics(
        &parsed,
        list_index.as_deref(),
        maps,
        kind,
        limits.condition_function_operands,
        limits.enforce_reserved_keywords,
    )?;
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
        Some(s) => parse_condition_expr_with(s, limits, include_length)
            .map(|(parsed, _)| Some(parsed))
            .map_err(|e| prefix_expression_error(e, ExpressionKind::Filter)),
        None => Ok(None),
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
    let has_condition = condition_expression.is_some();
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
    // caller looks at any other expression, as the service does. The operator
    // count follows the semantic pass, before the unused placeholder check and
    // the table lookup. TransactWriteItems counts in `parse_write_expressions`
    // in the same order (measured 2026-11-19 and 2026-12-24).
    // The size of the condition with its names and values follows the count
    // (measured 2026-12-15).
    let condition = match condition_expression {
        Some(s) => {
            let expr = parse_condition_checked(s, &maps, limits, false, ExpressionKind::Condition)?;
            validate_operator_count(
                &expr,
                ExpressionKind::Condition,
                limits.max_expression_operators,
            )?;
            check_resolved_expression_size(s, &maps, ExpressionKind::Condition, limits)?;
            Some(expr)
        }
        _ => None,
    };
    Ok((condition, maps))
}

/// Tokenize, parse, and reserved-word check a `ProjectionExpression`. Also
/// returns the first list index of the expression above 2147483647, which
/// `Projection::compile` refuses. A syntax error comes ahead of a reserved
/// word (measured 2026-12-24: `some-name` answers token "-", near
/// "some-name").
///
/// Errors carry the `ProjectionExpression` prefix, matching Amazon `DynamoDB`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for syntax or reserved-word errors.
pub fn parse_projection_expr(
    proj_str: &str,
    limits: &LimitsConfig,
) -> Result<(Vec<Vec<PathElement>>, Option<String>), DynamoDbError> {
    check_expression_size(proj_str, ExpressionKind::Projection, limits)?;
    let result = tokenize_for(
        proj_str,
        limits.max_expression_tokens,
        ExpressionKind::Projection,
    )
    .and_then(|tokens| {
        let paths = parse_projection_from(&tokens, proj_str)?;
        check_reserved_words(&tokens, limits)?;
        Ok((paths, list_index_out_of_range(&tokens).map(str::to_owned)))
    });
    result.map_err(|e| prefix_expression_error(e, ExpressionKind::Projection))
}

/// Size-check, tokenize, reserved-word check, and parse a
/// `KeyConditionExpression`, then reject a `#name` or `:value` the request
/// does not define and a document path of more than 32 elements.
///
/// `maps` holds the request's `ExpressionAttributeNames` and
/// `ExpressionAttributeValues`. The parse reads them to refuse an undefined
/// reference, a `begins_with` operand of the wrong type and a second
/// condition on one key attribute.
///
/// Errors carry the `KeyConditionExpression` prefix, matching Amazon
/// `DynamoDB`. Once the whole expression parses, the references and the path
/// lengths are checked in one pass in text order, names and values alike.
/// Measured 2026-10-27: `pk = :q AND #n = :v` names `:q`, and
/// `#b = :p AND #a > :q` names `#b`. See
/// `extenddb_core::expression::parse_key_condition_with_maps` for the
/// lengths. The check runs before the key schema is consulted, so an
/// undefined `#n` is reported as such rather than as a key schema mismatch
/// (measured 2026-10-14).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for over-size, syntax, or
/// reserved-word errors, for the faults above, and for a fault of the
/// semantic pass of a condition, which runs on every key condition that the
/// condition grammar parses. A fault in the key condition's shape is the `Err` inside `Ok`, as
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
        // The service reads a key condition with the condition grammar first.
        // A syntax error in that grammar comes before the operator count and
        // the key condition rules (measured 2026-11-19: `pk = :p OR` answers
        // token "<EOF>", near "OR"; `pk = :p =` token "=", near ":p ="; `pk =
        // :p sk = :s` token "sk", near ":p sk ="). The count comes next: `pk =
        // :v OR` + 150 terms answers the count, not the operator refusal, and
        // 151 AND-joined equalities answer the count ahead of the
        // one-condition-per-key check (measured 2026-10-25). The semantic
        // pass of a condition runs on every key condition that parses, and a
        // bare reserved word is one of its faults: it answers the first fault
        // in written order ahead of the count and the key condition rules
        // (measured 2026-11-20: `#x = :p AND` 150 terms answers the undefined
        // `#x`; 2026-12-15: `pk IN` with 101 operands answers the count;
        // 2026-12-24: `pk = :nope AND name = :s` answers `:nope`, `pk = :p OR
        // #u = :s` the undefined `#u`, `size(:n) = :b AND name = :c` with an
        // N `:n` the operand type of `size`, `pk = :p AND sk[2147483648] =
        // :nope` the list index, and `name = :p =` the syntax error). When
        // the condition checks find no fault, DynamoDB reads the key
        // condition from its outermost operator inward, left operand first.
        // When it meets a `size` call first, it refuses the request as a
        // nested operation. When it meets an OR, a
        // NOT, an IN or an `attribute_exists`, `attribute_not_exists` or
        // `attribute_type` call first, it refuses it as an invalid operator
        // (measured 2026-12-19). The key condition parser gives the nested
        // operation text when the size clause is the left operand of such an
        // OR (#2583), `expected ')'` for another parenthesised OR (#2584),
        // and the nested operation text for `size(sk) IN (...)` (#2529). When
        // the condition grammar refuses the text in another way, the key
        // condition parser reports the error in its own words. A reserved word
        // comes after the syntax error and before the rest (measured
        // 2026-12-24: `pk-name = :v` answers token "-", near "pk-name").
        match parse_condition_classified(&tokens, expr, limits.max_expression_depth) {
            Ok(condition) => {
                let count = validate_operator_count(
                    &condition,
                    ExpressionKind::KeyCondition,
                    limits.max_expression_operators,
                );
                validate_condition_semantics(
                    &condition,
                    list_index_out_of_range(&tokens),
                    maps,
                    ExpressionKind::KeyCondition,
                    limits.condition_function_operands,
                    limits.enforce_reserved_keywords,
                )?;
                count?;
            }
            Err(ConditionFault::Syntax(err)) => return Err(err),
            Err(fault @ ConditionFault::CallAtDepth { .. }) => {
                return Err(call_at_depth(fault, &tokens, expr, limits));
            }
            // The redundant parentheses refusal comes ahead of a reserved
            // word (measured 2026-12-24: `((pk = :p)) AND name = :s`), and
            // the key condition parser makes it first.
            Err(ConditionFault::Other(_)) => {
                if limits.enforce_reserved_keywords && check_redundant_parens(&tokens).is_ok() {
                    validate_no_reserved_words(&tokens)?;
                }
            }
        }
        parse_key_condition_with_maps(&tokens, expr, maps)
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

    /// An expression of one space is a syntax error at the end of the
    /// expression, as Amazon `DynamoDB` answers it (#1817, 2026-12-09, five
    /// members: `FilterExpression` on Query and Scan, `KeyConditionExpression`
    /// on Query, `ConditionExpression` on `PutItem`, `UpdateItem`,
    /// `DeleteItem` and `TransactWriteItems`, `UpdateExpression` on
    /// `UpdateItem` and `TransactWriteItems`, `ProjectionExpression` on Query,
    /// Scan, `GetItem`, `BatchGetItem` and `TransactGetItems`). The empty
    /// string keeps its own message.
    #[test]
    fn a_whitespace_only_expression_is_a_syntax_error() {
        let limits = LimitsConfig::default();
        let maps = build_expression_maps(None, None);
        let syntax =
            |member: &str| format!("Invalid {member}: Syntax error; token: \"<EOF>\", near: \" \"");
        let message = |err: DynamoDbError| match err {
            DynamoDbError::ValidationException(msg) => msg,
            other => format!("{other:?}"),
        };
        assert_eq!(
            message(parse_projection_expr(" ", &limits).unwrap_err()),
            syntax("ProjectionExpression")
        );
        assert_eq!(
            message(parse_update_expr_checked(" ", &maps, &limits, false).unwrap_err()),
            syntax("UpdateExpression")
        );
        assert_eq!(
            message(parse_key_condition_expr(" ", &maps, &limits).unwrap_err()),
            syntax("KeyConditionExpression")
        );
        for kind in [ExpressionKind::Condition, ExpressionKind::Filter] {
            let err = parse_condition_checked(" ", &maps, &limits, false, kind).unwrap_err();
            assert_eq!(message(err), syntax(kind.as_str()));
        }
        let err = parse_condition_checked("", &maps, &limits, false, ExpressionKind::Condition)
            .unwrap_err();
        assert_eq!(
            message(err),
            "Invalid ConditionExpression: The expression can not be empty;"
        );
    }

    /// Whitespace other than one space puts the whole input in `near`, the
    /// whitespace kept. Amazon `DynamoDB` answers two spaces, a tab, a line
    /// feed, a carriage return, `" \t\n\r "` and runs of 3 to 4096 spaces that
    /// way (comment of 2026-12-10 on #839; a comparison with us-east-1 on
    /// 2026-12-12, each request twice).
    #[test]
    fn a_whitespace_only_expression_other_than_one_space_echoes_the_input() {
        let limits = LimitsConfig::default();
        let maps = build_expression_maps(None, None);
        let message = |err: DynamoDbError| match err {
            DynamoDbError::ValidationException(msg) => msg,
            other => format!("{other:?}"),
        };
        let long = " ".repeat(4096);
        for input in ["\t", "\n", "\r", " \t\n\r ", "  ", "   ", long.as_str()] {
            let expected = format!(
                "Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"{input}\""
            );
            let err =
                parse_condition_checked(input, &maps, &limits, false, ExpressionKind::Condition)
                    .unwrap_err();
            assert_eq!(message(err), expected);
            let err = parse_projection_expr(input, &limits).unwrap_err();
            assert_eq!(
                message(err),
                expected.replace("ConditionExpression", "ProjectionExpression")
            );
        }
    }

    const REDUNDANT: &str = "The expression has redundant parentheses;";
    const RESERVED_NAME: &str = "Attribute name is a reserved keyword; reserved keyword: name";
    const EMPTY_CALL: &str = r#"Syntax error; token: ")", near: "()""#;
    const ZERO_ONE: &str = r#"Syntax error; token: "1", near: "01]""#;
    const EOF_AND: &str = r#"Syntax error; token: "<EOF>", near: "AND""#;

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

    /// A reserved word is a fault of the walk: a syntax error written after it
    /// comes first, and so does the redundant parentheses refusal. The service
    /// has no depth limit, so a reserved word beside a too deep chain of NOTs
    /// is the answer. Rows measured twice in us-east-1 on 2026-12-25, and the
    /// syntax error rows and the rows that end after a deep call on
    /// 2026-12-31.
    #[test]
    fn a_reserved_word_follows_the_grammar_and_precedes_the_depth_refusal() {
        let limits = raised();
        let maps = build_expression_maps(
            None,
            Some(&HashMap::from([(
                ":w".to_owned(),
                AttributeValue::S("w".to_owned()),
            )])),
        );
        let deep = "NOT ".repeat(limits.max_expression_depth + 1);
        let at_limit = "NOT ".repeat(limits.max_expression_depth);
        let paren = format!("{}a = :w{}", "(".repeat(100), ")".repeat(100));
        let rows = [
            ("name = :w", RESERVED_NAME),
            ("name = :w AND #u = :w", RESERVED_NAME),
            (
                "#u = :w AND name = :w",
                "An expression attribute name used in the document path is not defined; attribute name: #u",
            ),
            (
                "name = :w AND",
                "Syntax error; token: \"<EOF>\", near: \"AND\"",
            ),
            (&format!("name = :w AND {paren}"), REDUNDANT),
            (&format!("{paren} AND name = :w"), REDUNDANT),
            (&format!("{deep}a = :w AND name = :w"), RESERVED_NAME),
            (&format!("name = :w AND {deep}a = :w"), RESERVED_NAME),
            (
                &format!("{deep}a = :w"),
                "expression nesting depth exceeded",
            ),
            // A syntax error comes first, wherever it is written.
            (
                "a = :w AND name",
                r#"Syntax error; token: "<EOF>", near: "name""#,
            ),
            ("NOT name", r#"Syntax error; token: "<EOF>", near: "name""#),
            ("(name)", r#"Syntax error; token: "<EOF>", near: ")""#),
            (
                "name BETWEEN :w",
                r#"Syntax error; token: "<EOF>", near: ":w""#,
            ),
            (
                "attribute_exists(name",
                r#"Syntax error; token: "<EOF>", near: "name""#,
            ),
            ("name = :w AND foo()", EMPTY_CALL),
            ("name = :w AND size()", EMPTY_CALL),
            ("attribute_exists(name) AND attribute_exists()", EMPTY_CALL),
            ("name = :w AND l[01] = :w", ZERO_ONE),
            ("l[01] = :w AND name = :w", ZERO_ONE),
            ("name[01] = :w", ZERO_ONE),
            (
                "a = :w AND name[00] = :w",
                r#"Syntax error; token: "0", near: "00]""#,
            ),
            (
                "name = :w AND l[012] = :w",
                r#"Syntax error; token: "12", near: "012]""#,
            ),
            // The parser's own text for a shape the service accepts: main's
            // answer, the reserved word.
            ("(name) = :w", RESERVED_NAME),
            ("a = (name)", RESERVED_NAME),
            ("(a) = :w AND name = :w", RESERVED_NAME),
            ("contains((name), :w)", RESERVED_NAME),
            ("a BETWEEN (name) AND :w", RESERVED_NAME),
            // A call refused by its name where the depth limit is crossed:
            // a reserved word up to the end of the call comes first.
            (
                &format!("name = :w AND {at_limit}foo(a) = :w"),
                RESERVED_NAME,
            ),
            (&format!("{at_limit}foo(name) = :w"), RESERVED_NAME),
            (
                &format!("{at_limit}attribute_exists(a) = :w AND name = :w"),
                "The function is not allowed to be used this way in an expression; function: attribute_exists",
            ),
            (
                &format!("{at_limit}foo(a) = :w AND name = :w"),
                "Invalid function name; function: foo",
            ),
            // A syntax error after that call comes first.
            (&format!("{at_limit}foo(a) = :w AND name = :w AND"), EOF_AND),
            (&format!("{at_limit}foo(name) = :w AND"), EOF_AND),
            (&format!("name = :w AND {at_limit}foo(a) = :w AND"), EOF_AND),
            (&format!("{at_limit}foo(a) = :w AND a = :w AND"), EOF_AND),
            (
                &format!("{at_limit}attribute_exists(a) = :w AND name = :w AND"),
                EOF_AND,
            ),
            (
                &format!("{at_limit}foo(a) = :w AND name = :w OR"),
                r#"Syntax error; token: "<EOF>", near: "OR""#,
            ),
            (
                &format!("{at_limit}foo(a) = :w AND (name = :w"),
                r#"Syntax error; token: "<EOF>", near: ":w""#,
            ),
        ];
        for (expr, want) in rows {
            for kind in [ExpressionKind::Condition, ExpressionKind::Filter] {
                let err = on_small_stack("deep condition", {
                    let (expr, maps, limits) = (expr.to_owned(), maps.clone(), raised());
                    move || parse_condition_checked(&expr, &maps, &limits, true, kind).map(drop)
                })
                .unwrap_err();
                let DynamoDbError::ValidationException(msg) = err else {
                    panic!("{expr}: {err:?}");
                };
                assert_eq!(msg, format!("Invalid {}: {want}", kind.as_str()), "{expr}");
            }
        }
    }

    /// A key condition answers a call refused at the depth limit as a
    /// condition does (rows measured twice in us-east-1 on 2026-12-31).
    #[test]
    fn a_key_condition_call_at_the_depth_limit_is_answered_in_written_order() {
        let at_limit = "NOT ".repeat(raised().max_expression_depth);
        let rows = [
            (
                format!("{at_limit}foo(pk) = :w AND name = :w"),
                "Invalid function name; function: foo",
            ),
            (format!("{at_limit}foo(name) = :w"), RESERVED_NAME),
            (format!("{at_limit}foo(pk) = :w AND name = :w AND"), EOF_AND),
        ];
        for (expr, want) in rows {
            let err = on_small_stack("deep key condition", {
                let expr = expr.clone();
                move || {
                    let maps = build_expression_maps(
                        None,
                        Some(&HashMap::from([(
                            ":w".to_owned(),
                            AttributeValue::S("w".to_owned()),
                        )])),
                    );
                    parse_key_condition_expr(&expr, &maps, &raised()).map(drop)
                }
            })
            .unwrap_err();
            let DynamoDbError::ValidationException(msg) = err else {
                panic!("{expr}: {err:?}");
            };
            assert_eq!(
                msg,
                format!("Invalid KeyConditionExpression: {want}"),
                "{expr}"
            );
        }
    }

    /// With `enforce_reserved_keywords` off, no path of a condition or a
    /// filter is refused as a reserved word, beside the depth refusal too.
    #[test]
    fn a_reserved_word_is_accepted_when_the_limit_is_off() {
        let limits = LimitsConfig {
            enforce_reserved_keywords: false,
            ..raised()
        };
        let maps = build_expression_maps(
            None,
            Some(&HashMap::from([(
                ":w".to_owned(),
                AttributeValue::S("w".to_owned()),
            )])),
        );
        let deep = "NOT ".repeat(limits.max_expression_depth + 1);
        let at_limit = "NOT ".repeat(limits.max_expression_depth);
        let rows = [
            ("name = :w".to_owned(), None),
            (
                format!("{at_limit}foo(name) = :w"),
                Some("Invalid function name; function: foo"),
            ),
            (
                "foo(a) AND name = :w".to_owned(),
                Some("Invalid function name; function: foo"),
            ),
            (
                format!("{deep}a = :w AND name = :w"),
                Some("expression nesting depth exceeded"),
            ),
        ];
        for (expr, want) in rows {
            for kind in [ExpressionKind::Condition, ExpressionKind::Filter] {
                let result = on_small_stack("deep condition", {
                    let (expr, maps, limits) = (expr.clone(), maps.clone(), limits.clone());
                    move || parse_condition_checked(&expr, &maps, &limits, true, kind).map(drop)
                });
                match (result, want) {
                    (Ok(()), None) => {}
                    (Err(DynamoDbError::ValidationException(msg)), Some(want)) => {
                        assert_eq!(msg, format!("Invalid {}: {want}", kind.as_str()), "{expr}");
                    }
                    (other, _) => panic!("{expr}: {other:?}"),
                }
            }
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

#[cfg(test)]
#[path = "expression_helpers_order_tests.rs"]
mod order_tests;

#[cfg(test)]
#[path = "expression_helpers_syntax_order_tests.rs"]
mod syntax_order_tests;
