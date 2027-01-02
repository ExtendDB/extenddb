// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Scan` expression checks, which the service makes ahead of the
//! `Select` enum and the table lookup.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Expr, ExpressionKind, ExpressionMaps, PathElement, Projection};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::ScanInput;

use crate::expression_helpers::build_expression_maps;
use crate::legacy_filter::desugar_filter;

/// What [`check_expressions`] builds, for the read.
pub(crate) struct ScanExpressions {
    pub maps: ExpressionMaps,
    pub filter: Option<Expr>,
    pub filter_maps: Option<ExpressionMaps>,
    pub projection: Option<(Vec<Vec<PathElement>>, Option<String>)>,
    pub effective_projection_str: Option<String>,
    pub extra_proj_names: HashMap<String, String>,
    pub compiled_projection: Option<Projection>,
}

/// The values size, empty filter, parameter usage, `ConditionalOperator`,
/// filter, operator count, projection and unused name and value checks, in
/// the service's order. The handler runs them after the request-time checks;
/// for an invalid `Select`, `scan_request` runs them first, as the service
/// reports their faults ahead of the `Select` enum.
pub(crate) fn check_expressions(
    input: &ScanInput,
    limits: &LimitsConfig,
) -> Result<ScanExpressions, DynamoDbError> {
    let has_cond_op = input.conditional_operator.is_some();

    // Values over the size limit come next, ahead of an empty
    // FilterExpression (measured 2026-12-15).
    extenddb_core::expression::check_expression_values_size(
        input.expression_attribute_values.as_ref(),
        limits,
    )?;
    // An empty FilterExpression comes next (see `expression_helpers::empty`).
    crate::expression_helpers::empty::refuse_empty_expression(
        input.filter_expression.as_deref(),
        ExpressionKind::Filter,
    )?;

    let maps = build_expression_maps(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
    );

    let has_filter_expr = input
        .filter_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    let has_proj_expr = input
        .projection_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    // No values suffix when the request's AttributeValues parse.
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        has_proj_expr || has_filter_expr,
        input.expression_attribute_values.as_ref(),
        has_filter_expr,
        &[],
    )?;

    // ConditionalOperator requires a ScanFilter with two or more conditions.
    extenddb_core::validation::validate_conditional_operator_usage(
        has_cond_op,
        input.scan_filter.as_ref().map_or(0, HashMap::len),
    )?;

    // Parse FilterExpression or desugar legacy ScanFilter. The expression
    // form runs the service's ordered semantic walk (references, functions,
    // operand types) here, ahead of the projection, the unused check, and the
    // table lookup, so an undefined `:q` is a request error even when no row
    // would be evaluated (measured 2026-10-14 on an empty table). A legacy
    // ScanFilter skips the parser; desugar_filter checks each
    // ComparisonOperator against its value count and types with the service's
    // messages, still before any row is read.
    let (filter, filter_maps) =
        if let Some(sf) = input.scan_filter.as_ref().filter(|sf| !sf.is_empty()) {
            let cond_op = input.conditional_operator.unwrap_or_default();
            let (expr, fmaps) = desugar_filter(sf, cond_op, "scanFilter")?;
            (Some(expr), Some(fmaps))
        } else {
            match input.filter_expression.as_deref() {
                Some(expr) => (
                    Some(crate::expression_helpers::parse_condition_checked(
                        expr,
                        &maps,
                        limits,
                        true,
                        ExpressionKind::Filter,
                    )?),
                    None,
                ),
                None => (None, None),
            }
        };

    // The operator count of a FilterExpression comes after its references and
    // operand types, which `parse_condition_checked` checked above, and before
    // the projection, the unused placeholder check and the table lookup
    // (measured 2026-10-25 and 2026-11-19: the count beats an unused value, a
    // missing table and an unknown IndexName, and an undefined placeholder or
    // an operand of the wrong type beats the count). A legacy ScanFilter of
    // 160 conditions is accepted (measured 2026-10-25), so it is not counted.
    // The size of the filter with its names and values follows the count
    // (measured 2026-12-15).
    if filter_maps.is_none()
        && let Some(ref f) = filter
        && let Some(text) = input.filter_expression.as_deref()
    {
        extenddb_core::expression::validate_operator_count(
            f,
            ExpressionKind::Filter,
            limits.max_expression_operators,
        )?;
        extenddb_core::expression::check_resolved_expression_size(
            text,
            &maps,
            ExpressionKind::Filter,
            limits,
        )?;
    }

    // Parse ProjectionExpression or desugar legacy AttributesToGet
    let (effective_projection_str, extra_proj_names) = if input.projection_expression.is_some() {
        (input.projection_expression.clone(), HashMap::new())
    } else if let Some(ref attrs) = input.attributes_to_get {
        let mut names_map = HashMap::new();
        let placeholders: Vec<String> = attrs
            .iter()
            .enumerate()
            .map(|(i, attr)| {
                let placeholder = format!("#_ag{i}");
                names_map.insert(placeholder.clone(), attr.clone());
                placeholder
            })
            .collect();
        (Some(placeholders.join(", ")), names_map)
    } else {
        (None, HashMap::new())
    };

    let projection = if let Some(ref proj_str) = effective_projection_str {
        Some(crate::expression_helpers::parse_projection_expr(
            proj_str, limits,
        )?)
    } else {
        None
    };

    // Compile once: resolves #names and rejects overlapping paths. Overlap
    // rejection is scoped to a user-supplied ProjectionExpression.
    let compiled_projection = match projection {
        Some((ref paths, ref list_index)) => {
            let mut names = maps.names.clone();
            for (k, v) in &extra_proj_names {
                let stripped = k.strip_prefix('#').unwrap_or(k);
                names.insert(stripped.to_owned(), v.clone());
            }
            let proj_maps = ExpressionMaps::new(names, HashMap::new());
            Some(Projection::compile(
                paths,
                list_index.as_deref(),
                &proj_maps,
                input.projection_expression.is_some(),
            )?)
        }
        None => None,
    };

    // Validate unused expression attributes
    {
        let exprs: Vec<&extenddb_core::expression::Expr> = filter.iter().collect();
        let mut extra_names = std::collections::HashSet::new();
        if let Some((ref proj, _)) = projection {
            for path in proj {
                for el in path {
                    if let extenddb_core::expression::PathElement::Attribute(name) = el
                        && let Some(ref_name) = name.strip_prefix('#')
                    {
                        extra_names.insert(ref_name.to_owned());
                    }
                }
            }
        }
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &[],
            &extra_names,
            &std::collections::HashSet::new(),
        )?;
    }

    Ok(ScanExpressions {
        maps,
        filter,
        filter_maps,
        projection,
        effective_projection_str,
        extra_proj_names,
        compiled_projection,
    })
}
