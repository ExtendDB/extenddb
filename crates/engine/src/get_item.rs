// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `GetItem` operation handler.
//!
//! REQ-DATA-002: `GetItem` with `ConsistentRead`.

use std::collections::HashMap;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::Projection;
use extenddb_core::types::GetItemInput;
use extenddb_core::types::GetItemOutput;
use extenddb_core::types::item_size_bytes;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

/// Handle a `GetItem` request.
///
/// Validates the input, reads the item by primary key, and returns it.
/// A nonexistent item returns an empty response (HTTP 200), not an error.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_get_item(
    mut body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    // An empty ExpressionAttributeNames map waits for the name check below,
    // as DynamoDB answers the name first (Dec 2026). A refusal ahead of the
    // name check keeps the map's refusal in front of it, as on main.
    let names = crate::attributes_to_get::check_raw(&body, &ctx.limits);
    let dropped_map = crate::attributes_to_get::defer_empty_names_map(&mut body, names.is_err());
    let input: GetItemInput = serde_json::from_value(body).map_err(crate::deserialize_error)?;

    // A number the service cannot read in the key is reported ahead of the
    // projection checks, the table lookup and the key schema checks
    // (measured 2026-10-27).
    extenddb_core::validation::number::operations::get_item(&input).map_err(|error| {
        crate::attributes_to_get::refusal_ahead_of::<GetItemInput>(dropped_map.as_ref(), error)
    })?;

    // An empty, oversized or repeated AttributesToGet name is refused after
    // the key number check and ahead of the ExpressionAttributeNames usage
    // check, the ProjectionExpression mix and, for a repeated name, the table
    // lookup (DynamoDB, Dec 2026; the table lookup row is in issue #1852).
    // The walk is `attributes_to_get::check_names`. No answer of DynamoDB is
    // on record for an empty or oversized name beside a missing table.
    names?;

    // Validate the projection (and EAN usage) before the existence
    // check, so a missing table returns ValidationException, not
    // ResourceNotFoundException. Key validation stays after existence.

    // Reject ExpressionAttributeNames supplied with no ProjectionExpression
    // (legacy AttributesToGet does not count as an expression).
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        input
            .projection_expression
            .as_ref()
            .is_some_and(|s| !s.is_empty()),
        None,
        true,
        &[],
    )?;

    // M4: Mutual exclusivity — real DynamoDB rejects both at once.
    if input.projection_expression.is_some()
        && input
            .attributes_to_get
            .as_ref()
            .is_some_and(|a| !a.is_empty())
    {
        return Err(DynamoDbError::ValidationException(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"
                .to_owned(),
        ));
    }

    // M2: Use name placeholders to avoid reserved-word collisions when
    // desugaring legacy AttributesToGet into a ProjectionExpression.
    let (effective_projection, extra_proj_names) = if input.projection_expression.is_some() {
        (input.projection_expression.clone(), HashMap::new())
    } else if let Some(attrs) = &input.attributes_to_get {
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

    let effective_proj_names = if extra_proj_names.is_empty() {
        input.expression_attribute_names.clone()
    } else {
        let mut merged = input.expression_attribute_names.clone().unwrap_or_default();
        merged.extend(extra_proj_names);
        Some(merged)
    };

    // Parse and validate the projection once, before existence and before the
    // item fetch, so validation runs whether or not the table or item exists.
    let projection = match effective_projection {
        Some(ref proj_str) => {
            let parsed = crate::expression_helpers::parse_projection_expr(proj_str, &ctx.limits)?;
            // Compile once: resolves #names and rejects overlapping paths.
            // DynamoDB checks overlap before the unused-name check, so this
            // runs first. Overlap rejection is scoped to a user-supplied
            // expression.
            let maps = build_expression_maps(effective_proj_names.as_ref(), None);
            let compiled =
                Projection::compile(&parsed, &maps, input.projection_expression.is_some())?;
            // Then reject ExpressionAttributeNames entries the projection never
            // references. Scoped to a user-supplied ProjectionExpression.
            if input.projection_expression.is_some() {
                crate::read_helpers::validate_projection_unused_names(
                    input.expression_attribute_names.as_ref(),
                    &parsed,
                )?;
            }
            Some(compiled)
        }
        None => None,
    };

    let key_info = ctx
        .table_key_info(&input.table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    extenddb_core::validation::validate_get_item(
        &input,
        &ctx.limits,
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )?;

    let item = ctx
        .storage
        .get_item(&key_info, &input.key)
        .await
        .map_err(storage_err_to_dynamo)?;

    // Capacity metering: full item size pre-projection, rounded up to 4 KB.
    let pre_projection_bytes = item.as_ref().map_or(0, item_size_bytes);
    let strongly_consistent = input.consistent_read == Some(true);
    let rcu = capacity_helpers::read_capacity_units(pre_projection_bytes, strongly_consistent);

    let item = match (projection, item) {
        (Some(projection), Some(fetched)) => Some(projection.apply(&fetched)),
        (_, item) => item,
    };

    let output = GetItemOutput {
        item,
        consumed_capacity: capacity_helpers::read_capacity(
            input.return_consumed_capacity,
            &input.table_name,
            rcu,
        ),
    };
    let body = serialize_output(&output)?;
    Ok(DispatchResult {
        body,
        metrics: DispatchMetrics {
            read_capacity_units: rcu,
            returned_item_count: u64::from(output.item.is_some()),
            returned_bytes: pre_projection_bytes as u64,
            ..Default::default()
        },
    })
}
