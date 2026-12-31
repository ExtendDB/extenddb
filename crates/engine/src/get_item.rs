// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `GetItem` operation handler.
//!
//! REQ-DATA-002: `GetItem` with `ConsistentRead`.

use std::collections::HashMap;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Projection, deep_path_roots, refuse_read_path_into_key};
use extenddb_core::types::GetItemInput;
use extenddb_core::types::GetItemOutput;
use extenddb_core::types::item_size_bytes;
use extenddb_storage::ReadOptions;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::request_limits;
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
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    // See core's table_name_length for this order. A table name of a bad
    // length comes ahead of a value fault of the read, a number the service
    // cannot read and every projection fault (measured 2026-12-24). An ARN is
    // checked after the lookup.
    let check_name = |name: &str| {
        if name.starts_with("arn:") {
            return Ok(());
        }
        extenddb_core::validation::table_name_length::validate_item_table_name(name, &ctx.limits)
    };
    let raw_name = body
        .get("TableName")
        .and_then(Value::as_str)
        .map(str::to_owned);
    // An empty `AttributesToGet`, and a name that is empty or over 1024
    // characters, are refused ahead of every other fault of the body but a
    // `SerializationException`, in a message that lists them together
    // (measured 2026-12-30).
    let empty_attributes = body
        .get("AttributesToGet")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    let member_refusal = |name: Option<&str>, quoted: bool| {
        let clauses =
            request_limits::get_item_member_clauses(name, empty_attributes, quoted, &ctx.limits);
        (!clauses.is_empty()).then(|| request_limits::validation_refusal(clauses))
    };
    let input: GetItemInput = crate::read_body(body).map_err(|e| {
        let fault = crate::deserialize_error(e);
        let quoted = request_limits::is_type_descriptor_fault(&fault);
        let listed = matches!(&fault, DynamoDbError::ValidationException(msg)
            if !crate::is_fault_list(msg));
        match member_refusal(raw_name.as_deref(), quoted) {
            Some(refusal) if quoted || listed => refusal,
            _ => crate::name_ahead_of_read_fault(fault, || {
                raw_name.as_deref().map_or(Ok(()), check_name)
            }),
        }
    })?;
    if let Some(refusal) = member_refusal(Some(&input.table_name), false) {
        return Err(refusal);
    }
    check_name(&input.table_name)?;

    // A number the service cannot read in the key is reported ahead of the
    // projection checks, the table lookup and the key schema checks
    // (measured 2026-10-27).
    extenddb_core::validation::number::operations::get_item(&input)?;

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
    let mut key_path_roots = Vec::new();
    let projection = match effective_projection {
        Some(ref proj_str) => {
            let (parsed, list_index) =
                crate::expression_helpers::parse_projection_expr(proj_str, &ctx.limits)?;
            // Compile once: resolves #names and rejects overlapping paths.
            // DynamoDB checks overlap before the unused-name check, so this
            // runs first. Overlap rejection is scoped to a user-supplied
            // expression.
            let maps = build_expression_maps(effective_proj_names.as_ref(), None);
            let compiled = Projection::compile(
                &parsed,
                list_index.as_deref(),
                &maps,
                input.projection_expression.is_some(),
            )?;
            // Then reject ExpressionAttributeNames entries the projection never
            // references. Scoped to a user-supplied ProjectionExpression.
            if input.projection_expression.is_some() {
                crate::read_helpers::validate_projection_unused_names(
                    input.expression_attribute_names.as_ref(),
                    &parsed,
                )?;
            }
            key_path_roots = deep_path_roots(parsed.iter().map(Vec::as_slice), &maps)?;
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
    // A projection path into a key attribute comes after the key checks
    // (measured 2026-12-12).
    refuse_read_path_into_key(&key_path_roots, &key_info, false)?;

    let strongly_consistent = input.consistent_read == Some(true);
    let item = ctx
        .storage
        .get_item(&key_info, &input.key, ReadOptions::new(strongly_consistent))
        .await
        .map_err(storage_err_to_dynamo)?;

    // Capacity metering: full item size pre-projection, rounded up to 4 KB.
    let pre_projection_bytes = item.as_ref().map_or(0, item_size_bytes);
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

#[cfg(all(test, feature = "partiql"))]
#[path = "table_name_length_tests.rs"]
mod table_name_length_tests;
