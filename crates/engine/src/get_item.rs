// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `GetItem` operation handler.
//!
//! REQ-DATA-002: `GetItem` with `ConsistentRead`.

use std::collections::HashMap;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::Projection;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::GetItemInput;
use extenddb_core::types::GetItemOutput;
use extenddb_core::types::item_size_bytes;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

/// A `GetItem` request whose checks that read no table passed, as
/// [`check_get_item_request`] returns it, with its compiled projection. The
/// server checks a `GetItem` this way before the IAM decision and hands the
/// result to [`handle_checked_get_item`], so the checks run once per request.
pub struct CheckedGetItem {
    input: GetItemInput,
    projection: Option<Projection>,
}

/// Check a `GetItem` body as far as the checks read no table.
///
/// The service makes these checks before the policy decision. The comment on
/// #1191 records that, under a Deny of `dynamodb:GetItem`, it answers a name
/// key that is not `#` and a name with the `ValidationException` (us-east-1,
/// 2026-11-21). The other checks follow the same rule: each reads only the
/// body, and each was measured on 2026-12-10 with the owner's session against
/// a table ARN in another account, which the service refuses with
/// `AccessDeniedException` for a body without a fault and answers with the
/// fault otherwise.
///
/// # Errors
///
/// The `SerializationException` or `ValidationException` of the first fault.
pub fn check_get_item_request(
    body: Value,
    limits: &LimitsConfig,
) -> Result<CheckedGetItem, DynamoDbError> {
    let input: GetItemInput = serde_json::from_value(body).map_err(crate::deserialize_error)?;
    let projection = checked_projection(&input, limits)?;
    Ok(CheckedGetItem { input, projection })
}

/// [`check_get_item_request`] for a body the deserializer reads; `Ok(None)`
/// for a body with a member it refuses for its JSON type, or without a `Key`
/// (see `wrong_type_members`). The server made no check of a `GetItem` body
/// before the IAM decision before #1191, so such a body is checked by the
/// handler after the decision, as it was.
///
/// # Errors
///
/// The `SerializationException` or `ValidationException` of the first fault.
pub fn check_get_item_request_if_read(
    body: &Value,
    limits: &LimitsConfig,
) -> Result<Option<CheckedGetItem>, DynamoDbError> {
    use serde::Deserialize;
    match GetItemInput::deserialize(body) {
        Ok(input) => {
            let projection = checked_projection(&input, limits)?;
            Ok(Some(CheckedGetItem { input, projection }))
        }
        Err(err) => {
            let stand_in = [("Key", Value::Object(serde_json::Map::new()))];
            if crate::wrong_type::wrong_type_members::<GetItemInput>(body, &stand_in).is_empty() {
                Err(crate::deserialize_error(err))
            } else {
                Ok(None)
            }
        }
    }
}

/// The checks of a `GetItem` request that read no table, in the service's
/// order, and the compiled projection.
fn checked_projection(
    input: &GetItemInput,
    limits: &LimitsConfig,
) -> Result<Option<Projection>, DynamoDbError> {
    // A number the service cannot read in the key is reported ahead of the
    // projection checks, the table lookup and the key schema checks
    // (measured 2026-10-27).
    extenddb_core::validation::number::operations::get_item(input)?;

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

    // M4: Mutual exclusivity: real DynamoDB rejects both at once.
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
    Ok(match effective_projection {
        Some(ref proj_str) => {
            let parsed = crate::expression_helpers::parse_projection_expr(proj_str, limits)?;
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
    })
}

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
    handle_checked_get_item(check_get_item_request(body, &ctx.limits)?, ctx).await
}

/// Handle a `GetItem` request that [`check_get_item_request`] checked.
///
/// # Errors
///
/// Returns `DynamoDbError` for the key checks, missing tables, or storage
/// errors.
pub async fn handle_checked_get_item(
    checked: CheckedGetItem,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    let CheckedGetItem { input, projection } = checked;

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
