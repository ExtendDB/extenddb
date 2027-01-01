// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DeleteItem` operation handler.

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{expression_paths, refuse_write_path_into_key};
use extenddb_core::types::{DeleteItemInput, DeleteItemOutput, ReturnValues, item_size_bytes};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::{storage_err_to_dynamo, storage_err_to_dynamo_with_ccf};
use crate::expression_helpers::{resolve_condition, single_item_write_prefix};
use crate::serialize_output;
use crate::stream_capture;
use crate::{DispatchMetrics, DispatchResult};

/// Handle a `DeleteItem` request.
///
/// Validates the input, deletes the item, and returns the old item if requested.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_delete_item(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    crate::check_single_item_table_name("DeleteItem", &body, &ctx.limits)?;
    // Aggregated, in the measured clause order (2026-08-24, us-east-1: both
    // invalid enums answer "2 validation errors detected", RCC's named clause
    // first, then ReturnValues' bare clause). A member merely disallowed for
    // DeleteItem passes here and falls through to
    // validate_put_delete_return_values.
    crate::validate_enum_fields(
        &body,
        &[
            crate::EnumField {
                json_name: "ReturnConsumedCapacity",
                valid: &["INDEXES", "TOTAL", "NONE"],
                clause: crate::EnumClause::Named("returnConsumedCapacity"),
            },
            crate::EnumField {
                json_name: "ReturnValues",
                valid: crate::RETURN_VALUES_MEMBERS,
                clause: crate::EnumClause::Bare(crate::RETURN_VALUES_BARE_CLAUSE),
            },
        ],
    )?;
    crate::validate_put_delete_return_values(&body)?;
    let null_name_values = crate::expression_helpers::null_names::null_name_values(&body);
    let input: DeleteItemInput = crate::read_single_item_write(body, &["Key"])?;

    extenddb_core::validation::validate_table_name(&input.table_name, &ctx.limits)?;
    // A number the service cannot read in the key comes next, ahead of the
    // parameter checks, the condition, the table lookup and the key schema
    // checks (measured 2026-10-27).
    extenddb_core::validation::number::operations::delete_item_key(&input)?;

    // An attribute name over the size limit that arrives through the
    // condition's ExpressionAttributeNames is input validation, reported
    // ahead of the table lookup and the condition.
    extenddb_core::validation::validate_expression_attribute_name_sizes(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
        extenddb_core::validation::AttributeNameRequestForm::SingleItem,
    )?;

    // Validate expressions/`Expected` before the existence check,
    // so a missing table returns ValidationException, not ResourceNotFoundException.
    // Key validation stays after existence (it needs the table's key schema).
    let has_condition = input.condition_expression.is_some();
    let has_expected = input.expected.as_ref().is_some_and(|m| !m.is_empty());
    let has_cond_op = input.conditional_operator.is_some();
    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("Expected", has_expected),
            ("ConditionalOperator", has_cond_op),
        ],
        &[("ConditionExpression", has_condition)],
    )?;
    // A value of 33 wrappers or more and the numbers in
    // ExpressionAttributeValues follow the mixed-parameter check and precede
    // the other expression checks (measured 2026-10-27 and 2026-12-14). A
    // value of 32 wrappers is checked after a condition path into a key
    // attribute.
    // A null name's keys come ahead of the values (see
    // `refuse_deferred_name_keys`).
    crate::expression_helpers::null_names::refuse_null_name_faults(
        input.expression_attribute_names.as_ref(),
        has_condition,
        null_name_values.as_ref(),
    )?;
    extenddb_core::validation::number::operations::delete_item_values(&input)?;
    // Values over the size limit come next (measured 2026-12-13).
    extenddb_core::expression::check_expression_values_size(
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
    )
    .map_err(single_item_write_prefix)?;
    // The single-item write APIs name no expression in the values message and
    // wrap every expression-stage error in `1 validation error detected: `.
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        has_condition,
        input.expression_attribute_values.as_ref(),
        has_condition,
        &[],
    )
    .map_err(single_item_write_prefix)?;

    // ConditionalOperator requires an Expected with two or more conditions.
    // `read_single_item_write` made this check for a value outside [AND, OR].
    extenddb_core::validation::validate_conditional_operator_usage(
        has_cond_op,
        input
            .expected
            .as_ref()
            .map_or(0, std::collections::HashMap::len),
    )
    .map_err(single_item_write_prefix)?;
    // A null name comes after the parameter and value checks (see
    // `refuse_deferred_names`).
    extenddb_core::serde_helpers::refuse_deferred_names(input.expression_attribute_names.as_ref())?;

    let (condition, maps) = resolve_condition(
        input.condition_expression.as_deref(),
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        input.expected.as_ref(),
        input.conditional_operator,
        &ctx.limits,
    )
    .map_err(single_item_write_prefix)?;

    if input.expected.is_none()
        || input
            .expected
            .as_ref()
            .is_some_and(std::collections::HashMap::is_empty)
    {
        let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
        // The condition's references, functions, and operand types were
        // checked by `resolve_condition`; the unused check follows them and
        // runs ahead of the table lookup, as on the service.
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &[],
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
        )
        .map_err(single_item_write_prefix)?;
    }

    let key_info = ctx
        .table_key_info(&input.table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    extenddb_core::validation::validate_delete_item(
        &input,
        &ctx.limits,
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )?;
    // An `Expected` map over the item size limit follows the key checks.
    crate::expected::validate_expected_size(input.expected.as_ref(), &ctx.limits)?;
    // A condition path into a key attribute comes after the key checks
    // (measured 2026-12-12) and before a value of 32 wrappers (measured
    // 2026-12-14).
    if let Some(ref condition) = condition {
        refuse_write_path_into_key(expression_paths(condition), &maps, &key_info)?;
    }
    // The nesting-depth limit applies to every ExpressionAttributeValue on the
    // single-item write paths, condition-only placeholders included: measured
    // 2026-08-24 (us-east-1), a 32-level value referenced solely by a
    // ConditionExpression is rejected on PutItem, DeleteItem, and UpdateItem
    // alike, while 31 levels is accepted. TransactWriteItems deliberately does
    // NOT get this check: the same 32-level condition-only value is accepted
    // inside a transaction on every sub-op shape (also measured).
    extenddb_core::validation::number::operations::single_write_values_nesting(
        input
            .expression_attribute_values
            .iter()
            .flat_map(std::collections::HashMap::values),
    )?;

    let return_old = input.return_values == ReturnValues::AllOld;

    let view_type = stream_capture::stream_view_type(&key_info);
    let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
        view_type: vt,
        user_identity: None,
        region: ctx.region.clone(),
    });
    // Storage returns the deleted item on every delete, whatever the request
    // asks to have returned: the units of the delete come from its size, and
    // INDEXES uses it to find the indexes the delete propagated to. The answer
    // carries it only under `ALL_OLD`.
    let old_item = ctx
        .storage
        .delete_item(
            &key_info,
            &input.key,
            true,
            condition.as_ref(),
            &maps,
            stream.as_ref(),
        )
        .await
        .map_err(|e| {
            storage_err_to_dynamo_with_ccf(e, input.return_values_on_condition_check_failure)
        })?;

    // Stream records are now captured atomically within the storage transaction.

    // Capacity metering: WCU based on the deleted item's size, with or
    // without `ReturnConsumedCapacity`. A delete of a key that holds no item
    // costs 1 unit (measured 2026-12-18 with keys of 11 and 1,511 characters).
    let wcu = capacity_helpers::write_capacity_units(old_item.as_ref().map_or(0, item_size_bytes));

    // Consumed capacity — INDEXES mode uses the deleted (old) item to determine
    // which indexes the delete propagated to. Index metadata comes from the
    // (cached) `TableKeyInfo`; the catalog is read only for the phase of a
    // vector index. If nothing was deleted, only base-table capacity is
    // reported.
    let allocating = crate::index_helpers::allocating_vector_indexes(
        ctx,
        &key_info,
        input.return_consumed_capacity,
    )
    .await;
    let consumed_capacity = match old_item.as_ref() {
        Some(cc_item) => capacity_helpers::write_capacity_indexed(
            input.return_consumed_capacity,
            &input.table_name,
            wcu,
            Some(cc_item),
            None,
            false,
            &key_info,
            &allocating,
        ),
        None => {
            capacity_helpers::write_capacity(input.return_consumed_capacity, &input.table_name, wcu)
        }
    };

    let output = DeleteItemOutput {
        attributes: if return_old { old_item } else { None },
        consumed_capacity,
        item_collection_metrics: capacity_helpers::item_metrics(
            input.return_item_collection_metrics,
            &key_info.key_schema,
            &input.key,
            key_info.has_lsi,
        ),
    };
    let body = serialize_output(&output)?;
    Ok(DispatchResult {
        body,
        metrics: DispatchMetrics {
            write_capacity_units: wcu,
            ..Default::default()
        },
    })
}

#[cfg(test)]
#[path = "delete_item_units_tests.rs"]
mod units_tests;
