// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PutItem` operation handler.
//!
//! REQ-DATA-001: `PutItem` with `ReturnValues` (`NONE`, `ALL_OLD`).

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{expression_paths, refuse_write_path_into_key};
use extenddb_core::types::{PutItemInput, PutItemOutput, ReturnValues, item_size_bytes};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::{storage_err_to_dynamo, storage_err_to_dynamo_with_ccf};
use crate::expression_helpers::{resolve_condition, single_item_write_prefix};
use crate::serialize_output;
use crate::stream_capture;
use crate::{DispatchMetrics, DispatchResult};

/// Handle a `PutItem` request.
///
/// Validates the input, writes the item, and returns the old item if requested.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_put_item(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    handle_put_item_with(body, ctx, true).await
}

/// [`handle_put_item`], applying the exact vector decimal bound
/// `[-3.4028235E38, 3.4028235E38]` when `strict_vector_bound` is set (classic
/// `PutItem`), or the finite `f32` rule when unset (PartiQL `INSERT`).
pub(crate) async fn handle_put_item_with(
    body: Value,
    ctx: &OperationContext,
    strict_vector_bound: bool,
) -> Result<DispatchResult, DynamoDbError> {
    // The service reads the JSON of the whole item before it checks any value
    // for its content, so a value of the wrong JSON type, such as a set member
    // that is not a string, is a SerializationException ahead of every other
    // check: an empty value, the table name, an enum member (measured
    // 2026-12-28, us-east-1; #1104).
    // shortcut: the text is this reader's, not the service's own (#1012).
    if let Some(Value::Object(item)) = body.get("Item") {
        extenddb_core::types::read_request(|| {
            item.values()
                .filter(|value| !value.is_null())
                .try_for_each(|value| {
                    extenddb_core::serde_helpers::check_written_types(
                        value,
                        extenddb_core::types::decode_member,
                    )
                })
        })
        .map_err(crate::serialization_exception)?;
    }

    // Validate table name from raw body first (takes priority over enum errors)
    if let Some(table_name) = body.get("TableName").and_then(|v| v.as_str()) {
        extenddb_core::validation::table_name_length::validate_item_table_name(
            table_name,
            &ctx.limits,
        )?;
    } else if body.get("TableName").is_none()
        || body
            .get("TableName")
            .is_some_and(serde_json::Value::is_null)
    {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null".to_owned()
        ));
    }

    // Pre-validate enum fields (report all invalid enums together)
    // Aggregated, in the measured clause order (2026-08-24, us-east-1: three
    // invalid enums answer "3 validation errors detected" with the clauses in
    // this sequence). A ReturnValues member merely disallowed for PutItem
    // passes here and falls through to validate_put_delete_return_values.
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
            crate::EnumField {
                json_name: "ReturnItemCollectionMetrics",
                valid: crate::COLLECTION_METRICS_VALUES,
                clause: crate::EnumClause::Named("returnItemCollectionMetrics"),
            },
        ],
    )?;
    crate::validate_put_delete_return_values(&body)?;

    // The shared classifier also recognises the placeholder map errors
    // (`contains invalid key`, `contains invalid value`): a too-long
    // ExpressionAttributeNames or ExpressionAttributeValues key is a
    // ValidationException, as on every other handler (measured 2026-10-25).
    let null_name_values = crate::expression_helpers::null_names::null_name_values(&body);
    let input: PutItemInput = crate::read_single_item_write(body)?;

    // An attribute name over the size limit is input validation: the service
    // reports it ahead of the table lookup, so a request naming a missing
    // table answers with the name refusal. A name that arrives only through
    // the condition's ExpressionAttributeNames is refused the same way.
    extenddb_core::validation::validate_attribute_name_sizes(
        &input.item,
        &ctx.limits,
        extenddb_core::validation::AttributeNameRequestForm::SingleItem,
    )?;
    extenddb_core::validation::validate_expression_attribute_name_sizes(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
        extenddb_core::validation::AttributeNameRequestForm::SingleItem,
    )?;

    // A number the service cannot read or a value nested too deep in the item
    // is reported ahead of the mixed-parameter check, the expression checks,
    // the table lookup and the key schema checks (measured 2026-10-27).
    // Numbers come first, as before this check; the service's order follows
    // the request body, which `Item` does not keep. An attribute name over
    // the size limit comes before both: the service answered either fault for
    // one item holding both (measured 2026-11-11). Beside a condition fault
    // the Item's error comes first, with or without ExpressionAttributeValues
    // (measured 2026-11-12). The faults measured are a syntax error, an
    // undefined name or value, an unused value and a reserved word. They also
    // include a path of 33 elements and BETWEEN bounds out of order. This is
    // the one run of the two checks: `validate_put_item` does not repeat them.
    extenddb_core::validation::number::operations::put_item_item(&input)?;

    // Reject mixing legacy and expression parameters, then EAN/EAV supplied
    // without a referencing expression.
    let has_expression = input.condition_expression.is_some();
    let has_expected = input.expected.as_ref().is_some_and(|m| !m.is_empty());
    let has_cond_op = input.conditional_operator.is_some();
    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("Expected", has_expected),
            ("ConditionalOperator", has_cond_op),
        ],
        &[("ConditionExpression", has_expression)],
    )?;
    // A value of 33 wrappers or more and the numbers of the
    // ExpressionAttributeValues follow the mixed-parameter check and precede
    // the other expression checks and the table lookup (measured 2026-10-27
    // and 2026-12-14). A value of 32 wrappers is checked after a condition
    // path into a key attribute, below.
    // A null name's keys come ahead of the values (see
    // `refuse_deferred_name_keys`).
    crate::expression_helpers::null_names::refuse_null_name_faults(
        input.expression_attribute_names.as_ref(),
        has_expression,
        null_name_values.as_ref(),
    )?;
    extenddb_core::validation::number::operations::put_item_values(&input)?;
    // Values over the size limit come next, with or without a condition
    // (measured 2026-12-13).
    extenddb_core::expression::check_expression_values_size(
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
    )
    .map_err(single_item_write_prefix)?;
    // The single-item write APIs name no expression in the values message and
    // wrap every expression-stage error in `1 validation error detected: `.
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        has_expression,
        input.expression_attribute_values.as_ref(),
        has_expression,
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

    extenddb_core::validation::validate_table_name(&input.table_name, &ctx.limits)?;
    // A null name comes after the parameter and value checks (see
    // `refuse_deferred_names`).
    extenddb_core::serde_helpers::refuse_deferred_names(input.expression_attribute_names.as_ref())?;

    // Validate expressions/`Expected` before the existence check,
    // so a malformed request to a missing table returns ValidationException,
    // not ResourceNotFoundException. Key/item-content checks stay after.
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

    extenddb_core::validation::validate_put_item(
        &input,
        &ctx.limits,
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )?;
    // An `Expected` map over the item size limit follows the key checks.
    crate::expected::validate_expected_size(input.expected.as_ref(), &ctx.limits)?;

    // A condition path into a key attribute comes after the vector and
    // search schema checks and the item's index key checks, which the storage
    // layer runs, and before a value of 32 wrappers in the
    // ExpressionAttributeValues (measured 2026-12-12, 2026-12-13 and
    // 2026-12-14).
    if let Some(ref condition) = condition
        && let Err(refusal) =
            refuse_write_path_into_key(expression_paths(condition), &maps, &key_info)
    {
        extenddb_core::validation::validate_vector_write(
            &input.item,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )?;
        extenddb_core::validation::validate_index_keys(
            &input.item,
            &extenddb_core::validation::index_key_refs(&key_info),
            &key_info.attribute_definitions,
        )?;
        return Err(refusal);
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

    if strict_vector_bound {
        extenddb_core::validation::validate_vector_write_strict(
            &input.item,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )?;
    } else {
        extenddb_core::validation::validate_vector_write(
            &input.item,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )?;
    }

    let return_old = input.return_values == ReturnValues::AllOld;
    let capacity_requested =
        input.return_consumed_capacity != extenddb_core::types::ReturnConsumedCapacity::None;
    let needs_index_capacity = capacity_requested
        && (!key_info.global_secondary_indexes.is_empty()
            || !key_info.local_secondary_indexes.is_empty()
            || !key_info.vector_indexes.is_empty());

    // Preserve the new item only when per-index accounting needs to compare it
    // with the replaced item after storage takes ownership.
    let new_item_for_capacity = needs_index_capacity.then(|| input.item.clone());
    let new_item_bytes = item_size_bytes(&input.item);

    // Extract item collection metrics before item is moved into storage.
    let icm = capacity_helpers::item_metrics(
        input.return_item_collection_metrics,
        &key_info.key_schema,
        &input.item,
        key_info.has_lsi,
    );

    // Check if streams are enabled (need old item for stream record).
    let view_type = stream_capture::stream_view_type(&key_info);

    let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
        view_type: vt,
        user_identity: None,
        region: ctx.region.clone(),
    });
    // Capacity uses the larger old/new base item and must include index entries
    // deleted by an overwrite, so request the old item whenever capacity is
    // requested. Indexed writes already read it inside the storage transaction.
    let need_old_for_stream = stream.is_some();
    let need_old_for_capacity = capacity_requested;

    let old_item = ctx
        .storage
        .put_item(
            &key_info,
            input.item,
            return_old || need_old_for_stream || need_old_for_capacity,
            condition.as_ref(),
            &maps,
            stream.as_ref(),
        )
        .await
        .map_err(|e| {
            storage_err_to_dynamo_with_ccf(e, input.return_values_on_condition_check_failure)
        })?;

    // Stream records are now captured atomically within the storage transaction.

    let old_item_bytes = old_item.as_ref().map_or(0, item_size_bytes);
    let wcu = capacity_helpers::write_capacity_units(new_item_bytes.max(old_item_bytes));
    let allocating = crate::index_helpers::allocating_vector_indexes(
        ctx,
        &key_info,
        input.return_consumed_capacity,
    )
    .await;
    let consumed_capacity = match new_item_for_capacity.as_ref() {
        Some(new_item) => capacity_helpers::write_capacity_indexed(
            input.return_consumed_capacity,
            &input.table_name,
            wcu,
            old_item.as_ref(),
            Some(new_item),
            // An overwrite whose projected index entry is unchanged charges
            // no index write: an identical PutItem overwrite reports the
            // table arm alone (measured 2026-08-24, us-east-1 and eu-west-2;
            // an earlier measurement had put replacements charging the index
            // regardless, which is no longer what the service does).
            false,
            &key_info,
            &allocating,
        ),
        None => {
            capacity_helpers::write_capacity(input.return_consumed_capacity, &input.table_name, wcu)
        }
    };

    let output = PutItemOutput {
        attributes: if return_old { old_item } else { None },
        consumed_capacity,
        item_collection_metrics: icm,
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

#[cfg(all(test, feature = "partiql"))]
#[path = "put_item_type_tests.rs"]
mod put_item_type_tests;
