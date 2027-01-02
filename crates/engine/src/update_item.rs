// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateItem` operation handler.
//!
//! REQ-DATA-003: `UpdateItem` with SET and REMOVE actions.
//! REQ-DATA-004: `ReturnValues` (`NONE`, `ALL_OLD`, `UPDATED_OLD`, `ALL_NEW`, `UPDATED_NEW`).

use std::collections::HashMap;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    ExpressionKind, ExpressionMaps, PathElement, UpdateAction, expression_paths,
    refuse_operand_path_into_index_key, refuse_write_path_into_key, update_operand_paths,
    update_paths,
};
use extenddb_core::types::{
    AttributeValue, Item, ReturnValues, TableKeyInfo, UpdateItemInput, UpdateItemOutput,
    item_size_bytes,
};

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::{storage_err_to_dynamo, storage_err_to_dynamo_with_ccf};
use crate::expression_helpers::{resolve_condition, single_item_write_prefix};
use crate::serialize_output;
use crate::stream_capture;
use crate::{DispatchMetrics, DispatchResult};

/// Handle an `UpdateItem` request.
///
/// Validates the input, applies the update expression, and returns the
/// appropriate item snapshot based on `ReturnValues`.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_update_item(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    handle_update_item_with(body, ctx, false, true).await
}

/// [`handle_update_item`], sizing the update by its finished item alone when
/// `finished_item_sizing` is set, as the service sizes a PartiQL `UPDATE`
/// (see `validate_update_item_size`), and applying the exact vector decimal
/// bound `[-3.4028235E38, 3.4028235E38]` when `strict_vector_bound` is set
/// (classic `UpdateItem` whole-attribute `SET emb = ...`).
pub(crate) async fn handle_update_item_with(
    body: Value,
    ctx: &OperationContext,
    finished_item_sizing: bool,
    strict_vector_bound: bool,
) -> Result<DispatchResult, DynamoDbError> {
    crate::check_single_item_table_name("UpdateItem", &body, &ctx.limits)?;
    // Sequential rather than aggregated, deliberately: UpdateItem stops at the
    // FIRST invalid enum and reports one error, where PutItem and DeleteItem
    // aggregate all of theirs. Measured 2026-08-24 (us-east-1): ReturnValues
    // and ReturnConsumedCapacity both invalid answers "1 validation error
    // detected: " followed by ReturnValues' bare clause alone.
    crate::validate_enum_fields(
        &body,
        &[crate::EnumField {
            json_name: "ReturnValues",
            valid: crate::RETURN_VALUES_MEMBERS,
            clause: crate::EnumClause::Bare(crate::RETURN_VALUES_BARE_CLAUSE),
        }],
    )?;
    crate::validate_enum_fields(
        &body,
        &[crate::EnumField {
            json_name: "ReturnConsumedCapacity",
            valid: &["INDEXES", "TOTAL", "NONE"],
            clause: crate::EnumClause::Named("returnConsumedCapacity"),
        }],
    )?;
    let input: UpdateItemInput = crate::read_single_item_write(body, &["Key", "AttributeUpdates"])?;

    extenddb_core::validation::validate_table_name(&input.table_name, &ctx.limits)?;
    // A number the service cannot read in the key comes next, then an empty
    // attribute name and a value nested past the limit in the key, ahead of
    // the parameter and expression checks, the table lookup and the key
    // schema checks (measured 2026-10-27 and 2026-12-18).
    // A key attribute name over the size limit comes first, at any depth
    // of its value (measured 2026-12-31, us-east-1, each request twice on
    // an existing and a missing table, beside a value of 0, 32 or 33 maps).
    extenddb_core::validation::validate_attribute_name_sizes(
        &input.key,
        &ctx.limits,
        extenddb_core::validation::AttributeNameRequestForm::SingleItem,
    )?;
    extenddb_core::validation::number::operations::update_item_key(&input)?;

    // An attribute name over the size limit is input validation: it is
    // reported ahead of the table lookup, the expressions, the condition and
    // the index-key checks, whichever map the name arrives through.
    extenddb_core::validation::validate_expression_attribute_name_sizes(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
        extenddb_core::validation::AttributeNameRequestForm::SingleItem,
    )?;
    if let Some(updates) = &input.attribute_updates {
        extenddb_core::validation::validate_attribute_updates_name_sizes(updates, &ctx.limits)?;
    }

    // Validate Update/Condition expressions (and AttributeUpdates
    // desugaring) and the AttributeUpdates value nesting before the existence
    // check; the no-key-update checks stay after (post-existence on Amazon
    // DynamoDB).

    let has_update_expr = input
        .update_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    let has_condition = input.condition_expression.is_some();
    let has_expected = input.expected.as_ref().is_some_and(|m| !m.is_empty());
    let has_cond_op = input.conditional_operator.is_some();

    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("AttributeUpdates", input.attribute_updates.is_some()),
            ("Expected", has_expected),
            ("ConditionalOperator", has_cond_op),
        ],
        &[
            ("UpdateExpression", input.update_expression.is_some()),
            ("ConditionExpression", has_condition),
        ],
    )?;

    // A value of 33 wrappers or more, then the numbers of
    // ExpressionAttributeValues, nested ones included, come ahead of an empty
    // ConditionExpression (measured 2026-12-09), the parameter usage checks,
    // the expressions, the undefined and unused names and values, and the
    // table lookup (measured 2026-11-23 on a table that does not exist, and
    // 2026-12-14 for the nesting).
    extenddb_core::validation::number::operations::update_item_values(&input)?;

    // Values over the size limit come next, ahead of an empty
    // ConditionExpression (measured 2026-12-13).
    extenddb_core::expression::check_expression_values_size(
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
    )
    .map_err(single_item_write_prefix)?;

    // An empty ConditionExpression comes next, with the single-item prefix.
    // PutItem and DeleteItem leave it to `resolve_condition`.
    crate::expression_helpers::empty::refuse_empty_expression(
        input.condition_expression.as_deref(),
        ExpressionKind::Condition,
    )
    .map_err(single_item_write_prefix)?;
    let has_expr = has_update_expr || has_condition;
    // The single-item write APIs name no expression in the values message and
    // wrap every expression-stage error in `1 validation error detected: `.
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        has_expr,
        input.expression_attribute_values.as_ref(),
        has_expr,
        &[],
    )
    .map_err(single_item_write_prefix)?;

    // Desugar legacy AttributeUpdates into UpdateExpression if present. An
    // AttributeUpdates value of 33 wrappers or more comes after the usage
    // checks and an Action outside its value set, and ahead of the action's
    // type check; one of 32 comes after that check. Both come ahead of the
    // table lookup (measured 2026-12-18). A PUT or ADD with no Value comes
    // after the type check (measured 2026-12-30).
    let (effective_update_expr, extra_expr_values, extra_expr_names) =
        if let Some(attr_updates) = &input.attribute_updates {
            crate::attribute_updates::validate_actions(attr_updates)?;
            extenddb_core::validation::number::operations::attribute_updates_wrappers(&input)?;
            crate::attribute_updates::validate_action_value_types(attr_updates)?;
            extenddb_core::validation::number::operations::attribute_updates_nesting(&input)?;
            desugar_attribute_updates(attr_updates)?
        } else {
            (
                input.update_expression.clone(),
                HashMap::new(),
                HashMap::new(),
            )
        };

    // Merge extra expression values from desugaring with any existing ones.
    let effective_expr_values = if extra_expr_values.is_empty() {
        input.expression_attribute_values.clone()
    } else {
        let mut merged = input
            .expression_attribute_values
            .clone()
            .unwrap_or_default();
        merged.extend(extra_expr_values);
        Some(merged)
    };

    // Merge extra expression attribute names from desugaring with any existing ones.
    let effective_expr_names = if extra_expr_names.is_empty() {
        input.expression_attribute_names.clone()
    } else {
        let mut merged = input.expression_attribute_names.clone().unwrap_or_default();
        merged.extend(extra_expr_names);
        Some(merged)
    };

    // ConditionalOperator requires an Expected with two or more conditions.
    // `read_single_item_write` made this check for a value outside [AND, OR].
    extenddb_core::validation::validate_conditional_operator_usage(
        has_cond_op,
        input.expected.as_ref().map_or(0, HashMap::len),
    )
    .map_err(single_item_write_prefix)?;

    // An `AttributeUpdates` value nested past the limit comes ahead of an
    // `Expected` field fault and of the table lookup (measured 2026-12-31: a
    // PUT of 33 or 62 maps beside `{"Exists": true}` gets the nesting text on
    // a table that does not exist). The `Key` depth of #2499 stays after.
    if let Some(updates) = &input.attribute_updates {
        extenddb_core::validation::number::operations::single_write_values_nesting(
            updates.values().filter_map(|u| u.value.as_ref()),
        )?;
    }

    // Amazon DynamoDB checks the whole ConditionExpression (syntax, then
    // references, functions, and operand types) before it looks at the
    // UpdateExpression: a request with a defect in each reports the
    // condition's (measured 2026-10-14). `resolve_condition` runs that pass.
    let (condition, mut maps) = resolve_condition(
        input.condition_expression.as_deref(),
        effective_expr_names.as_ref(),
        effective_expr_values.as_ref(),
        input.expected.as_ref(),
        input.conditional_operator,
        &ctx.limits,
    )
    .map_err(single_item_write_prefix)?;
    maps.finished_item_sizing = finished_item_sizing;

    // No UpdateExpression and no AttributeUpdates: no-op upsert.
    // Some("") still errors via parse_update_expr_checked. The checked parse
    // runs the service's ordered walk over the parsed actions (function
    // names, operand counts and types, undefined references, repeated
    // sections) and then the overlap and conflict path rule, all ahead of the table
    // lookup.
    let actions = if let Some(update_expr) = effective_update_expr.as_deref() {
        // `finished_item_sizing` is set for a PartiQL `UPDATE` alone.
        crate::expression_helpers::parse_update_expr_checked(
            update_expr,
            &maps,
            &ctx.limits,
            finished_item_sizing,
        )
        .map_err(single_item_write_prefix)?
    } else {
        Vec::new()
    };
    let action_refs: Vec<&UpdateAction> = actions.iter().collect();

    if input.expected.is_none()
        || input
            .expected
            .as_ref()
            .is_some_and(std::collections::HashMap::is_empty)
    {
        let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &action_refs,
            &std::collections::HashSet::new(),
            &std::collections::HashSet::new(),
        )
        .map_err(single_item_write_prefix)?;
    }

    let key_info = ctx
        .table_key_info(&input.table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    extenddb_core::validation::validate_update_item(
        &input,
        &ctx.limits,
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )?;
    // An `Expected` map over the item size limit follows the key checks.
    crate::expected::validate_expected_size(input.expected.as_ref(), &ctx.limits)?;
    // A map or list value over the item size limit follows the key checks and
    // comes ahead of every condition result (measured 2026-12-24).
    extenddb_core::expression::check_expression_value_item_sizes(
        input.expression_attribute_values.iter().flatten(),
        &ctx.limits,
    )?;

    // Most vector and search-schema validation happens in storage via
    // `expression::apply_update_validated` once the actions are evaluated
    // against the pre-update image, so expression forms like `list_append`,
    // `if_not_exists`, and attribute copies cannot bypass it. Below, classic
    // `UpdateItem` additionally enforces DynamoDB's exact decimal bound
    // (`[-3.4028235E38, 3.4028235E38]`) ahead of storage for whole-attribute
    // bare-placeholder `SET attr = :v` assignments (the only `UpdateItem`
    // shape where the service applies the decimal bound rather than the
    // lenient finite-`f32` rule).

    // Validate that no update action targets a key attribute (REQ-DATA-003)
    validate_no_key_updates(&actions, &key_info, &maps)?;

    // For classic `UpdateItem`, validate whole-attribute bare-placeholder
    // `SET <vector attr> = :v` assignments strictly (including DynamoDB's
    // `[-3.4028235E38, 3.4028235E38]` decimal bound) ahead of index-key,
    // key-path, 32-level nesting, and condition checks, matching DynamoDB.
    if strict_vector_bound && !key_info.vector_indexes.is_empty() {
        let assigned = crate::transact_write_items::assigned_vector_attributes(&actions, &maps);
        extenddb_core::validation::validate_vector_write_strict(
            &assigned,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )?;
    }

    // A literal operand assigned to a secondary-index key must carry the key's
    // declared type, and so must a list_append or arithmetic value, whose type
    // the statement fixes whatever its operands read. DynamoDB checks this on
    // the statement itself, ahead of the condition and ahead of applying any
    // action, so it is reported even when the condition would fail or another
    // action could not be applied. A value written from an attribute reference
    // or from if_not_exists is checked by the storage layer
    // on the written item instead.
    extenddb_core::validation::validate_index_key_literal_operands(
        &actions,
        &extenddb_core::validation::index_key_refs(&key_info),
        &key_info.attribute_definitions,
        &maps,
    )?;

    // A path into a key attribute in the condition, then in the update, then
    // in a function or arithmetic operand of the update (measured 2026-12-12:
    // `SET note = pk.leaf` with the condition `lsi1sk.leaf = :v` names
    // lsi1sk; 2026-12-13: `SET note = if_not_exists(pk.leaf, :v), lsi1sk.x =
    // :v` names lsi1sk). A vector or search schema fault of a value that the
    // update assigns comes first (measured 2026-12-13).
    let path_refusal = condition
        .iter()
        .try_for_each(|c| refuse_write_path_into_key(expression_paths(c), &maps, &key_info))
        .and_then(|()| refuse_write_path_into_key(update_paths(&actions), &maps, &key_info))
        .and_then(|()| {
            refuse_operand_path_into_index_key(update_operand_paths(&actions), &maps, &key_info)
        });
    if let Err(refusal) = path_refusal {
        if !strict_vector_bound && !key_info.vector_indexes.is_empty() {
            extenddb_core::validation::validate_vector_write(
                &crate::transact_write_items::assigned_vector_attributes(&actions, &maps),
                &key_info.vector_indexes,
                &key_info.attribute_definitions,
            )?;
        }
        return Err(refusal);
    }

    // A value of 32 wrappers that a SET names is refused with a shorter text
    // than a value of 33 wrappers or more gets ahead of the table lookup
    // (`update_item_values`), as the service refuses one that a SET stores.
    // The service serves an `if_not_exists` operand that the item does not
    // take, which this check refuses (#813). A value of 32 wrappers that only
    // the condition reads is served (measured 2026-12-19). Beside a path into
    // a key attribute, a value of 32 wrappers answers the path (measured
    // 2026-12-14).
    if crate::transact_write_helpers::set_values_past_the_item_limit(&actions, &maps) {
        return Err(DynamoDbError::ValidationException(
            crate::transact_write_helpers::STORED_VALUE_NESTING_MESSAGE.to_owned(),
        ));
    }

    let return_old = matches!(
        input.return_values,
        ReturnValues::AllOld | ReturnValues::UpdatedOld
    );

    let view_type = stream_capture::stream_view_type(&key_info);
    let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
        view_type: vt,
        user_identity: None,
        region: ctx.region.clone(),
    });
    let need_old_for_stream = stream.is_some();
    // The server charges a write to each global secondary index the write
    // touched, which the old item decides as much as the new one.
    let need_old_for_capacity = input.return_consumed_capacity
        != extenddb_core::types::ReturnConsumedCapacity::None
        || !key_info.global_secondary_indexes.is_empty();

    let (old_item, new_item) = ctx
        .storage
        .update_item(
            &key_info,
            &input.key,
            &actions,
            return_old || need_old_for_stream || need_old_for_capacity,
            true, // always fetch new item for WCU calculation
            condition.as_ref(),
            &maps,
            stream.as_ref(),
        )
        .await
        .map_err(|e| {
            storage_err_to_dynamo_with_ccf(e, input.return_values_on_condition_check_failure)
        })?;

    // Stream records are now captured atomically within the storage transaction.

    // Capacity metering: WCU based on the larger of old/new item size.
    let old_bytes = old_item.as_ref().map_or(0, item_size_bytes);
    let new_bytes = new_item.as_ref().map_or(0, item_size_bytes);
    let wcu = capacity_helpers::write_capacity_units(old_bytes.max(new_bytes));

    // Index capacity follows the old-to-new transition, so removing a sparse
    // index key charges the deleted projection and changing an index key charges
    // both the old deletion and new insertion. Metadata comes from cached
    // `TableKeyInfo`; the catalog is read only for the phase of a vector index.
    let allocating = crate::index_helpers::allocating_vector_indexes(
        ctx,
        &key_info,
        input.return_consumed_capacity,
    )
    .await;
    let consumed_capacity = capacity_helpers::write_capacity_indexed(
        input.return_consumed_capacity,
        &input.table_name,
        wcu,
        old_item.as_ref(),
        new_item.as_ref(),
        false,
        &key_info,
        &allocating,
    );
    let index_write_units =
        capacity_helpers::index_write_units(old_item.as_ref(), new_item.as_ref(), false, &key_info)
            .0;

    // Select the appropriate return value.
    // UPDATED_OLD and UPDATED_NEW return only the attributes that were
    // targeted by the update expression (top-level attribute of each action path).
    let attributes = match input.return_values {
        ReturnValues::None => None,
        ReturnValues::AllOld => old_item,
        ReturnValues::AllNew => new_item,
        ReturnValues::UpdatedOld => old_item
            .map(|item| filter_to_updated_attrs(&item, &actions, &maps))
            .filter(|item| !item.is_empty()),
        ReturnValues::UpdatedNew => new_item
            .map(|item| filter_to_updated_attrs(&item, &actions, &maps))
            .filter(|item| !item.is_empty()),
    };

    let output = UpdateItemOutput {
        attributes,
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
            index_write_units,
            ..Default::default()
        },
    })
}

/// Validate that no update action targets a key attribute.
///
/// `DynamoDB` returns `ValidationException` if an `UpdateExpression` attempts
/// to SET or REMOVE a key attribute.
fn validate_no_key_updates(
    actions: &[UpdateAction],
    key_info: &TableKeyInfo,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    for action in actions {
        let path = match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path,
        };
        if let Some(PathElement::Attribute(name)) = path.first() {
            let resolved = if let Some(ref_name) = name.strip_prefix('#') {
                maps.resolve_name(ref_name)?
            } else {
                name.as_str()
            };
            for ks in &key_info.key_schema {
                if ks.attribute_name == resolved {
                    return Err(DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Cannot update attribute {}. \
                         This attribute is part of the key",
                        ks.attribute_name
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Filter an item to only the top-level attributes targeted by update actions.
///
/// `UPDATED_OLD` and `UPDATED_NEW` return only the attributes that were
/// modified by the update expression. The top-level attribute name is
/// extracted from each action's path (resolving `#name` references). The
/// elements of one list that several clauses touch come back as one list in
/// index order, as `DynamoDB` answers.
fn filter_to_updated_attrs(item: &Item, actions: &[UpdateAction], maps: &ExpressionMaps) -> Item {
    let mut result = std::collections::BTreeMap::new();
    for action in actions {
        let path = match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path,
        };
        if path.is_empty() {
            continue;
        }
        // Resolve the top-level attribute name
        let top_name = match &path[0] {
            PathElement::Attribute(name) => {
                let resolved = name
                    .strip_prefix('#')
                    .and_then(|r| maps.names.get(r).map(String::as_str))
                    .unwrap_or(name.as_str());
                resolved.to_owned()
            }
            _ => continue,
        };

        // Top-level path (len == 1): return the whole attribute
        if path.len() == 1 {
            if let Some(val) = item.get(&top_name) {
                result.insert(top_name, Touched::Value(val.clone()));
            }
            continue;
        }

        // Nested path: extract only the leaf value and wrap in path structure
        let Some(top_val) = item.get(&top_name) else {
            continue;
        };
        if let Some(leaf) = resolve_path_value(top_val, &path[1..], maps) {
            result
                .entry(top_name)
                .or_insert_with(Touched::empty)
                .insert(&path[1..], leaf, maps);
        }
    }
    result
        .into_iter()
        .map(|(k, v)| (k, v.into_value()))
        .collect()
}

#[path = "update_item_touched.rs"]
mod touched;
use touched::Touched;

/// Resolve a value at a nested path within an `AttributeValue`.
fn resolve_path_value(
    val: &AttributeValue,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Option<AttributeValue> {
    if path.is_empty() {
        return Some(val.clone());
    }
    match (&path[0], val) {
        (PathElement::Attribute(name), AttributeValue::M(map)) => {
            let resolved = name
                .strip_prefix('#')
                .and_then(|r| maps.names.get(r).map(String::as_str))
                .unwrap_or(name.as_str());
            map.get(resolved)
                .and_then(|v| resolve_path_value(v, &path[1..], maps))
        }
        (PathElement::Index(idx), AttributeValue::L(list)) => list
            .get(*idx)
            .and_then(|v| resolve_path_value(v, &path[1..], maps)),
        _ => None,
    }
}

/// Desugared legacy `AttributeUpdates`: (expression, values, names).
type DesugarResult = (
    Option<String>,
    HashMap<String, AttributeValue>,
    HashMap<String, String>,
);

/// Desugar legacy `AttributeUpdates` into an `UpdateExpression` string and
/// corresponding `ExpressionAttributeValues` and `ExpressionAttributeNames`.
///
/// The legacy API uses `AttributeValueUpdate` objects with `Action` (PUT, DELETE, ADD)
/// and an optional `Value`. This converts them to the modern expression syntax:
/// - `PUT` → `SET #attr = :val`
/// - `DELETE` with value (set type) → `DELETE #attr :val`
/// - `DELETE` without value → `REMOVE #attr`
/// - `ADD` → `ADD #attr :val`
fn desugar_attribute_updates(
    updates: &HashMap<String, extenddb_core::types::AttributeValueUpdate>,
) -> Result<DesugarResult, DynamoDbError> {
    if updates.is_empty() {
        return Ok((None, HashMap::new(), HashMap::new()));
    }

    let mut set_clauses = Vec::new();
    let mut remove_clauses = Vec::new();
    let mut add_clauses = Vec::new();
    let mut delete_clauses = Vec::new();
    let mut expr_values = HashMap::new();
    let mut expr_names = HashMap::new();

    for (idx, (attr_name, update)) in updates.iter().enumerate() {
        let action = update.action.to_uppercase();
        let val_placeholder = format!(":_au{idx}");
        // Use name placeholders to avoid reserved-word collisions.
        let name_placeholder = format!("#_an{idx}");
        expr_names.insert(name_placeholder.clone(), attr_name.clone());

        match action.as_str() {
            "PUT" => {
                let value = update.value.clone().ok_or_else(|| {
                    DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Value must be specified for PUT action on attribute {attr_name}"
                    ))
                })?;
                set_clauses.push(format!("{name_placeholder} = {val_placeholder}"));
                expr_values.insert(val_placeholder, value);
            }
            "DELETE" => {
                if let Some(value) = &update.value {
                    // DELETE with value removes elements from a set.
                    delete_clauses.push(format!("{name_placeholder} {val_placeholder}"));
                    expr_values.insert(val_placeholder, value.clone());
                } else {
                    // DELETE without value removes the attribute entirely.
                    remove_clauses.push(name_placeholder);
                }
            }
            "ADD" => {
                let value = update.value.clone().ok_or_else(|| {
                    DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Value must be specified for ADD action on attribute {attr_name}"
                    ))
                })?;
                add_clauses.push(format!("{name_placeholder} {val_placeholder}"));
                expr_values.insert(val_placeholder, value);
            }
            other => return Err(crate::attribute_updates::action_refusal(attr_name, other)),
        }
    }

    let mut parts = Vec::new();
    if !set_clauses.is_empty() {
        parts.push(format!("SET {}", set_clauses.join(", ")));
    }
    if !remove_clauses.is_empty() {
        parts.push(format!("REMOVE {}", remove_clauses.join(", ")));
    }
    if !add_clauses.is_empty() {
        parts.push(format!("ADD {}", add_clauses.join(", ")));
    }
    if !delete_clauses.is_empty() {
        parts.push(format!("DELETE {}", delete_clauses.join(", ")));
    }

    let expr = parts.join(" ");
    Ok((Some(expr), expr_values, expr_names))
}
