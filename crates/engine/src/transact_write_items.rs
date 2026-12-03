// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TransactWriteItems` operation handler.

use std::collections::{HashMap, HashSet};

use serde_json::Value;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::{build_expression_maps, parse_optional_condition};
use crate::request_limits;
use crate::serialize_output;
use crate::stream_capture;
use crate::transact_write_helpers::{
    IDEMPOTENT_MISMATCH_MESSAGE, PreparedOp, compute_fingerprint, validate_client_request_token,
    validate_no_key_updates,
};
use crate::{DispatchMetrics, DispatchResult};
use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    CancellationReason, Item, TransactWriteItem, TransactWriteItemsInput, TransactWriteItemsOutput,
};
use extenddb_core::validation::{
    AttributeNameRequestForm, validate_attribute_name_sizes,
    validate_attribute_values_nesting_depth, validate_expression_attribute_name_sizes,
    validate_item_nesting_depth, validate_item_size, validate_key_not_empty,
};

/// Handle a `TransactWriteItems` request.
///
/// Executes up to 100 write operations atomically. All operations succeed
/// or all are rolled back. Supports `Put`, `Delete`, `Update`, and `ConditionCheck`.
///
/// # Errors
///
/// Returns `TransactionCanceledException` if any condition fails.
/// Returns `ValidationException` for input validation failures.
/// Returns `IdempotentParameterMismatchException` for token conflicts.
pub async fn handle_transact_write_items(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    let input: TransactWriteItemsInput =
        serde_json::from_value(body.clone()).map_err(crate::deserialize_error)?;

    // Compute fingerprint keyed by the client request token for collision
    // resistance. Must happen after parsing so the token is available. The
    // two Return fields are part of the fingerprint: the service refuses a
    // replay that changes either of them.
    let fingerprint = input
        .client_request_token
        .as_deref()
        .map(|t| {
            compute_fingerprint(
                &body,
                t,
                input.return_consumed_capacity,
                input.return_item_collection_metrics,
            )
        })
        .unwrap_or_default();

    // At least one and at most 100 items. The server runs the same check
    // before authorization.
    request_limits::check_transact_count(input.transact_items.len(), "TransactWriteItem")?;

    // Validate each item has exactly one operation
    for (i, twi) in input.transact_items.iter().enumerate() {
        let count = [
            twi.condition_check.is_some(),
            twi.put.is_some(),
            twi.delete.is_some(),
            twi.update.is_some(),
        ]
        .iter()
        .filter(|&&b| b)
        .count();
        if count != 1 {
            return Err(DynamoDbError::ValidationException(format!(
                "TransactItems[{i}] must contain exactly one of ConditionCheck, Put, Delete, or Update"
            )));
        }
    }

    // The client request token's length is checked after the item count,
    // the one-operation check above and the enum members read during
    // deserialization, and ahead of each item's own checks (measured
    // 2026-10-27: a 37-character token is reported ahead of a missing table,
    // a condition syntax error and a malformed key number; measured
    // 2026-11-11: ahead of an attribute name over the size limit and a
    // number the service cannot read). DynamoDB checks it ahead of all three,
    // and lists it with a count fault in one message (measured 2026-11-24).
    if let Some(ref token) = input.client_request_token {
        validate_client_request_token(token)?;
    }

    // Attribute names over the size limit are request-shape validation of
    // each member, run for every member in request order before any member's
    // table lookup: a request whose first member names a missing table
    // answers with a later member's name refusal.
    for twi in &input.transact_items {
        validate_member_attribute_name_sizes(twi, &ctx.limits)?;
    }

    // Resolve table key info, validate inputs, parse expressions, and check
    // for duplicate targets — all in a single pass to avoid redundant
    // `table_key_info` lookups.
    let mut prepared: Vec<PreparedOp> = Vec::with_capacity(input.transact_items.len());
    let mut seen_targets: HashSet<String> = HashSet::with_capacity(input.transact_items.len());
    for twi in &input.transact_items {
        // Each action's numbers are checked before the action is prepared, so
        // a Put item is not sized while it holds a number the service cannot
        // read: sizing one builds a string as long as the exponent and ends
        // the process. Within an action the service answers the number ahead
        // of a missing table, a condition or update syntax error, an unused
        // value, an empty key, a key update and an item over the size limit
        // (6 of 6 sends each, measured 2026-11-12); beside a value nested too
        // deep it answered either (2 and 4 of 6). Across actions an earlier
        // action's fault still comes first: the service agrees for a condition
        // syntax error and an unused value, and answers the later number for a
        // missing table (6 of 6), as the base does too.
        extenddb_core::validation::number::operations::transact_write_item(twi)?;
        let op = prepare_write_op(twi, ctx).await?;
        let target_key = op.canonical_target();
        if !seen_targets.insert(target_key) {
            return Err(DynamoDbError::ValidationException(
                "Transaction request cannot include multiple operations on one item".to_owned(),
            ));
        }
        prepared.push(op);
    }

    // Validate total transaction size <= 4MB
    let total_size: usize = prepared
        .iter()
        .map(super::transact_write_helpers::PreparedOp::item_size)
        .sum();
    if total_size > 4 * 1024 * 1024 {
        return Err(DynamoDbError::ValidationException(
            "Transaction item size has exceeded the 4 MB limit".to_owned(),
        ));
    }

    // Reject oversized primary keys as a per-item cancellation, matching real
    // DynamoDB: an oversized hash/range key in any sub-op returns
    // TransactionCanceledException with a ValidationError cancellation reason
    // for the offending item (an EMPTY key value, by contrast, is a top-level
    // ValidationException and is handled in prepare_write_op).
    {
        let mut reasons: Vec<extenddb_core::types::CancellationReason> =
            Vec::with_capacity(prepared.len());
        let mut any_oversized = false;
        for op in &prepared {
            match op.oversized_key_reason(&ctx.limits) {
                Some(reason) => {
                    any_oversized = true;
                    reasons.push(reason);
                }
                None => reasons.push(extenddb_core::types::CancellationReason::none()),
            }
        }
        if any_oversized {
            return Err(storage_err_to_dynamo(
                extenddb_storage::error::StorageError::TransactionCanceled(reasons),
            ));
        }
    }

    // Build storage operations
    // Vector-valued and search-schema validation failures surface as per-item
    // cancellation reasons rather than a top-level ValidationException.
    if let Some(reasons) = collect_vector_cancellation_reasons(&prepared) {
        let codes: Vec<String> = reasons.iter().map(|r| r.code.clone()).collect();
        return Err(DynamoDbError::TransactionCanceledException {
            message: format!(
                "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
                codes.join(", ")
            ),
            cancellation_reasons: reasons,
        });
    }

    let ops: Vec<extenddb_storage::TransactWriteOp<'_>> =
        prepared.iter().map(|p| p.to_storage_op()).collect();

    // Idempotency token validation (REQ-TRANSACT-003).
    // The token is passed to the storage layer and checked atomically within
    // the write transaction, guaranteeing that token storage and data writes
    // commit together.
    let token = input
        .client_request_token
        .as_deref()
        .map(super::transact_write_helpers::stored_token);
    let idempotency = token.as_deref().map(|t| extenddb_storage::IdempotencyKey {
        account_id: ctx.account_id.as_ref(),
        token: t,
        fingerprint: fingerprint.as_str(),
    });

    let images = match ctx.storage.transact_write_items(&ops, idempotency).await {
        Ok(images) => images,
        Err(extenddb_storage::error::StorageError::IdempotentReplay) => {
            // A same-token replay re-reads the stored result rather than
            // writing, and its capacity says so: a transactional READ
            // recomputed against each item's size (2 x ceil(size/4KB)), not
            // the stored write magnitude relabelled. Measured: a ~1.5KB put
            // reports 4 WCU on the first call and 2 RCU on the replay, which
            // only agree below 1KB.
            let consumed_capacity = match input.return_consumed_capacity {
                extenddb_core::types::ReturnConsumedCapacity::None => None,
                rcc => {
                    let indexes = rcc == extenddb_core::types::ReturnConsumedCapacity::Indexes;
                    let mut per_table_rcu: HashMap<String, f64> = HashMap::new();
                    for op in &prepared {
                        let rcu =
                            capacity_helpers::read_capacity_units(op.write_bytes(), true) * 2.0;
                        *per_table_rcu.entry(op.table_name().to_owned()).or_default() += rcu;
                    }
                    Some(
                        per_table_rcu
                            .iter()
                            .map(|(t, cu)| {
                                extenddb_core::types::ConsumedCapacity::transact_replay_read(
                                    t, *cu, indexes,
                                )
                            })
                            .collect(),
                    )
                }
            };
            let output = TransactWriteItemsOutput {
                consumed_capacity,
                item_collection_metrics: None,
            };
            return Ok(DispatchResult::body_only(serialize_output(&output)?));
        }
        Err(extenddb_storage::error::StorageError::IdempotentMismatch) => {
            return Err(DynamoDbError::IdempotentParameterMismatchException(
                IDEMPOTENT_MISMATCH_MESSAGE.to_owned(),
            ));
        }
        Err(e) => return Err(storage_err_to_dynamo(e)),
    };

    // The PostgreSQL, SQLite and MongoDB backends write stream records inside
    // the storage transaction that writes the items. The Cassandra backend
    // writes each record in a batch that runs after its item's write, so a
    // failure there leaves the item without its record.

    // Per-item WCU: round each item individually, then sum (M-1).
    let mut per_table_wcu: HashMap<String, f64> = HashMap::new();
    let wcu: f64 = prepared
        .iter()
        .map(|op| {
            let item_wcu = capacity_helpers::write_capacity_units(op.write_bytes()) * 2.0; // transactions cost 2x
            *per_table_wcu.entry(op.table_name().to_owned()).or_default() += item_wcu;
            item_wcu
        })
        .sum();

    // Each member's index writes are rated as a single-item write rates them,
    // from the member's old and new image, and added to the table's units.
    let mut per_table_indexes: HashMap<
        &str,
        (capacity_helpers::IndexUnits, capacity_helpers::IndexUnits),
    > = HashMap::new();
    if input.return_consumed_capacity != extenddb_core::types::ReturnConsumedCapacity::None {
        for (op, (old, new)) in prepared.iter().zip(&images) {
            let (g, l) = capacity_helpers::index_write_units(
                old.as_ref(),
                new.as_ref(),
                false,
                op.key_info(),
            );
            let (tg, tl) = per_table_indexes.entry(op.table_name()).or_default();
            for (name, cu) in g {
                *tg.entry(name).or_default() += cu;
            }
            for (name, cu) in l {
                *tl.entry(name).or_default() += cu;
            }
        }
    }
    let consumed_capacity = capacity_helpers::transact_write_capacity(
        input.return_consumed_capacity,
        per_table_wcu.iter().map(|(t, cu)| {
            let (g, l) = per_table_indexes.remove(t.as_str()).unwrap_or_default();
            (t.as_str(), *cu, g, l)
        }),
    );

    // Collect ItemCollectionMetrics per table for write operations.
    let mut all_icm: HashMap<String, Vec<extenddb_core::types::ItemCollectionMetrics>> =
        HashMap::new();
    for p in &prepared {
        if let Some(m) = p.item_collection_metric(input.return_item_collection_metrics) {
            all_icm
                .entry(p.table_name().to_owned())
                .or_default()
                .push(m);
        }
    }

    let output = TransactWriteItemsOutput {
        consumed_capacity,
        item_collection_metrics: if all_icm.is_empty() {
            None
        } else {
            Some(all_icm)
        },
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

/// Validate the vector-valued and search-schema attributes of each prepared
/// write operation. Returns per-item cancellation reasons when any operation
/// fails, or `None` when all pass.
fn collect_vector_cancellation_reasons(prepared: &[PreparedOp]) -> Option<Vec<CancellationReason>> {
    let mut reasons = Vec::with_capacity(prepared.len());
    let mut any_error = false;
    for op in prepared {
        let result = match op {
            PreparedOp::Put { key_info, item, .. } => {
                extenddb_core::validation::validate_vector_write(
                    item,
                    &key_info.vector_indexes,
                    &key_info.attribute_definitions,
                )
            }
            PreparedOp::Update {
                key_info,
                actions,
                maps,
                ..
            } => {
                let assigned = assigned_vector_attributes(actions, maps);
                extenddb_core::validation::validate_vector_write(
                    &assigned,
                    &key_info.vector_indexes,
                    &key_info.attribute_definitions,
                )
            }
            _ => Ok(()),
        };
        match result {
            Ok(()) => reasons.push(CancellationReason::none()),
            Err(DynamoDbError::ValidationException(message)) => {
                any_error = true;
                reasons.push(CancellationReason::validation_error(message));
            }
            Err(other) => {
                any_error = true;
                reasons.push(CancellationReason::validation_error(other.to_string()));
            }
        }
    }
    any_error.then_some(reasons)
}

/// Collect direct `SET attr = :value` assignments into a partial item for
/// vector validation.
///
/// This covers the bare-placeholder form ONLY, and deliberately so: it exists
/// to produce the correct per-item `CancellationReason` vector for the common
/// case, which the storage layer cannot reproduce because it aborts at the
/// first failing operation. It is NOT the authoritative vector check and must
/// never be treated as one. Any RHS that is not a bare placeholder
/// (`list_append`, `if_not_exists`, an attribute copy, or a form added later)
/// is invisible here and is caught instead by
/// `expression::apply_update_validated` on the evaluated image inside the
/// transaction, which every backend applies.
fn assigned_vector_attributes(actions: &[UpdateAction], maps: &ExpressionMaps) -> Item {
    let mut assigned = Item::new();
    for action in actions {
        if let UpdateAction::Set {
            path,
            value: Expr::Placeholder(placeholder),
        } = action
            && path.len() == 1
            && let PathElement::Attribute(name) = &path[0]
        {
            let resolved = name
                .strip_prefix('#')
                .and_then(|reference| maps.names.get(reference).map(String::as_str))
                .unwrap_or(name.as_str());
            if let Some(value) = maps.values.get(placeholder) {
                assigned.insert(resolved.to_owned(), value.clone());
            }
        }
    }
    assigned
}

/// Check the attribute names one `TransactWriteItems` member carries: the
/// member's expression maps (any member type), then a `Put` member's item
/// names and map keys. An over-limit name fails the whole request with a
/// top-level ValidationException and no cancellation reasons.
///
/// Order, measured on the service (2026-10-21) with over-limit names in two
/// places at once: a `Put` with a long `#n` and a long key in `:c` reports
/// `:c` (values before names, as the `Update` member does), and a `Put` with a
/// long item name and a long `#n` reports `#n` (expression maps before the
/// item). A standalone `PutItem` with a long item name and a long `#n`
/// reports the item, so that handler keeps the opposite order.
fn validate_member_attribute_name_sizes(
    twi: &TransactWriteItem,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let form = AttributeNameRequestForm::TransactionMember;
    let (names, values) = if let Some(put) = &twi.put {
        (
            put.expression_attribute_names.as_ref(),
            put.expression_attribute_values.as_ref(),
        )
    } else if let Some(del) = &twi.delete {
        (
            del.expression_attribute_names.as_ref(),
            del.expression_attribute_values.as_ref(),
        )
    } else if let Some(upd) = &twi.update {
        (
            upd.expression_attribute_names.as_ref(),
            upd.expression_attribute_values.as_ref(),
        )
    } else if let Some(cc) = &twi.condition_check {
        (
            cc.expression_attribute_names.as_ref(),
            cc.expression_attribute_values.as_ref(),
        )
    } else {
        return Ok(());
    };
    validate_expression_attribute_name_sizes(names, values, limits, form)?;
    if let Some(put) = &twi.put {
        validate_attribute_name_sizes(&put.item, limits, form)?;
    }
    Ok(())
}

/// Parse and validate a single `TransactWriteItem`, returning a `PreparedOp`.
async fn prepare_write_op(
    twi: &TransactWriteItem,
    ctx: &OperationContext,
) -> Result<PreparedOp, DynamoDbError> {
    if let Some(put) = &twi.put {
        let key_info = ctx
            .table_key_info_uncached(&put.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        validate_item_nesting_depth(&put.item)?;
        validate_item_size(&put.item, ctx.limits.max_item_size_bytes)?;
        validate_key_not_empty(&put.item, &key_info.key_schema)?;
        let maps = build_expression_maps(
            put.expression_attribute_names.as_ref(),
            put.expression_attribute_values.as_ref(),
        );
        let condition = parse_optional_condition(put.condition_expression.as_deref(), &ctx.limits)?;
        if let Some(ref expr) = condition {
            extenddb_core::expression::validate_ordering_operand_types(expr, &maps).map_err(
                |e| {
                    crate::expression_helpers::prefix_expression_error(
                        e,
                        extenddb_core::expression::ExpressionKind::Condition,
                    )
                },
            )?;
        }
        // Transactions accept names/values with no expression (unlike single-item
        // APIs); only check for unused refs when a condition is present.
        if condition.is_some() {
            let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
            extenddb_core::expression::validate_unused_attributes(
                &maps.names,
                &maps.values,
                &exprs,
                &[],
                &HashSet::new(),
                &HashSet::new(),
            )?;
        }
        let stream =
            stream_capture::stream_view_type(&key_info).map(|vt| extenddb_storage::StreamCapture {
                view_type: vt,
                user_identity: None,
                region: ctx.region.clone(),
            });
        return Ok(PreparedOp::Put {
            key_info,
            item: put.item.clone(),
            condition,
            maps,
            return_values_on_ccf: put.return_values_on_condition_check_failure,
            stream,
        });
    }

    if let Some(del) = &twi.delete {
        let key_info = ctx
            .table_key_info_uncached(&del.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        // Empty or oversize key values are up-front input validation in
        // DynamoDB (a top-level ValidationException), unlike a key type
        // mismatch which surfaces as a per-item cancellation reason.
        validate_key_not_empty(&del.key, &key_info.key_schema)?;
        let maps = build_expression_maps(
            del.expression_attribute_names.as_ref(),
            del.expression_attribute_values.as_ref(),
        );
        let condition = parse_optional_condition(del.condition_expression.as_deref(), &ctx.limits)?;
        if let Some(ref expr) = condition {
            extenddb_core::expression::validate_ordering_operand_types(expr, &maps).map_err(
                |e| {
                    crate::expression_helpers::prefix_expression_error(
                        e,
                        extenddb_core::expression::ExpressionKind::Condition,
                    )
                },
            )?;
        }
        if condition.is_some() {
            let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
            extenddb_core::expression::validate_unused_attributes(
                &maps.names,
                &maps.values,
                &exprs,
                &[],
                &HashSet::new(),
                &HashSet::new(),
            )?;
        }
        let stream =
            stream_capture::stream_view_type(&key_info).map(|vt| extenddb_storage::StreamCapture {
                view_type: vt,
                user_identity: None,
                region: ctx.region.clone(),
            });
        return Ok(PreparedOp::Delete {
            key_info,
            key: del.key.clone(),
            condition,
            maps,
            return_values_on_ccf: del.return_values_on_condition_check_failure,
            stream,
        });
    }

    if let Some(upd) = &twi.update {
        let key_info = ctx
            .table_key_info_uncached(&upd.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        // Empty or oversize key values are up-front input validation in
        // DynamoDB (a top-level ValidationException), unlike a key type
        // mismatch which surfaces as a per-item cancellation reason.
        validate_key_not_empty(&upd.key, &key_info.key_schema)?;
        let maps = build_expression_maps(
            upd.expression_attribute_names.as_ref(),
            upd.expression_attribute_values.as_ref(),
        );
        let actions =
            crate::expression_helpers::parse_update_expr(&upd.update_expression, &ctx.limits)?;
        validate_no_key_updates(&actions, &key_info, &maps)?;

        // Validate nesting depth of EAV values that get stored via SET actions.
        {
            let mut placeholders: Vec<String> = Vec::new();
            for action in &actions {
                if let extenddb_core::expression::UpdateAction::Set { value, .. } = action {
                    extenddb_core::expression::collect_value_placeholders(value, &mut placeholders);
                }
            }
            let stored: Vec<&extenddb_core::types::AttributeValue> = placeholders
                .iter()
                .filter_map(|name| maps.values.get(name))
                .collect();
            validate_attribute_values_nesting_depth(stored)?;
        }
        let condition = parse_optional_condition(upd.condition_expression.as_deref(), &ctx.limits)?;
        if let Some(ref expr) = condition {
            extenddb_core::expression::validate_ordering_operand_types(expr, &maps).map_err(
                |e| {
                    crate::expression_helpers::prefix_expression_error(
                        e,
                        extenddb_core::expression::ExpressionKind::Condition,
                    )
                },
            )?;
        }
        {
            let exprs: Vec<&extenddb_core::expression::Expr> = condition.iter().collect();
            extenddb_core::expression::validate_unused_attributes(
                &maps.names,
                &maps.values,
                &exprs,
                &actions.iter().collect::<Vec<_>>(),
                &HashSet::new(),
                &HashSet::new(),
            )?;
        }
        let stream =
            stream_capture::stream_view_type(&key_info).map(|vt| extenddb_storage::StreamCapture {
                view_type: vt,
                user_identity: None,
                region: ctx.region.clone(),
            });
        return Ok(PreparedOp::Update {
            key_info,
            key: upd.key.clone(),
            actions,
            condition,
            maps,
            return_values_on_ccf: upd.return_values_on_condition_check_failure,
            stream,
        });
    }

    if let Some(cc) = &twi.condition_check {
        let key_info = ctx
            .table_key_info_uncached(&cc.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        // Empty or oversize key values are up-front input validation in
        // DynamoDB (a top-level ValidationException), unlike a key type
        // mismatch which surfaces as a per-item cancellation reason.
        validate_key_not_empty(&cc.key, &key_info.key_schema)?;
        let maps = build_expression_maps(
            cc.expression_attribute_names.as_ref(),
            cc.expression_attribute_values.as_ref(),
        );
        let condition =
            crate::expression_helpers::parse_condition_expr(&cc.condition_expression, &ctx.limits)?;
        extenddb_core::expression::validate_ordering_operand_types(&condition, &maps).map_err(
            |e| {
                crate::expression_helpers::prefix_expression_error(
                    e,
                    extenddb_core::expression::ExpressionKind::Condition,
                )
            },
        )?;
        {
            let exprs: Vec<&extenddb_core::expression::Expr> = vec![&condition];
            extenddb_core::expression::validate_unused_attributes(
                &maps.names,
                &maps.values,
                &exprs,
                &[],
                &HashSet::new(),
                &HashSet::new(),
            )?;
        }
        return Ok(PreparedOp::ConditionCheck {
            key_info,
            key: cc.key.clone(),
            condition,
            maps,
            return_values_on_ccf: cc.return_values_on_condition_check_failure,
        });
    }

    // Should be unreachable due to earlier validation
    Err(DynamoDbError::ValidationException(
        "TransactWriteItem must contain exactly one operation".to_owned(),
    ))
}
