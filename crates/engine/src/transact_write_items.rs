// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TransactWriteItems` operation handler.

use std::collections::{HashMap, HashSet};

use serde_json::Value;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::per_table_capacity::PerTableCapacity;
use crate::request_limits;
use crate::serialize_output;
use crate::stream_capture;
use crate::transact_write_helpers::{
    IDEMPOTENT_MISMATCH_MESSAGE, PreparedOp, compute_fingerprint, key_pass_failure,
    stored_value_nesting_reasons, validate_client_request_token, validate_value_map_nesting,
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
    validate_expression_attribute_name_sizes, validate_item_nesting_depth, validate_item_size,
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
    crate::transact_write_members::check_transact_write_members(&body, &ctx.limits)?;
    handle_compared_transact_write_items(body, None, ctx, true).await
}

/// [`handle_transact_write_items`] with the `ClientRequestToken` compared by
/// `compared` when it is given: a body whose `TransactItems` are the members
/// in the form a token retry is compared in. An `ExecuteTransaction` write
/// passes the members in the form the service compares its statements in
/// (see `partiql::write::compared_member`).
///
/// Classic writes check the exact decimal vector bound. PartiQL checks for
/// finite `f32` components, with or without a request token. A false
/// `strict_vector_bound` also marks a PartiQL write, whose `Update` members
/// are sized on the finished item and not by their statement.
///
/// # Errors
///
/// The errors of [`handle_transact_write_items`].
pub(crate) async fn handle_compared_transact_write_items(
    body: Value,
    compared: Option<Value>,
    ctx: &OperationContext,
    strict_vector_bound: bool,
) -> Result<DispatchResult, DynamoDbError> {
    let input: TransactWriteItemsInput =
        crate::read_body(body.clone()).map_err(crate::deserialize_error)?;

    // At least one and at most 100 items. The server runs the same check
    // before authorization.
    request_limits::check_transact_count(input.transact_items.len())?;

    // The client request token's length is checked ahead of the table names,
    // the one-operation check and each item's own checks (measured
    // 2026-10-27: a 37-character token is reported ahead of a missing table,
    // a condition syntax error and a malformed key number; measured
    // 2026-11-11: ahead of an attribute name over the size limit and a
    // number the service cannot read; measured 2026-12-03: ahead of a table
    // name of 2 characters and an action with two members). A classic
    // request had it checked already, with the count and the names the
    // service lists beside it (see `transact_write_members`); an
    // `ExecuteTransaction` write is checked here.
    if let Some(ref token) = input.client_request_token {
        validate_client_request_token(token)?;
    }

    // A table name of a bad length comes ahead of an action with two members,
    // an attribute name over the size limit and an `ExpressionAttributeNames`
    // value over it (measured 2026-12-03). The same call refuses an action
    // with no operation, after a name over 1024 characters and ahead of the
    // other name faults (measured 2026-12-07).
    extenddb_core::validation::table_name_length::validate_transact_write_names(
        &input.transact_items,
        &ctx.limits,
    )?;

    // An action with two or more operations.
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
        if count > 1 {
            return Err(DynamoDbError::ValidationException(format!(
                "TransactItems[{i}] must contain exactly one of ConditionCheck, Put, Delete, or Update"
            )));
        }
    }

    // Validation runs in the order the service applies it, each phase over
    // every item before the next phase starts:
    //   1. per item, in order, with no table needed: the attribute name sizes
    //      of the item's expression maps and, for a Put, of its item, the
    //      numbers of the item's ExpressionAttributeValues (for a Put or
    //      Delete, only with a ConditionExpression) and of its key or item, a
    //      Put's item nesting, the nesting of the item's
    //      ExpressionAttributeValues (with the same exception), expression
    //      grammar, the semantic walk, the operator count of each condition,
    //      the UpdateExpression, unused names and values, the size of the
    //      condition with its names and values, then for a Put the item size
    //      (top-level ValidationException),
    //   2. table lookup (ResourceNotFoundException),
    //   3. the 4 MB request total (top-level ValidationException),
    //   4. the key pass, per item in order: a key that does not fit the
    //      schema, a key attribute named in an Update or a path into a key
    //      attribute (TransactionCanceledException with a ValidationError
    //      reason on the first offending item and None on every other;
    //      conditions are not evaluated when any item fails here), with an
    //      Update statement over the item size limit after the item's key
    //      schema fault, then an empty key value (top-level
    //      ValidationException each),
    //   5. duplicate targets (top-level ValidationException),
    //   6. a value an Update stores that is as deep as an item may not hold
    //      (ValidationError reason on that item).
    // Measured against DynamoDB; a request with two defects reports the
    // earlier phase's error whichever item carries it.
    let parsed: Vec<ParsedExpressions> = input
        .transact_items
        .iter()
        // Only an ExecuteTransaction passes `strict_vector_bound` false, and its
        // members are updates translated from PartiQL.
        .map(|twi| parse_write_expressions(twi, &ctx.limits, !strict_vector_bound))
        .collect::<Result<_, _>>()?;

    let mut prepared: Vec<PreparedOp> = Vec::with_capacity(input.transact_items.len());
    for (twi, exprs) in input.transact_items.iter().zip(parsed) {
        let mut op = prepare_write_op(twi, exprs, ctx).await?;
        // A PartiQL UPDATE member is sized by its finished item alone, as in
        // ExecuteStatement (measured 2026-12-23).
        if !strict_vector_bound && let PreparedOp::Update { maps, .. } = &mut op {
            maps.finished_item_sizing = true;
        }
        prepared.push(op);
    }

    // The 4 MB request total comes after every table is looked up and before
    // the key schema and duplicate checks (measured: eleven 390 KB items plus
    // a mistyped key, a duplicate, or a false condition all report the size).
    let total_size: usize = prepared
        .iter()
        .map(super::transact_write_helpers::PreparedOp::item_size)
        .sum();
    if total_size > 4 * 1024 * 1024 {
        return Err(DynamoDbError::ValidationException(
            "Transaction item size has exceeded the 4 MB limit".to_owned(),
        ));
    }

    // The key pass: one item after another, the first failing item decides.
    // Inside an item a key that does not fit the schema (wrong type, missing
    // or extra attribute, over the size limit) comes first, then a key
    // attribute named in an Update, both as a ValidationError reason on that
    // item and None on every other even when several fail (measured: items 1
    // and 3 mistyped report [ValidationError, None, None]); an empty key
    // value comes last and is a top-level ValidationException. Running this
    // before duplicate detection and before any condition is evaluated
    // matches the service: the other items report None, not
    // ConditionalCheckFailed.
    if let Some(reasons) = key_pass_failure(&prepared, &ctx.limits, strict_vector_bound)? {
        return Err(storage_err_to_dynamo(
            extenddb_storage::error::StorageError::TransactionCanceled(reasons),
        ));
    }

    // The fingerprint keyed by the client request token. Only a send that
    // reaches a cancellation after the key pass computes it.
    let fingerprint_of = || {
        compute_fingerprint(
            compared.as_ref().unwrap_or(&body),
            input.client_request_token.as_deref().unwrap_or_default(),
            input.return_consumed_capacity,
            input.return_item_collection_metrics,
            &ctx.limits,
        )
    };

    let mut seen_targets: HashSet<String> = HashSet::with_capacity(prepared.len());
    for op in &prepared {
        if !seen_targets.insert(op.canonical_target()) {
            return Err(DynamoDbError::ValidationException(
                "Transaction request cannot include multiple operations on one item".to_owned(),
            ));
        }
    }

    // A value an Update stores that is as deep as an item may not hold is a
    // ValidationError reason on that item (see `stored_value_nesting_reasons`).
    // The service keeps the token of this cancellation (measured 2026-12-29).
    if let Some(reasons) = stored_value_nesting_reasons(&prepared) {
        return Err(keep_token_of_cancelled(
            &*ctx.storage,
            &ctx.account_id,
            input.client_request_token.as_deref(),
            fingerprint_of,
            extenddb_storage::error::StorageError::TransactionCanceled(reasons),
        )
        .await);
    }

    // Build storage operations
    // Vector-valued and search-schema validation failures surface as per-item
    // cancellation reasons rather than a top-level ValidationException.
    if let Some(reasons) = collect_vector_cancellation_reasons(&prepared, strict_vector_bound) {
        return Err(keep_token_of_cancelled(
            &*ctx.storage,
            &ctx.account_id,
            input.client_request_token.as_deref(),
            fingerprint_of,
            extenddb_storage::error::StorageError::TransactionCanceled(reasons),
        )
        .await);
    }

    let ops: Vec<extenddb_storage::TransactWriteOp<'_>> =
        prepared.iter().map(|p| p.to_storage_op()).collect();

    // The fingerprint keyed by the client request token, computed once the
    // request passed every check, so a refused request does not compute it.
    // Nothing before this point looks up or stores the token. The two Return
    // fields are part of the fingerprint: the service refuses a replay that
    // changes either of them.
    let fingerprint = input
        .client_request_token
        .as_deref()
        .map(|_| fingerprint_of())
        .unwrap_or_default();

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

    // Built before the storage call, so that a replay answers this map too.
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

    let images = match ctx.storage.transact_write_items(&ops, idempotency).await {
        Ok(images) => images,
        Err(extenddb_storage::error::StorageError::IdempotentReplay { created_at }) => {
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
                    let mut per_table_rcu = PerTableCapacity::default();
                    for op in &prepared {
                        let rcu =
                            capacity_helpers::read_capacity_units(op.write_bytes(), true) * 2.0;
                        per_table_rcu.add(op.key_info(), rcu);
                    }
                    Some(
                        per_table_rcu
                            .ordered()
                            .into_iter()
                            .map(|(t, cu)| {
                                extenddb_core::types::ConsumedCapacity::transact_replay_read(
                                    t, cu, indexes,
                                )
                            })
                            .collect(),
                    )
                }
            };
            // The item collections of the replay's write members. A table whose
            // catalog row is newer than the token was deleted and created again
            // since the first send, and is left out: the first answer listed
            // none of its collections. A table with the same time as the token
            // is kept. The service answers the first send's collections, so a
            // table that had a local secondary index then differs (#2405).
            for p in &prepared {
                if created_after_token(p.key_info().creation_date_time, created_at) {
                    all_icm.remove(p.table_name());
                }
            }
            // When none are left, the member is left out, where the first send
            // answers `{}` (measured 2026-12-17).
            let output = TransactWriteItemsOutput {
                consumed_capacity,
                item_collection_metrics: (!all_icm.is_empty()).then_some(all_icm),
            };
            return Ok(DispatchResult::body_only(serialize_output(&output)?));
        }
        Err(extenddb_storage::error::StorageError::IdempotentMismatch) => {
            return Err(DynamoDbError::IdempotentParameterMismatchException(
                IDEMPOTENT_MISMATCH_MESSAGE.to_owned(),
            ));
        }
        Err(e) => {
            return Err(keep_token_of_cancelled(
                &*ctx.storage,
                &ctx.account_id,
                input.client_request_token.as_deref(),
                || fingerprint.clone(),
                e,
            )
            .await);
        }
    };

    // The PostgreSQL, SQLite and MongoDB backends write stream records inside
    // the storage transaction that writes the items. The Cassandra backend
    // writes each record in a batch that runs after its item's write, so a
    // failure there leaves the item without its record.

    // Per-item WCU: round each item individually, then sum (M-1).
    let mut per_table_wcu = PerTableCapacity::default();
    let wcu: f64 = prepared
        .iter()
        .map(|op| {
            let item_wcu = capacity_helpers::write_capacity_units(op.write_bytes()) * 2.0; // transactions cost 2x
            per_table_wcu.add(op.key_info(), item_wcu);
            item_wcu
        })
        .sum();

    // Each member's index writes are rated as a single-item write rates them,
    // from the member's old and new image. The units of its global and local
    // indexes are added to the table's units, and the bytes of its vector
    // indexes to the table's `VectorIndexes` map (measured 2026-12-17: a Put
    // and an Update of two items in one index report the sum of the two).
    //
    // The write has committed by now, so a backend that returns the wrong
    // number of images (a bug) cannot fail the request: the client would be
    // told a committed write failed. `zip` would drop the members with no
    // image without a trace, so the mismatch is logged and the index units
    // are left out of this response.
    let images_match = images.len() == prepared.len();
    if !images_match {
        tracing::error!(
            images = images.len(),
            members = prepared.len(),
            "transact_write_items returned a different number of images than members; \
             index write units are left out of ConsumedCapacity"
        );
    }
    debug_assert!(images_match, "one image pair per member");
    let mut per_table_indexes = if !images_match
        || input.return_consumed_capacity == extenddb_core::types::ReturnConsumedCapacity::None
    {
        HashMap::new()
    } else {
        // The vector indexes that allocate resources, read once for each
        // table: a member's write charges them nothing.
        let mut allocating = HashMap::new();
        for op in &prepared {
            if let std::collections::hash_map::Entry::Vacant(entry) =
                allocating.entry(op.table_name())
            {
                entry.insert(
                    crate::index_helpers::allocating_vector_indexes(
                        ctx,
                        op.key_info(),
                        input.return_consumed_capacity,
                    )
                    .await,
                );
            }
        }
        capacity_helpers::transact_index_units(
            prepared.iter().zip(&images).map(|(op, (old, new))| {
                (op.table_name(), op.key_info(), old.as_ref(), new.as_ref())
            }),
            &allocating,
        )
    };
    let consumed_capacity = capacity_helpers::transact_write_capacity(
        input.return_consumed_capacity,
        per_table_wcu.ordered().into_iter().map(|(t, cu)| {
            let (g, l, v) = per_table_indexes.remove(t).unwrap_or_default();
            (t, cu, g, l, v)
        }),
    );

    // With SIZE, a request that is not a replay answers the map, and `{}` when no
    // table has a local secondary index (measured 2026-10-14). The member is left
    // out only when SIZE was not asked for.
    let item_collection_metrics = match input.return_item_collection_metrics {
        extenddb_core::types::ReturnItemCollectionMetrics::None => None,
        extenddb_core::types::ReturnItemCollectionMetrics::Size => Some(all_icm),
    };

    let output = TransactWriteItemsOutput {
        consumed_capacity,
        item_collection_metrics,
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

/// The answer to a failed write. The service keeps the token of a send that a
/// condition or a stored value cancelled: a later send with other parameters
/// answers the mismatch, and one with the same parameters runs again. A
/// cancellation decided by the key pass keeps no token (measured 2026-12-29).
/// A failure to keep the token is logged and the cancellation is still the
/// answer. shortcut: the record is a statement after the rollback, so a crash
/// between the two leaves the token free; fine until the write can store it.
async fn keep_token_of_cancelled<S: extenddb_storage::DataEngine + ?Sized>(
    storage: &S,
    account_id: &str,
    token: Option<&str>,
    fingerprint: impl FnOnce() -> String,
    e: extenddb_storage::error::StorageError,
) -> DynamoDbError {
    if let (Some(t), extenddb_storage::error::StorageError::TransactionCanceled(_)) = (token, &e) {
        let token = crate::transact_write_helpers::stored_token(t);
        let fingerprint = fingerprint();
        let key = extenddb_storage::IdempotencyKey {
            account_id,
            token: &token,
            fingerprint: &fingerprint,
        };
        if let Err(err) = storage.record_cancelled_idempotency_token(key).await {
            tracing::warn!(error = %err, "could not keep the token of a cancelled transaction");
        }
    }
    storage_err_to_dynamo(e)
}

/// The answer to an `ExecuteTransaction` that a stored value cancelled before
/// it reached [`handle_compared_transact_write_items`]. Its token is kept under
/// the fingerprint that call computes for `body` and `compared` (measured
/// 2026-12-31: a later send with another statement answers the mismatch).
pub(crate) async fn keep_token_of_cancelled_send(
    ctx: &OperationContext,
    body: &Value,
    compared: Option<&Value>,
    reasons: Vec<CancellationReason>,
) -> DynamoDbError {
    let e = extenddb_storage::error::StorageError::TransactionCanceled(reasons);
    let Ok(input) = crate::read_body::<TransactWriteItemsInput>(body.clone()) else {
        return storage_err_to_dynamo(e);
    };
    let token = input.client_request_token.as_deref();
    let fingerprint = || {
        compute_fingerprint(
            compared.unwrap_or(body),
            token.unwrap_or_default(),
            input.return_consumed_capacity,
            input.return_item_collection_metrics,
            &ctx.limits,
        )
    };
    keep_token_of_cancelled(&*ctx.storage, &ctx.account_id, token, fingerprint, e).await
}

/// Whether a replay leaves out a table: its catalog row is newer than the
/// token, so it was deleted and created again since the first send. A table
/// with the same time as the token is kept, and a token without a time
/// leaves out no table.
fn created_after_token(table_created: f64, token_created: Option<f64>) -> bool {
    token_created.is_some_and(|token| table_created > token)
}

/// Validate the vector-valued and search-schema attributes of each prepared
/// write operation. Returns per-item cancellation reasons when any operation
/// fails, or `None` when all pass.
fn collect_vector_cancellation_reasons(
    prepared: &[PreparedOp],
    strict_vector_bound: bool,
) -> Option<Vec<CancellationReason>> {
    let mut reasons = Vec::with_capacity(prepared.len());
    let mut any_error = false;
    for op in prepared {
        match vector_write_check(op, strict_vector_bound) {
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

/// The vector-valued and search-schema check of one prepared write: a `Put`'s
/// item, or the attributes an `Update` assigns from a bare placeholder.
pub(crate) fn vector_write_check(
    op: &PreparedOp,
    strict_vector_bound: bool,
) -> Result<(), DynamoDbError> {
    let validate = if strict_vector_bound {
        extenddb_core::validation::validate_vector_write_strict
    } else {
        extenddb_core::validation::validate_vector_write
    };
    match op {
        PreparedOp::Put { key_info, item, .. } => validate(
            item,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        ),
        PreparedOp::Update {
            key_info,
            actions,
            maps,
            ..
        } => validate(
            &assigned_vector_attributes(actions, maps),
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        ),
        _ => Ok(()),
    }
}

/// Collect direct `SET attr = :value` assignments into a partial item for
/// vector validation.
///
/// This covers the bare-placeholder form ONLY, and deliberately so:
/// 1. For `TransactWriteItems`, it produces per-item `CancellationReason`
///    entries before the storage layer runs (which aborts at the first failing
///    operation).
/// 2. For classic `UpdateItem` and `TransactWriteItems` `Update`, it is the
///    sole place that enforces DynamoDB's exact decimal bound
///    (`[-3.4028235E38, 3.4028235E38]`), matching the service's rule that only
///    whole-attribute `SET attr = :v` assignments check the decimal bound while
///    other RHS forms (`list_append`, `if_not_exists`, element paths,
///    arithmetic, attribute copies) use the finite-`f32` rule.
///
/// For general vector and search-schema validity (dimensions, types, finite
/// `f32`, and non-placeholder RHS forms), `expression::apply_update_validated`
/// on the evaluated post-image inside storage remains authoritative across
/// every backend.
pub(crate) fn assigned_vector_attributes(actions: &[UpdateAction], maps: &ExpressionMaps) -> Item {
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

/// A `TransactWriteItem`'s expressions, parsed and checked without touching
/// storage: grammar, operand types, every `#name` and `:value` reference
/// defined, and no unused names or values.
struct ParsedExpressions {
    maps: ExpressionMaps,
    condition: Option<Expr>,
    actions: Option<Vec<UpdateAction>>,
}

/// Phase 1 of `TransactWriteItems` validation: everything about one item that
/// needs no table.
///
/// Runs for every item before any table is looked up, so a malformed
/// expression on item three is reported ahead of a missing table on item one.
///
/// `translated` is set for the members of an `ExecuteTransaction` (see
/// [`crate::expression_helpers::parse_update_expr_checked`]).
fn parse_write_expressions(
    twi: &TransactWriteItem,
    limits: &LimitsConfig,
    translated: bool,
) -> Result<ParsedExpressions, DynamoDbError> {
    use extenddb_core::expression::ExpressionKind;

    // Attribute names over the size limit are request-shape validation of the
    // member: a request whose first member names a missing table answers with
    // a later member's name refusal, and a member's own name refusal comes
    // ahead of every other check on that member.
    validate_member_attribute_name_sizes(twi, limits)?;

    // The member's numbers come next, ahead of its item size, so a Put item
    // is not sized while it holds a number the service cannot read: sizing
    // one builds a string as long as the exponent and ends the process.
    // Within an action the service answers the number ahead of a missing
    // table, a condition or update syntax error, an unused value, an empty
    // key, a key update and an item over the size limit (6 of 6 sends each,
    // measured 2026-11-12); beside a value nested too deep it answered either
    // (2 and 4 of 6). Across actions an earlier action's condition syntax
    // error or unused value comes first, and a later action's number comes
    // ahead of an earlier action's missing table (6 of 6), since every table
    // lookup follows this phase.
    extenddb_core::validation::number::operations::transact_write_item(twi)?;

    let (names, values, condition_expression, update_expression) = if let Some(put) = &twi.put {
        (
            put.expression_attribute_names.as_ref(),
            put.expression_attribute_values.as_ref(),
            put.condition_expression.as_deref(),
            None,
        )
    } else if let Some(del) = &twi.delete {
        (
            del.expression_attribute_names.as_ref(),
            del.expression_attribute_values.as_ref(),
            del.condition_expression.as_deref(),
            None,
        )
    } else if let Some(upd) = &twi.update {
        (
            upd.expression_attribute_names.as_ref(),
            upd.expression_attribute_values.as_ref(),
            upd.condition_expression.as_deref(),
            Some(upd.update_expression.as_str()),
        )
    } else if let Some(cc) = &twi.condition_check {
        (
            cc.expression_attribute_names.as_ref(),
            cc.expression_attribute_values.as_ref(),
            Some(cc.condition_expression.as_str()),
            None,
        )
    } else {
        // Unreachable: the one-operation check above already rejected this item.
        return Err(DynamoDbError::ValidationException(
            "TransactWriteItem must contain exactly one operation".to_owned(),
        ));
    };

    // A Put's Item nesting comes before every check of the item's expressions
    // and before the item's size (measured 2026-11-12). An Item attribute 33
    // maps deep answers the nesting error beside a condition fault. The
    // faults measured are a syntax error, an undefined name or value, an
    // unused value and a reserved word. They also include a path of 33
    // elements and BETWEEN bounds out of order. The Item also answers the
    // nesting error beside an item over the size limit.
    if let Some(put) = &twi.put {
        validate_item_nesting_depth(&put.item)?;
    }

    // The nesting of every ExpressionAttributeValues value, used or not, is
    // the first thing the service checks about an item's expressions
    // (measured: it beats the same item's syntax error, undefined reference
    // and unused value, and a later item's expression errors, and yields to
    // an earlier item's). A Put or Delete with no ConditionExpression has no
    // expression, and the service does not check the nesting of its values
    // (served at every depth sent, up to 1000 maps). An empty
    // ConditionExpression gets the check (measured 2026-12-12).
    // The size of the values follows, with the same exception (measured
    // 2026-12-13: a Put with no ConditionExpression and values past 2 MiB is
    // served).
    if condition_expression.is_some() || update_expression.is_some() {
        validate_value_map_nesting(values)?;
        extenddb_core::expression::check_expression_values_size(values, limits)?;
    }

    // The service answers a fault of an Update item's ConditionExpression (a
    // syntax error, a reserved word, an undefined name or value, an operand
    // type) ahead of any fault of its UpdateExpression, as on UpdateItem
    // (measured 2026-12-09). An undefined name or BETWEEN bounds out of order
    // in the condition also beat an UpdateExpression path of 33 elements and
    // an overlap (measured 2026-11-12, each request twice). The unused names
    // and values come next. Then, for a Put, comes the item's size. Measured:
    // an oversize Put with an unused value reports the value. An oversize item
    // reports its size ahead of the next item's defects. An empty
    // ConditionExpression is refused by the condition parse (see
    // `expression_helpers::empty`).
    let maps = build_expression_maps(names, values);
    let condition = match condition_expression {
        Some(expr) => Some(crate::expression_helpers::parse_condition_checked(
            expr,
            &maps,
            limits,
            true,
            ExpressionKind::Condition,
        )?),
        None => None,
    };
    // Then the operator count, as on PutItem: after the semantic pass, so an
    // undefined value anywhere in a condition over the cap answers the value,
    // and ahead of the UpdateExpression, the unused names and values, the
    // condition size and every table lookup (measured 2026-12-24, each
    // request twice). Then the size of the condition with its names and
    // values (measured 2026-12-15).
    if let (Some(cond), Some(expr)) = (&condition, condition_expression) {
        extenddb_core::expression::validate_operator_count(
            cond,
            ExpressionKind::Condition,
            limits.max_expression_operators,
        )?;
        extenddb_core::expression::check_resolved_expression_size(
            expr,
            &maps,
            ExpressionKind::Condition,
            limits,
        )?;
    }
    let actions = match update_expression {
        Some(expr) => Some(crate::expression_helpers::parse_update_expr_checked(
            expr, &maps, limits, translated,
        )?),
        None => None,
    };
    // Transactions accept names/values with no expression (unlike single-item
    // APIs); only check for unused refs when some expression is present.
    if condition.is_some() || actions.is_some() {
        let exprs: Vec<&Expr> = condition.iter().collect();
        let action_refs: Vec<&UpdateAction> = actions.iter().flatten().collect();
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &action_refs,
            &HashSet::new(),
            &HashSet::new(),
        )?;
    }
    if let Some(put) = &twi.put {
        validate_item_size(&put.item, limits.max_item_size_bytes)?;
    }
    Ok(ParsedExpressions {
        maps,
        condition,
        actions,
    })
}

/// Phase 2 of `TransactWriteItems` validation: look the table up and build
/// the `PreparedOp`. Nothing is validated against the table here; the key
/// pass runs once every table is known (see `key_pass_failure`).
async fn prepare_write_op(
    twi: &TransactWriteItem,
    exprs: ParsedExpressions,
    ctx: &OperationContext,
) -> Result<PreparedOp, DynamoDbError> {
    let ParsedExpressions {
        maps,
        condition,
        actions,
    } = exprs;

    if let Some(put) = &twi.put {
        let key_info = ctx
            .table_key_info_uncached(&put.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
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
        let stream =
            stream_capture::stream_view_type(&key_info).map(|vt| extenddb_storage::StreamCapture {
                view_type: vt,
                user_identity: None,
                region: ctx.region.clone(),
            });
        return Ok(PreparedOp::Update {
            key_info,
            key: upd.key.clone(),
            actions: actions.unwrap_or_default(),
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
        let Some(condition) = condition else {
            // `parse_write_expressions` returns a condition for every
            // ConditionCheck, or its error (an empty one is refused there).
            return Err(DynamoDbError::ValidationException(
                "ConditionCheck requires a ConditionExpression".to_owned(),
            ));
        };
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

#[cfg(test)]
mod replay_tests {
    use super::created_after_token;

    #[test]
    fn a_replay_leaves_out_only_a_table_created_after_the_token() {
        let token = 1_794_436_420.760_211;
        // (the table's time, the token's time, whether the replay leaves it out)
        let rows = [
            (token, Some(token), false),
            (token + 0.001, Some(token), true),
            (token - 0.001, Some(token), false),
            (token, None, false),
            (0.0, Some(token), false),
        ];
        for (table, token, left_out) in rows {
            assert_eq!(
                created_after_token(table, token),
                left_out,
                "table {table}, token {token:?}"
            );
        }
    }
}

#[cfg(test)]
#[path = "transact_write_items/keep_token_tests.rs"]
mod keep_token_tests;
