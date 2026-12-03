// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TransactGetItems` operation handler.

use std::collections::HashSet;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::Projection;
use extenddb_core::types::{
    CancellationReason, ItemResponse, TransactGetItemsInput, TransactGetItemsOutput,
    item_size_bytes,
};
use extenddb_core::validation;
use extenddb_storage::TransactGetOp;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::request_limits;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

/// Handle a `TransactGetItems` request.
///
/// Reads up to 100 items atomically in a single consistent snapshot.
/// All items are returned in the same order as the request.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_transact_get_items(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    let input: TransactGetItemsInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    // At least one and at most 100 items. The server runs the same check
    // before authorization.
    request_limits::check_transact_count(input.transact_items.len(), "TransactGetItem")?;

    // Resolve table key info for each item
    let mut seen_keys: HashSet<Vec<u8>> = HashSet::with_capacity(input.transact_items.len());
    for tgi in &input.transact_items {
        let dedup_key =
            serde_json::to_vec(&(&tgi.get.table_name, &tgi.get.key)).unwrap_or_default();
        if !seen_keys.insert(dedup_key) {
            return Err(DynamoDbError::ValidationException(
                "Transaction request cannot include multiple operations on one item".to_owned(),
            ));
        }
    }

    let mut key_infos = Vec::with_capacity(input.transact_items.len());
    for tgi in &input.transact_items {
        let key_info = ctx
            .table_key_info_uncached(&tgi.get.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        // Key type validation is deferred to the storage layer so that
        // mismatches produce TransactionCanceledException with ValidationError
        // cancellation reasons, matching real DynamoDB behavior.
        key_infos.push(key_info);
    }

    // Validate and compile each projection before the transactional read, so a
    // malformed request fails with ValidationException instead of executing the
    // transaction. DynamoDB checks overlap before the unused-name check.
    let mut projections: Vec<Option<Projection>> = Vec::with_capacity(input.transact_items.len());
    for tgi in &input.transact_items {
        if let Some(ref proj_str) = tgi.get.projection_expression {
            let maps = build_expression_maps(tgi.get.expression_attribute_names.as_ref(), None);
            let projection =
                crate::expression_helpers::parse_projection_expr(proj_str, &ctx.limits)?;
            let compiled = Projection::compile(&projection, &maps, true)?;
            let mut extra_names = HashSet::new();
            for path in &projection {
                for el in path {
                    if let extenddb_core::expression::PathElement::Attribute(name) = el
                        && let Some(ref_name) = name.strip_prefix('#')
                    {
                        extra_names.insert(ref_name.to_owned());
                    }
                }
            }
            extenddb_core::expression::validate_unused_attributes(
                &maps.names,
                &maps.values,
                &[],
                &[],
                &extra_names,
                &HashSet::new(),
            )?;
            projections.push(Some(compiled));
        } else {
            // No projection: transactions accept names with no expression.
            projections.push(None);
        }
        // A number the service cannot read in the key comes after this item's
        // projection checks and before the next item's (measured 2026-10-27).
        validation::number::operations::transact_get_item(tgi)?;
    }

    // Reject oversized primary keys as a per-item cancellation, matching real
    // DynamoDB (TransactionCanceledException with a ValidationError reason for
    // the offending item). Key type/emptiness is validated in the storage
    // layer; this enforces the size limit the storage layer does not check.
    {
        let mut reasons: Vec<CancellationReason> = Vec::with_capacity(input.transact_items.len());
        let mut any_oversized = false;
        for (tgi, ki) in input.transact_items.iter().zip(key_infos.iter()) {
            match validation::validate_key_size_limits(&tgi.get.key, &ki.key_schema, &ctx.limits) {
                Ok(()) => reasons.push(CancellationReason::none()),
                Err(e) => {
                    any_oversized = true;
                    reasons.push(CancellationReason::validation_error(e.to_string()));
                }
            }
        }
        if any_oversized {
            return Err(storage_err_to_dynamo(StorageError::TransactionCanceled(
                reasons,
            )));
        }
    }

    // Build storage operations
    let ops: Vec<TransactGetOp<'_>> = input
        .transact_items
        .iter()
        .zip(key_infos.iter())
        .map(|(tgi, ki)| TransactGetOp {
            key_info: ki,
            key: &tgi.get.key,
        })
        .collect();

    let items = ctx
        .storage
        .transact_get_items(&ops)
        .await
        .map_err(storage_err_to_dynamo)?;

    // Capacity metering: RCU rounded per item, then summed (M-1).
    // Capacity metering: TransactGetItems costs 2 RCU per item (transactions
    // double the read cost). Missing items still cost 2 RCU.
    let mut per_table_rcu: std::collections::HashMap<String, f64> =
        std::collections::HashMap::new();
    let rcu: f64 = items
        .iter()
        .zip(input.transact_items.iter())
        .map(|(opt, tgi)| {
            let base_rcu = match opt {
                Some(item) => capacity_helpers::read_capacity_units(item_size_bytes(item), true),
                None => 1.0, // minimum 1 RCU for missing item
            };
            let txn_rcu = base_rcu * 2.0; // transactions cost 2x
            *per_table_rcu.entry(tgi.get.table_name.clone()).or_default() += txn_rcu;
            txn_rcu
        })
        .sum();
    let total_pre_proj_bytes: usize = items
        .iter()
        .filter_map(|opt| opt.as_ref())
        .map(item_size_bytes)
        .sum();
    let returned_count = items.iter().filter(|opt| opt.is_some()).count() as u64;

    // Apply per-item projection using the projections compiled before the read.
    let responses: Vec<ItemResponse> = items
        .into_iter()
        .zip(projections)
        .map(|(opt, proj)| {
            let item = match proj {
                // An existing item whose projection selects nothing is
                // `{"Item": {}}`, not the missing-item `{}`. Measured exception:
                // an index past the end of a list answers `{}` (issue #867).
                Some(p) => opt
                    .map(|item| (p.apply(&item), p.reaches_past_list_end(&item)))
                    .filter(|(i, past)| !i.is_empty() || !past)
                    .map(|(i, _)| i),
                None => opt,
            };
            ItemResponse { item }
        })
        .collect();

    let consumed_capacity = capacity_helpers::transact_read_capacity(
        input.return_consumed_capacity,
        per_table_rcu.iter().map(|(t, cu)| (t.as_str(), *cu)),
    );

    let output = TransactGetItemsOutput {
        responses,
        consumed_capacity,
    };
    let body = serialize_output(&output)?;
    Ok(DispatchResult {
        body,
        metrics: DispatchMetrics {
            read_capacity_units: rcu,
            returned_item_count: returned_count,
            returned_bytes: total_pre_proj_bytes as u64,
            ..Default::default()
        },
    })
}
