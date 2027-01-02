// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TransactGetItems` operation handler.

use std::collections::HashSet;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Projection, deep_path_roots, refuse_read_path_into_key};
use extenddb_core::types::{
    AttributeValue, CancellationReason, Item, ItemResponse, TransactGetItemsInput,
    TransactGetItemsOutput, attribute_value_size, item_size_bytes,
};
use extenddb_core::validation;
use extenddb_storage::TransactGetOp;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::per_table_capacity::PerTableCapacity;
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
    transact_get(body, ctx, &[]).await
}

/// The read of [`handle_transact_get_items`]. The `PartiQL` read form sends no
/// `ProjectionExpression` and passes `select`, the projection of each member's
/// `SELECT` list (`None` for `SELECT *`). An item that holds none of the paths
/// of a `SELECT` list is returned with no attribute, where a
/// `ProjectionExpression` drops it, and a missing item is returned as no item
/// (measured 2026-11-05).
pub(crate) async fn transact_get(
    body: Value,
    ctx: &OperationContext,
    select: &[Option<Projection>],
) -> Result<DispatchResult, DynamoDbError> {
    let input: TransactGetItemsInput = crate::read_body(body).map_err(crate::deserialize_error)?;

    // At least one and at most 100 items. The server runs the same check
    // before authorization.
    request_limits::check_transact_count(input.transact_items.len())?;

    // Validation runs in the order the service applies it, each phase over
    // every item before the next phase starts: projection grammar, alias
    // resolution and the key's numbers (top-level ValidationException), then
    // table lookup (ResourceNotFoundException), then key schema and key size
    // (TransactionCanceledException with a ValidationError reason on the
    // first offending item and None on every other; an empty key value is a
    // top-level ValidationException), then duplicate keys (top-level
    // ValidationException).
    // Measured against DynamoDB for #108.
    let mut projections: Vec<Option<Projection>> = Vec::with_capacity(input.transact_items.len());
    let mut key_path_roots: Vec<Vec<String>> = Vec::with_capacity(input.transact_items.len());
    for tgi in &input.transact_items {
        if let Some(ref proj_str) = tgi.get.projection_expression {
            let maps = build_expression_maps(tgi.get.expression_attribute_names.as_ref(), None);
            let (projection, list_index) =
                crate::expression_helpers::parse_projection_expr(proj_str, &ctx.limits)?;
            let compiled = Projection::compile(&projection, list_index.as_deref(), &maps, true)?;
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
            key_path_roots.push(deep_path_roots(
                projection.iter().map(Vec::as_slice),
                &maps,
            )?);
        } else {
            // No projection: transactions accept names with no expression.
            projections.push(None);
            key_path_roots.push(Vec::new());
        }
        // A number the service cannot read in the key comes after this item's
        // projection checks and before the next item's (measured 2026-10-27).
        validation::number::operations::transact_get_item(tgi)?;
    }

    let mut key_infos = Vec::with_capacity(input.transact_items.len());
    for tgi in &input.transact_items {
        let key_info = ctx
            .table_key_info_uncached(&tgi.get.table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        key_infos.push(key_info);
    }

    // A key with the wrong type, extra or missing attributes, or over the size
    // limit cancels the transaction with a ValidationError reason on the FIRST
    // offending item and None on every other, even when several keys fail
    // (measured 2026-10-14: items 1 and 3 mistyped report
    // [ValidationError, None, None]). An empty key value is a top-level
    // ValidationException at its item's turn (measured 2027-01-02). The
    // PartiQL form, which passes a `select` entry per member, cancels for an
    // empty key value with the reason that the key does not match the schema
    // (#3218, measured 2027-01-02).
    let mut first_offender = None;
    for (i, (tgi, ki)) in input.transact_items.iter().zip(&key_infos).enumerate() {
        let key = &tgi.get.key;
        let key_check = if select.is_empty() {
            validation::validate_transact_get_key(
                key,
                &ki.key_schema,
                &ki.attribute_definitions,
                &ctx.limits,
            )?
        } else {
            let key_check =
                validation::validate_batch_key_only(key, &ki.key_schema, &ki.attribute_definitions);
            #[cfg(feature = "partiql")]
            let key_check = key_check.map_err(|_| {
                DynamoDbError::ValidationException(crate::partiql::KEY_SCHEMA_MISMATCH.to_owned())
            });
            key_check.and_then(|()| {
                validation::validate_key_size_limits(key, &ki.key_schema, &ctx.limits)
            })
        };
        // A projection path into a key attribute comes after the key
        // checks of its item (measured 2026-12-12).
        if let Err(err) =
            key_check.and_then(|()| refuse_read_path_into_key(&key_path_roots[i], ki, false))
        {
            first_offender = Some((i, err));
            break;
        }
    }
    if let Some((index, err)) = first_offender {
        let reasons: Vec<CancellationReason> = (0..input.transact_items.len())
            .map(|i| {
                if i == index {
                    CancellationReason::validation_error(err.to_string())
                } else {
                    CancellationReason::none()
                }
            })
            .collect();
        return Err(storage_err_to_dynamo(StorageError::TransactionCanceled(
            reasons,
        )));
    }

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
    let mut per_table_rcu = PerTableCapacity::default();
    let rcu: f64 = items
        .iter()
        .zip(key_infos.iter())
        .map(|(opt, ki)| {
            let base_rcu = match opt {
                Some(item) => capacity_helpers::read_capacity_units(item_size_bytes(item), true),
                None => 1.0, // minimum 1 RCU for missing item
            };
            let txn_rcu = base_rcu * 2.0; // transactions cost 2x
            per_table_rcu.add(ki, txn_rcu);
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
    let select = select
        .iter()
        .map(Option::as_ref)
        .chain(std::iter::repeat(None));
    let responses: Vec<ItemResponse> = items
        .into_iter()
        .zip(projections)
        .zip(select)
        .map(|((opt, proj), select)| {
            let item = match (proj, select) {
                (Some(p), _) => opt.map(|item| p.apply(&item)).filter(|i| !i.is_empty()),
                (None, Some(p)) => opt.map(|item| p.apply(&item)),
                (None, None) => opt,
            };
            ItemResponse { item }
        })
        .collect();
    check_response_size(responses.iter().map(|r| r.item.as_ref()))?;

    let consumed_capacity = capacity_helpers::transact_read_capacity(
        input.return_consumed_capacity,
        per_table_rcu.ordered().into_iter(),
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

/// Refuse a transaction read whose returned items are too large together.
///
/// Each returned item counts 8 bytes, and each of its attributes 1 byte, its
/// name after the varint of the name's length, and its value as
/// [`encoded_len`] counts it. An entry with no item, or with an item of no
/// attribute (a `PartiQL` `SELECT` of attributes the item does not hold),
/// counts 4 bytes. A projection makes the total count only what it returns.
/// A total over 4 MiB is refused after the read, so every earlier check of
/// the request comes first. Measured on `DynamoDB`, this count gives the
/// bound to the byte: on 2026-12-13 for `TransactGetItems` and
/// `ExecuteTransaction` reads of 29 configurations of every attribute type,
/// and on 2026-12-15 for `TransactGetItems` reads of a list and a map whose
/// item size is 127, 128, 16,383 or 16,384 bytes, and of a list, a string set
/// and a map of 16,384 elements.
///
/// # Errors
///
/// `ValidationException` "Payload in response is too large." for a total
/// over 4 MiB.
fn check_response_size<'a>(
    items: impl IntoIterator<Item = Option<&'a Item>>,
) -> Result<(), DynamoDbError> {
    let total: usize = items
        .into_iter()
        .map(|item| match item {
            Some(item) if !item.is_empty() => {
                8 + item
                    .iter()
                    .map(|(name, value)| 1 + with_len(name.len()) + encoded_len(value))
                    .sum::<usize>()
            }
            _ => 4,
        })
        .sum();
    if total > 4 * 1024 * 1024 {
        return Err(DynamoDbError::ValidationException(
            "Payload in response is too large.".to_owned(),
        ));
    }
    Ok(())
}

/// The bytes of `n` as a base-128 varint.
fn varint_len(mut n: usize) -> usize {
    let mut len = 1;
    while n >= 0x80 {
        n >>= 7;
        len += 1;
    }
    len
}

/// `n` bytes after their base-128 varint length.
fn with_len(n: usize) -> usize {
    varint_len(n) + n
}

/// What a value counts in the response size of [`check_response_size`].
///
/// A string, number or binary value counts its size (by the item size rules)
/// after the varint of that size. `BOOL` counts 1 byte and `NULL` none. A set
/// counts the varint of its element count, and each element its size after
/// the varint of that size. A list or a map counts `P` bytes after the varint
/// of `P`, where `P` is the varint of the element count, the varint of the
/// list's or map's item size ([`attribute_value_size`]) and `E`, and `E`
/// gives each element 1 byte and its encoded value (a map entry also its name
/// after the varint of the name's length).
fn encoded_len(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_) => {
            with_len(attribute_value_size(value))
        }
        AttributeValue::Bool(_) => 1,
        AttributeValue::Null => 0,
        AttributeValue::SS(set) => {
            varint_len(set.len()) + set.iter().map(|s| with_len(s.len())).sum::<usize>()
        }
        AttributeValue::BS(set) => {
            varint_len(set.len()) + set.iter().map(|b| with_len(b.len())).sum::<usize>()
        }
        AttributeValue::NS(set) => {
            varint_len(set.len())
                + set
                    .iter()
                    .map(|n| with_len(attribute_value_size(&AttributeValue::N(n.clone()))))
                    .sum::<usize>()
        }
        AttributeValue::L(list) => {
            let e: usize = list.iter().map(|v| 1 + encoded_len(v)).sum();
            with_len(varint_len(list.len()) + varint_len(attribute_value_size(value)) + e)
        }
        AttributeValue::M(map) => {
            let e: usize = map
                .iter()
                .map(|(k, v)| 1 + with_len(k.len()) + encoded_len(v))
                .sum();
            with_len(varint_len(map.len()) + varint_len(attribute_value_size(value)) + e)
        }
    }
}
