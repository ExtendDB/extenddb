// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchWriteItem` operation handler.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    BatchWriteItemInput, BatchWriteItemOutput, Item, KeySchemaElement, ReturnItemCollectionMetrics,
    TableKeyInfo, WriteRequest, extract_key, first_duplicates_as_sent, is_listed_duplicates,
    item_size_bytes,
};
use extenddb_core::validation::number::NUMBER_SET_DUPLICATES;
use extenddb_core::validation::{
    AttributeNameRequestForm, IndexKeyRef, validate_attribute_name_sizes, validate_batch_item_keys,
    validate_batch_key_only, validate_index_keys, validate_item_nesting_depth, validate_item_size,
    validate_key_sizes,
};

use extenddb_storage::DataEngine;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::request_limits;
use crate::serialize_output;
use crate::stream_capture;
use crate::{DispatchMetrics, DispatchResult};

/// The checks of a `BatchWriteItem` body, which come ahead of every table
/// lookup, in the service's order. The last one is the total request count
/// (see `request_limits`), and the server runs them all before authorization
/// for a body over that total. Returns the typed input.
///
/// # Errors
///
/// Returns `DynamoDbError` for the first check that fails.
pub(crate) fn check_request(
    body: Cow<'_, Value>,
    limits: &LimitsConfig,
) -> Result<BatchWriteItemInput, DynamoDbError> {
    // The table and request counts: RequestItems not empty, at most 25
    // tables, at most 25 requests per table, at least one request per table,
    // and the total, which comes last, below. The server runs them before
    // authorization.
    let (bounds, total) = request_limits::raw_checks("BatchWriteItem", &body);
    // Outside the counts, the answer of the server's check before
    // authorization, so a build without that check (developer mode, the
    // WebAssembly build) answers the same.
    if bounds.is_err() {
        request_limits::check_request_item_counts("BatchWriteItem", &body, limits)?;
    }
    // The service reads a B value or a BS member of this operation only with
    // its padding, in a PutRequest item and in a DeleteRequest key. Every
    // other operation reads the padding left out or cut short (measured
    // 2026-11-22), and so does the deserializer, so the items and keys are
    // checked with the decoder that requires the padding first. The service
    // now stores `YQ` in a batch within the total (#2312), which this check
    // still refuses.
    let values = || written_values(&body["RequestItems"]);
    if total.is_ok()
        && let Some(text) = request_limits::padding_refusal(values())
    {
        return Err(crate::serialization_exception(text));
    }
    // Over the total, see `request_limits::over_total`. The values are read
    // again here, because the read below moves an owned body.
    let reread = total
        .is_err()
        .then(|| request_limits::reread_fault(values()))
        .flatten();
    let answer = |fault| match &total {
        Err(count) => {
            request_limits::over_total("BatchWriteItem", fault, &bounds, count, reread.clone())
        }
        Ok(()) => fault,
    };
    // A value of the wrong JSON type is read ahead of every check of a value's
    // content, as in PutItem (measured 2026-12-28; #1104). Over the total, a
    // `B` text without its padding ahead of it still answers first.
    extenddb_core::types::read_request(|| {
        values()
            .filter(|value| !value.is_null())
            .try_for_each(|value| {
                extenddb_core::serde_helpers::check_written_types(
                    value,
                    extenddb_core::types::decode_member,
                )
            })
    })
    .map_err(|text| answer(crate::serialization_exception(text)))?;
    // A set that holds a member twice lists its members as sent here, and a
    // number set's text has no `One or more parameter values were invalid: `
    // and no period (measured 2026-11-22). The deserializer lists them
    // sorted, so its text is replaced with that of the first such set in the
    // items and keys, the set it refused: a set in a member that the
    // deserializer skips is not read (measured 2026-12-02). A number set's
    // text names no member, so the walk skips number sets and the
    // deserializer's text for one is replaced with that constant.
    let as_sent = values().find_map(first_duplicates_as_sent);
    let input: BatchWriteItemInput = request_limits::read(body)
        .map_err(|fault| match fault {
            DynamoDbError::ValidationException(message) if is_listed_duplicates(&message) => {
                let number_set = message.ends_with(&format!("{NUMBER_SET_DUPLICATES}."));
                DynamoDbError::ValidationException(if number_set {
                    NUMBER_SET_DUPLICATES.to_owned()
                } else {
                    as_sent.unwrap_or(message)
                })
            }
            other => other,
        })
        .map_err(answer)?;
    bounds?;

    // A key of a bad length comes ahead of a WriteRequest that holds no
    // request, an attribute name over the size limit and a number the service
    // cannot read (measured 2026-12-03).
    extenddb_core::validation::table_name_length::validate_request_items_keys(
        "BatchWriteItem",
        input.request_items.keys(),
        limits,
    )?;

    // Validate: each WriteRequest has exactly one of PutRequest or DeleteRequest
    for reqs in input.request_items.values() {
        for wr in reqs {
            match (&wr.put_request, &wr.delete_request) {
                (None, None) | (Some(_), Some(_)) => {
                    return Err(DynamoDbError::ValidationException(
                        "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes".to_owned(),
                    ));
                }
                _ => {}
            }
        }
    }
    // Attribute names over the size limit are request-shape validation: every
    // PutRequest item is checked before any table lookup and before the key
    // checks, so a request naming a missing table, or an item missing its key,
    // answers with the name refusal.
    for reqs in input.request_items.values() {
        for put in reqs.iter().filter_map(|wr| wr.put_request.as_ref()) {
            validate_attribute_name_sizes(
                &put.item,
                limits,
                AttributeNameRequestForm::BatchRequest,
            )?;
        }
    }

    // Every number in every request is checked before any table is looked up
    // or written: the service reports a malformed number ahead of a missing
    // table, a key type mismatch, a missing key and a duplicate key, and
    // writes none of a batch whose later put holds one (measured 2026-10-27).
    // An attribute name over the size limit comes first: for one item holding
    // both, the service answered either fault (measured 2026-11-11).
    extenddb_core::validation::number::operations::batch_write_item(&input)?;

    // The total, read from the body above, comes last.
    total?;
    Ok(input)
}

/// Handle a `BatchWriteItem` request.
///
/// Writes (put or delete) items across one or more tables. Each operation is
/// executed individually, with no cross-item conditions. `DynamoDB` limits:
/// max 25 items total, max 16 MB request size, max 400 KB per item.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_batch_write_item(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    batch_write_item(body, ctx, &mut BTreeMap::new()).await
}

/// [`handle_batch_write_item`], adding the throttled requests of each table,
/// by catalog name, to `throttled_tables`. A 200 moves them to
/// `DispatchMetrics::throttled_tables`; a batch that applied nothing, with a
/// throttle and no storage fault among its deferrals, answers the throttle
/// error and leaves them there.
pub(crate) async fn batch_write_item(
    body: Value,
    ctx: &OperationContext,
    throttled_tables: &mut BTreeMap<String, u32>,
) -> Result<DispatchResult, DynamoDbError> {
    let started = web_time::Instant::now();
    let input = check_request(Cow::Owned(body), &ctx.limits)?;

    // Read every table's key info before anything is written. A lookup that
    // failed is reported where `check_batch` reaches its table, so the first
    // fault reported is the one the checks reach first.
    let tables: Vec<(&str, &[WriteRequest])> = input
        .request_items
        .iter()
        .map(|(table_name, reqs)| (table_name.as_str(), reqs.as_slice()))
        .collect();
    let mut lookups = Vec::with_capacity(tables.len());
    for (table_name, _) in &tables {
        lookups.push(ctx.table_key_info_uncached(table_name).await);
    }
    // The vector indexes of each table that allocate resources: a write
    // charges them nothing.
    let mut allocating = HashMap::with_capacity(tables.len());
    for ((table_name, _), lookup) in tables.iter().zip(&lookups) {
        if let Ok(key_info) = lookup {
            let indexes = crate::index_helpers::allocating_vector_indexes(
                ctx,
                key_info,
                input.return_consumed_capacity,
            )
            .await;
            allocating.insert(*table_name, indexes);
        }
    }

    // One contention deadline for the batch's writes: see `request_clock`.
    extenddb_storage::request_clock::scope(
        started,
        write_batch(
            &*ctx.storage,
            &ctx.limits,
            &ctx.region,
            &input,
            &tables,
            lookups,
            &allocating,
            throttled_tables,
        ),
    )
    .await
}

/// The attribute values of the items and keys of `RequestItems`, in the
/// order the deserializer reads them: the `Item` of each `PutRequest` and
/// the `Key` of each `DeleteRequest`. A member that `WriteRequest`,
/// `PutRequest` or `DeleteRequest` does not model is skipped, as the
/// deserializer skips it.
fn written_values(request_items: &Value) -> impl Iterator<Item = &Value> {
    request_items
        .as_object()
        .into_iter()
        .flat_map(serde_json::Map::values)
        .filter_map(Value::as_array)
        .flatten()
        .filter_map(Value::as_object)
        .flatten()
        .filter_map(|(member, request)| match member.as_str() {
            "PutRequest" => request.get("Item"),
            "DeleteRequest" => request.get("Key"),
            _ => None,
        })
        .filter_map(Value::as_object)
        .flat_map(serde_json::Map::values)
}

/// Check the whole batch, then write it.
///
/// The table lookups, the duplicate-key check and the validation of every
/// request run before the first write. The requests of a table are checked in
/// the order they are listed. The tables come from a `HashMap` and are
/// checked in the order it yields them, so which of two table faults is
/// reported is not defined. A request fault found by any of these checks
/// rejects the batch with nothing applied,
/// wherever the faulty request sits, which is what the `BatchWriteItem` API
/// reference documents for these faults. The limits on the number of tables
/// and requests and the attribute-name sizes are checked before this function
/// runs, in `check_request` ahead of the table lookups, and the limit on the
/// request size by the HTTP layer.
/// The writes run only after the checks, so a write that cannot be applied now
/// never leaves a later request unchecked. A request fault is found after a
/// request has been applied only on a secondary index added after the lookup,
/// whose keys the storage layer checks at write time. A storage error that a
/// replay does not clear (see `is_deferrable`) can still fail the batch after
/// earlier requests were applied.
///
/// `allocating` names, per table, the vector indexes that allocate resources,
/// which a write charges nothing. `throttled_tables` gets the count of the
/// throttled requests of each table.
#[allow(clippy::too_many_arguments)]
async fn write_batch(
    data: &dyn DataEngine,
    limits: &LimitsConfig,
    region: &Arc<str>,
    input: &BatchWriteItemInput,
    tables: &[(&str, &[WriteRequest])],
    lookups: Vec<Result<TableKeyInfo, StorageError>>,
    allocating: &HashMap<&str, Vec<String>>,
    throttled_tables: &mut BTreeMap<String, u32>,
) -> Result<DispatchResult, DynamoDbError> {
    let key_infos = check_batch(tables, lookups, limits)?;

    let empty_maps = ExpressionMaps::default();
    let mut all_icm: HashMap<String, Vec<extenddb_core::types::ItemCollectionMetrics>> =
        HashMap::new();
    let mut total_wcu: f64 = 0.0;
    let mut per_table_wcu: HashMap<String, f64> = HashMap::new();
    // Per-table per-index write units, populated only when INDEXES is
    // requested: attributing them needs each write's old image, which is
    // an extra read the aggregate-only shapes never pay for.
    let want_index_cc =
        input.return_consumed_capacity == extenddb_core::types::ReturnConsumedCapacity::Indexes;
    let mut per_table_gsi: HashMap<String, HashMap<String, f64>> = HashMap::new();
    let mut per_table_lsi: HashMap<String, HashMap<String, f64>> = HashMap::new();
    // Per-table per-vector-index `VectorWriteRequestBytes`, the sum of each
    // write's charge (measured 2026-12-17: the three puts of the wire test
    // row `batch-puts-sum` report 1024 + 1143 + 1024 = 3191).
    let mut per_table_vector: HashMap<String, HashMap<String, f64>> = HashMap::new();

    // Requests the batch did not apply: each write that failed because the
    // backend could not apply it now. Amazon DynamoDB tolerates the failure of
    // individual requests in a batch and reports them in UnprocessedItems for
    // the client to replay: "If any requested operations fail because the
    // table's provisioned throughput is exceeded or an internal processing
    // failure occurs, the failed operations are returned in the
    // UnprocessedItems response parameter." A failed request does not stop the
    // others. Measured on 2026-10-27 in us-east-1, with a TransactWriteItems
    // holding the items: a batch of two requests in which one was on a held
    // item answered 200 with that request in UnprocessedItems and the other
    // request applied, whichever came first. So every request is tried, and
    // the answer to one contended request does not depend on where it sat in
    // the batch. A request the backend throttled is deferred the same way and
    // echoed as sent (measured for PutRequest on an on-demand table,
    // 2026-10-20: 18 of 80 batches returned 200 with 6 to 24 of 25 entries
    // unprocessed; DeleteRequest documented, not measured). The service's
    // lists came back in neither request nor sorted order; this server keeps
    // request order.
    //
    // A batch of which no request applied is an error. The same measurement
    // answered 500 InternalServerError for batches whose requests were all on
    // held items (one request or two), and never 200 with every request
    // unprocessed. A batch whose every deferral was a conflict answers 500
    // InternalServerError as the service does (measured again 2026-12-23: 4
    // shapes, 150 batches each, two runs). A batch with a transient or
    // connection deferral answers 503 ServiceUnavailable, the answer for a
    // storage fault that no request of the batch got past. MongoDB reports a
    // write that lost its conflicts as `Transient`, so a batch of which every
    // request sits on a contended item answers 503 there. Each failed request
    // spends its own retry budget first, so a batch of 25 contended requests
    // can spend 25 budgets before it answers. On MongoDB the requests also
    // share one contention deadline, measured from the start of the batch
    // (the request clock scope `batch_write_item` opens), and no transaction
    // retry starts once it has passed. When a request of the batch was
    // throttled and every other deferral was a throttle or a conflict, the
    // batch answers the first throttle error instead, with its
    // ThrottlingReasons: the API reference documents
    // ProvisionedThroughputExceededException or ThrottlingException for a
    // batch that cannot process any item because of throttling (measured
    // 2026-11-24, 3 of 3 all-throttled batches answered 400). A throttled put
    // beside a put on a held item, with nothing applied, answered the
    // throttle error in either order and never 500 (measured 2026-12-30).
    //
    // The request faults the same page lists reject the whole batch before
    // anything is written. `check_batch` finds a missing table, a key that
    // does not match the schema, duplicate keys and an item over the size
    // limit, wherever the faulty request sits. It also finds a secondary
    // index key of the wrong type and an empty one, which the page does not
    // list: the service rejected such a batch with nothing applied (measured
    // 2026-11-10 in us-east-1 on a global secondary index).
    // `check_request` finds too many requests and the HTTP layer finds a
    // request over the size limit, both before this function runs. So a
    // deferral below never hides a request fault, and a batch rejected for a
    // request fault has no applied request, except for a fault on an index
    // added after the lookup. A storage error that a replay does not clear
    // (see `is_deferrable`) still fails the batch after earlier requests were
    // applied.
    let mut unprocessed: HashMap<String, Vec<WriteRequest>> = HashMap::new();
    let mut applied = 0usize;
    // The error of the last request that was not applied, for the warning
    // logged once per batch below.
    let mut last_error = String::new();
    // A deferral for a storage fault, not for contention or a throttle.
    let mut storage_fault = false;
    // The first throttle error; `throttled_tables` counts the throttled requests.
    let mut first_throttle: Option<DynamoDbError> = None;

    'tables: for (table_index, ((table_name, reqs), key_info)) in
        tables.iter().zip(&key_infos).enumerate()
    {
        let table_name = *table_name;
        let view_type = stream_capture::stream_view_type(key_info);
        let table_allocating = allocating
            .get(table_name)
            .map(Vec::as_slice)
            .unwrap_or_default();

        for (request_index, wr) in reqs.iter().enumerate() {
            let stream = view_type.map(|vt| extenddb_storage::StreamCapture {
                view_type: vt,
                user_identity: None,
                region: region.clone(),
            });
            let need_old_for_stream = stream.is_some();

            let (item_or_key, item_wcu, written) = match (&wr.put_request, &wr.delete_request) {
                (Some(put), None) => {
                    let item_wcu =
                        capacity_helpers::write_capacity_units(item_size_bytes(&put.item));
                    let written = data
                        .put_item(
                            key_info,
                            put.item.clone(),
                            need_old_for_stream || want_index_cc,
                            None,
                            &empty_maps,
                            stream.as_ref(),
                        )
                        .await;
                    (
                        &put.item,
                        item_wcu,
                        written.map(|old| (old, Some(&put.item))),
                    )
                }
                (None, Some(del)) => {
                    // TODO(fidelity): DynamoDB charges WCU based on old item size for deletes,
                    // but old item size is not available here. Using key size as lower bound.
                    let item_wcu =
                        capacity_helpers::write_capacity_units(item_size_bytes(&del.key));
                    let written = data
                        .delete_item(
                            key_info,
                            &del.key,
                            need_old_for_stream || want_index_cc,
                            None,
                            &empty_maps,
                            stream.as_ref(),
                        )
                        .await;
                    (&del.key, item_wcu, written.map(|old| (old, None)))
                }
                (None, None) | (Some(_), Some(_)) => {
                    unreachable!("the shape check in `check_request` rejects this request")
                }
            };

            let (old_item, new_item) = match written {
                Ok(outcome) => outcome,
                Err(e) if is_deferrable(&e) => {
                    tracing::debug!(
                        table = %table_name,
                        error = %e,
                        "BatchWriteItem: write not applied after {applied} committed; it is reported in UnprocessedItems if another request of the batch applies"
                    );
                    last_error = e.to_string();
                    storage_fault |=
                        matches!(e, StorageError::Transient(_) | StorageError::Connection(_));
                    if matches!(e, StorageError::Connection(_)) {
                        // The backend is unreachable and the requests after
                        // this one would wait on it as well: leave them, and
                        // this one, for the client.
                        for (name, rest) in remaining_requests(tables, table_index, request_index) {
                            unprocessed.entry(name).or_default().extend(rest);
                        }
                        break 'tables;
                    }
                    // `is_deferrable` takes a `Service` error only when it is
                    // a throttle.
                    if let StorageError::Service(e) = e {
                        if first_throttle.is_none() {
                            first_throttle = Some(e);
                        }
                        *throttled_tables
                            .entry(key_info.table_name.clone())
                            .or_default() += 1;
                    }
                    unprocessed
                        .entry(table_name.to_owned())
                        .or_default()
                        .push(wr.clone());
                    continue;
                }
                Err(e) => return Err(storage_err_to_dynamo(e)),
            };
            applied += 1;

            collect_icm_if_needed(
                input.return_item_collection_metrics,
                key_info,
                item_or_key,
                table_name,
                &mut all_icm,
            );
            total_wcu += item_wcu;
            *per_table_wcu.entry(table_name.to_owned()).or_default() += item_wcu;
            if want_index_cc {
                let (gsi, lsi) = capacity_helpers::index_write_units(
                    old_item.as_ref(),
                    new_item,
                    false,
                    key_info,
                );
                let g = per_table_gsi.entry(table_name.to_owned()).or_default();
                for (name, cu) in gsi {
                    *g.entry(name).or_default() += cu;
                }
                let l = per_table_lsi.entry(table_name.to_owned()).or_default();
                for (name, cu) in lsi {
                    *l.entry(name).or_default() += cu;
                }
                let v = per_table_vector.entry(table_name.to_owned()).or_default();
                for (name, bytes) in capacity_helpers::vector_write_charges(
                    old_item.as_ref(),
                    new_item,
                    key_info,
                    table_allocating,
                ) {
                    *v.entry(name).or_default() += bytes;
                }
            }
        }
    }

    if !unprocessed.is_empty() {
        let not_applied: usize = unprocessed.values().map(Vec::len).sum();
        // A conflict beside a throttle still answers the throttle error.
        let answer_throttle = first_throttle.is_some() && !storage_fault;
        let outcome = if applied == 0 && answer_throttle {
            "no request applied and the batch answers the first throttle error"
        } else if applied == 0 && storage_fault {
            "no request applied and the batch answers 503"
        } else if applied == 0 {
            "no request applied and the batch answers 500"
        } else {
            "they are returned in UnprocessedItems"
        };
        log_storage_fault!(
            warn,
            last_error = last_error,
            applied,
            not_applied,
            "BatchWriteItem: {not_applied} request(s) of the batch not applied; {outcome}"
        );
        if applied == 0 {
            if let Some(e) = first_throttle
                && answer_throttle
            {
                return Err(e);
            }
            return Err(if storage_fault {
                DynamoDbError::ServiceUnavailable("Service is temporarily unavailable".to_owned())
            } else {
                DynamoDbError::InternalServerError("Internal server error".to_owned())
            });
        }
    }

    // With INDEXES, each per-table entry carries the arms the batch actually
    // touched: base table plus every affected index, aggregate = their sum
    // (pinned by the ground-truth runs of 2026-08-24: an indexed put and a
    // sparse put in one batch answer total 3 = table 2 + gsi 1). TOTAL and
    // NONE keep the aggregate-only shapes.
    let consumed_capacity = if want_index_cc {
        Some(
            per_table_wcu
                .iter()
                .map(|(t, cu)| {
                    extenddb_core::types::ConsumedCapacity::write_indexed(
                        t,
                        *cu,
                        per_table_gsi.remove(t).unwrap_or_default(),
                        per_table_lsi.remove(t).unwrap_or_default(),
                        true,
                    )
                    .with_vector_writes(per_table_vector.remove(t).unwrap_or_default(), true)
                })
                .collect(),
        )
    } else {
        capacity_helpers::batch_write_capacity(
            input.return_consumed_capacity,
            per_table_wcu.iter().map(|(t, cu)| (t.as_str(), *cu)),
        )
    };

    // Per-item WCU already accumulated above (M-1: DynamoDB rounds per item, then sums).
    let wcu = total_wcu;

    // With ReturnItemCollectionMetrics SIZE the service always returns the
    // member: the populated map when a written table has a local secondary
    // index, and `{}` when none does (measured 2026-10-14, as for
    // TransactWriteItems). Without SIZE the member is absent.
    let output = BatchWriteItemOutput {
        unprocessed_items: unprocessed,
        consumed_capacity,
        item_collection_metrics: match input.return_item_collection_metrics {
            ReturnItemCollectionMetrics::Size => Some(all_icm),
            ReturnItemCollectionMetrics::None => None,
        },
    };
    let body = serialize_output(&output)?;
    Ok(DispatchResult {
        body,
        metrics: DispatchMetrics {
            write_capacity_units: wcu,
            throttled_tables: std::mem::take(throttled_tables),
            ..Default::default()
        },
    })
}

/// Whether a failed write leaves that request for the client to replay
/// instead of failing the batch.
///
/// These are the errors a replay may clear: the backend could not apply the
/// request now. `Transient` is a failure expected to clear on retry (a
/// MongoDB write that lost every attempt to concurrent writers is one
/// example), `TransactionConflict` is a transaction that holds the item, and
/// `Connection` is a failed connection. A fault in the request itself
/// (validation, a missing table, a condition) fails the batch as before, and
/// so does an internal error: the documentation lists an internal processing
/// failure among the causes of UnprocessedItems, but a storage fault here is
/// not cleared by replaying the request, and a client's UnprocessedItems loop
/// would spin on it. An internal error keeps answering HTTP 500, which is
/// what it answered before this handler deferred anything.
///
/// A `Service` error that carries a throttle error (`is_throttle`) is
/// deferred as well: the backend throttled the request, which is the first
/// cause of UnprocessedItems the documentation lists. Every other `Service`
/// error fails the batch with that error.
///
/// The handler assumes that a deferred request was not applied. The client
/// replays it, and the replay of a request that had committed would apply it
/// a second time and write a second stream record. So a backend must return
/// these errors only for a write that did not commit, and must report a
/// commit of unknown outcome as `Internal`, which fails the batch with 500.
/// MongoDB does so for an `UnknownTransactionCommitResult` that outlasts the
/// commit retries. On SQLite, `map_sqlx_err` classes `sqlx::Error::Io` as
/// `Transient`, but an I/O error at COMMIT, which can leave the write
/// applied, is not deferred: `put_item` and `delete_item` map any error of
/// the COMMIT to `Internal` without `map_sqlx_err`.
///
/// `TransactionConflict` is deferred because the service treats it that way.
/// Measured on 2026-10-27 in us-east-1 with client retries off, while a
/// TransactWriteItems held the items: a batch of two requests in which one
/// was on a held item answered 200 with that request in UnprocessedItems and
/// the other request applied, whichever of the two came first, and no
/// BatchWriteItem call answered TransactionConflictException.
fn is_deferrable(e: &StorageError) -> bool {
    matches!(
        e,
        StorageError::TransactionConflict(_)
            | StorageError::Transient(_)
            | StorageError::Connection(_)
    ) || matches!(e, StorageError::Service(e) if e.is_throttle())
}

/// The requests from `tables[table_index][request_index]` on, in batch order:
/// the request that was not applied and every request after it, in its table
/// and in the tables that follow. These are the requests left unattempted
/// when a connection error ends the batch.
fn remaining_requests(
    tables: &[(&str, &[WriteRequest])],
    table_index: usize,
    request_index: usize,
) -> HashMap<String, Vec<WriteRequest>> {
    let mut out: HashMap<String, Vec<WriteRequest>> = HashMap::new();
    for (i, (table_name, reqs)) in tables.iter().enumerate().skip(table_index) {
        let from = if i == table_index { request_index } else { 0 };
        let rest = &reqs[from..];
        if !rest.is_empty() {
            out.insert((*table_name).to_owned(), rest.to_vec());
        }
    }
    out
}

/// Take every table's key info and validate every request, before the first
/// write. Returns the key info per table, in the order of `tables`.
///
/// Faults are reported in the order the writes used to reach them: for each
/// table in turn, its lookup, the duplicate-key check, then its requests in
/// the order they are listed. `tables` comes from a `HashMap`, so the tables
/// are visited in the order the map yields them, and which of two table
/// faults is reported is not defined. The first fault rejects the whole
/// batch.
fn check_batch(
    tables: &[(&str, &[WriteRequest])],
    lookups: Vec<Result<TableKeyInfo, StorageError>>,
    limits: &LimitsConfig,
) -> Result<Vec<TableKeyInfo>, DynamoDbError> {
    let mut key_infos = Vec::with_capacity(tables.len());
    for ((_, reqs), lookup) in tables.iter().zip(lookups) {
        let key_info = lookup.map_err(storage_err_to_dynamo)?;
        validate_no_duplicate_keys(reqs, &key_info.key_schema)?;
        for wr in reqs.iter() {
            validate_request(wr, &key_info, limits)?;
        }
        key_infos.push(key_info);
    }
    Ok(key_infos)
}

/// Validate one write request against its table.
///
/// A put's secondary index keys are checked against the global and local
/// secondary indexes in `key_info`: a key of the wrong type or an empty string
/// or binary key rejects the batch here, before the first write. The storage
/// layer runs the same check again in `put_item` against the indexes it reads
/// at write time, which also covers an index added after the lookup.
fn validate_request(
    wr: &WriteRequest,
    key_info: &TableKeyInfo,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if let Some(put) = &wr.put_request {
        validate_batch_item_keys(
            &put.item,
            &key_info.key_schema,
            &key_info.attribute_definitions,
        )?;
        validate_item_nesting_depth(&put.item)?;
        validate_item_size(&put.item, limits.max_item_size_bytes)?;
        validate_key_sizes(&put.item, &key_info.key_schema, limits)?;
        extenddb_core::validation::validate_vector_write(
            &put.item,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )?;
        validate_index_keys(
            &put.item,
            &secondary_index_keys(key_info),
            &key_info.attribute_definitions,
        )?;
    } else if let Some(del) = &wr.delete_request {
        validate_batch_key_only(
            &del.key,
            &key_info.key_schema,
            &key_info.attribute_definitions,
        )?;
    }
    Ok(())
}

/// The name and key schema of each global and local secondary index of the
/// table.
fn secondary_index_keys(key_info: &TableKeyInfo) -> Vec<IndexKeyRef<'_>> {
    key_info
        .global_secondary_indexes
        .iter()
        .chain(&key_info.local_secondary_indexes)
        .map(|idx| IndexKeyRef {
            index_name: &idx.index_name,
            key_schema: &idx.key_schema,
        })
        .collect()
}

/// Validate that no two write requests in the same table target the same key.
///
/// `DynamoDB` returns `ValidationException` for duplicate keys within a single
/// `BatchWriteItem` request for the same table.
///
/// Uses `Vec::contains()` (O(n²)) because `AttributeValue` does not implement
/// `Hash` or `Ord`, and max 25 items makes this negligible.
fn validate_no_duplicate_keys(
    reqs: &[WriteRequest],
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    let mut seen: Vec<Item> = Vec::with_capacity(reqs.len());
    for wr in reqs {
        let key = extract_write_key(wr, key_schema);
        if seen.contains(&key) {
            return Err(DynamoDbError::ValidationException(
                "Provided list of item keys contains duplicates".to_owned(),
            ));
        }
        seen.push(key);
    }
    Ok(())
}

/// Extract the key attributes from a `WriteRequest` for duplicate detection.
fn extract_write_key(wr: &WriteRequest, key_schema: &[KeySchemaElement]) -> Item {
    if let Some(put) = &wr.put_request {
        extract_key(&put.item, key_schema)
    } else if let Some(del) = &wr.delete_request {
        del.key.clone()
    } else {
        Item::new()
    }
}

/// Collect `ItemCollectionMetrics` for a single item if requested and the table has an LSI.
///
/// The service lists each item collection of a table once, however many Puts
/// and Deletes of the batch reach it (measured 2026-12-17 in us-east-1). The
/// request parser stores a number in its shortest form, so `61` and `61.0`
/// are one collection here too.
fn collect_icm_if_needed(
    ricm: ReturnItemCollectionMetrics,
    key_info: &extenddb_core::types::TableKeyInfo,
    item_or_key: &Item,
    table_name: &str,
    all_icm: &mut HashMap<String, Vec<extenddb_core::types::ItemCollectionMetrics>>,
) {
    if let Some(m) =
        capacity_helpers::item_metrics(ricm, &key_info.key_schema, item_or_key, key_info.has_lsi)
    {
        let listed = all_icm.entry(table_name.to_owned()).or_default();
        if !listed
            .iter()
            .any(|seen| seen.item_collection_key == m.item_collection_key)
        {
            listed.push(m);
        }
    }
}

#[cfg(test)]
mod padding_tests;
#[cfg(test)]
pub(crate) mod scripted;
#[cfg(test)]
mod set_duplicates_tests;
#[cfg(test)]
mod write_batch_deferral_tests;
#[cfg(test)]
mod write_batch_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{AttributeValue, DeleteRequest, PutRequest};

    fn put(pk: &str) -> WriteRequest {
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S(pk.to_owned()));
        WriteRequest {
            put_request: Some(PutRequest { item }),
            delete_request: None,
        }
    }

    fn delete(pk: &str) -> WriteRequest {
        let mut key = Item::new();
        key.insert("pk".to_owned(), AttributeValue::S(pk.to_owned()));
        WriteRequest {
            put_request: None,
            delete_request: Some(DeleteRequest { key }),
        }
    }

    fn pks(reqs: &[WriteRequest]) -> Vec<String> {
        reqs.iter()
            .map(|wr| {
                let item = wr
                    .put_request
                    .as_ref()
                    .map(|p| &p.item)
                    .or(wr.delete_request.as_ref().map(|d| &d.key))
                    .expect("one of put or delete");
                match item.get("pk") {
                    Some(AttributeValue::S(s)) => s.clone(),
                    other => panic!("unexpected key {other:?}"),
                }
            })
            .collect()
    }

    #[test]
    fn remaining_requests_start_at_the_failed_request_and_cover_later_tables() {
        let r1 = vec![put("a"), delete("b"), put("c")];
        let r2 = vec![put("d")];
        let tables = vec![("t1", r1.as_slice()), ("t2", r2.as_slice())];

        let rest = remaining_requests(&tables, 0, 1);
        assert_eq!(pks(&rest["t1"]), ["b", "c"]);
        assert_eq!(pks(&rest["t2"]), ["d"]);

        // Failed on the last request of the last table: only that request.
        let rest = remaining_requests(&tables, 1, 0);
        assert!(!rest.contains_key("t1"));
        assert_eq!(pks(&rest["t2"]), ["d"]);

        // Failed on the last request of an earlier table: no entry for that
        // table's later requests, which do not exist.
        let rest = remaining_requests(&tables, 0, 2);
        assert_eq!(pks(&rest["t1"]), ["c"]);
        assert_eq!(pks(&rest["t2"]), ["d"]);
    }

    #[test]
    fn only_errors_a_replay_may_clear_are_deferred() {
        assert!(is_deferrable(&StorageError::TransactionConflict(
            String::new()
        )));
        assert!(is_deferrable(&StorageError::Transient(String::new())));
        assert!(is_deferrable(&StorageError::Connection(String::new())));
        // A storage fault is not cleared by a replay: it keeps answering 500
        // rather than being handed to the client's UnprocessedItems loop.
        assert!(!is_deferrable(&StorageError::Internal(String::new())));
        assert!(!is_deferrable(&StorageError::Validation(String::new())));
        assert!(!is_deferrable(&StorageError::TableNotFound(String::new())));
        assert!(!is_deferrable(&StorageError::ConditionFailed(None)));
        assert!(!is_deferrable(&StorageError::LimitExceeded(String::new())));
    }
}
