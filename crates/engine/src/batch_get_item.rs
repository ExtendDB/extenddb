// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchGetItem` operation handler.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Projection, deep_path_roots, refuse_read_path_into_key};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::{
    BatchGetItemInput, BatchGetItemOutput, Item, KeysAndAttributes, decode_base64, item_size_bytes,
    reads_unpadded,
};
use extenddb_core::validation::{validate_batch_key_only, validate_key_sizes};
use extenddb_core::value_faults::{NULL_VALUE, fault, holds_unreadable_value};
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::query_key_values::unreadable::{make_readable, null_value};
use crate::query_key_values::{is_set_fault, reads_as_boolean};
use crate::request_limits;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

/// Bytes of returned items (after the projection) a `BatchGetItem` reads
/// before it leaves the remaining keys of every table in `UnprocessedKeys`.
///
/// A read that starts below this total completes, so an answer can pass it by
/// one item.
///
/// shortcut: measured on 389 KB items only (2026-12-16, two to four sends
/// each). 16 tables of one, 12 tables of one and 4 tables of 3 keys came back
/// whole, 16 tables of 3 keys with ProjectionExpression `pk` came back whole
/// (48 of 48), and without the projection 16 of 48 came back, as 16 of 36 did
/// for 12 tables of 3 keys (1536.0 for 16 read). 20 tables of one key left 4
/// tables over. Other item sizes are not measured. Revisit if a measurement
/// finds the rule.
const RESPONSE_BYTES_BUDGET: usize = 6_000_000;

/// Item bytes one table of a `BatchGetItem` reads, before the projection,
/// before its remaining keys go to `UnprocessedKeys`. A table of 20 keys or
/// fewer is read whole, as before this cut existed. For more keys, the count
/// the service returns for 389 KB items of the names b0.. is 13 or 14 of 21,
/// 15 of 24, 14 to 16 of 30 and 16 or 17 of 40 (strong, 2026-12-16 to
/// 2026-12-23, two to four sends each); this budget reads 14, 14, 15 and 17.
///
/// shortcut: below 21 keys the service cuts a table too, but the count is not
/// a function of the key count. From 11 to 20 keys every key set measured
/// was cut (12 keys of the names y0.. came back 10, 16 keys 12, 20 keys 13
/// and 15, and 20 keys of the names b0.. 12), so such a table returns more
/// items here on every key set. From 7 to 10 keys only some names are cut:
/// y0..y9 come back whole, b0..bN come back 7 of 8 and 8 of 10, and nine keys
/// come back 7, 8 or 9 by name (b20..b28 7, y20..y28 8, y0..y8 9). No single
/// rule fits every key set, so these tables are read whole. Items of 200 KB
/// or 100 KB, keys under one partition key and lists of 100 keys are cut later
/// here than on the service (for 100 keys of 409,000 bytes the service
/// returned 17, this budget allows 26). Revisit if a measurement finds the
/// rule.
fn table_bytes_budget(keys: usize) -> usize {
    const UNIT: usize = 389_000;
    if keys <= 20 {
        return usize::MAX;
    }
    // Between the item count read before the last one and the count read.
    (14 + (keys - 21) / 6) * UNIT - UNIT / 2
}

/// Each table's compiled projection, if any, and the roots of its paths.
type TableProjections = HashMap<String, (Option<Projection>, Vec<String>)>;

/// The checks of a `BatchGetItem` body, which come ahead of every table
/// lookup, in the service's order. The last one is the total key count (see
/// `request_limits`), and the server runs them all before authorization for
/// a body over that total. Returns the typed input and each table's
/// projection.
///
/// # Errors
///
/// Returns `DynamoDbError` for the first check that fails.
pub(crate) fn check_request(
    body: Cow<'_, Value>,
    limits: &LimitsConfig,
) -> Result<(BatchGetItemInput, TableProjections), DynamoDbError> {
    // The table and key counts: RequestItems not empty, at most 100 tables,
    // at most 100 keys per table, at least one key per table, and the total,
    // which comes last, below. The server runs them before authorization. A
    // table value with no Keys list is named in the same refusal as the count
    // faults, and the total is not checked then, so every table below has a
    // Keys list and the reads of `keys` below never take their empty default.
    let (bounds, total) = request_limits::raw_checks("BatchGetItem", &body);
    // Outside the counts, the answer of the server's check before
    // authorization, so a build without that check (developer mode, the
    // WebAssembly build) answers the same.
    if bounds.is_err() {
        request_limits::check_request_item_counts("BatchGetItem", &body, limits)?;
    }
    // Over the total, the deserializer's refusal answers as
    // `request_limits::over_total` says. The keys are read again here,
    // because the read below moves an owned body. Within the total the
    // service reads a key without its padding.
    let reread = total
        .is_err()
        .then(|| request_limits::reread_fault(key_values(&body["RequestItems"])))
        .flatten();
    let (body, later_pass) = null_false_keys_as_null(body);
    let input: BatchGetItemInput = request_limits::read(body).map_err(|fault| match &total {
        Err(count) => request_limits::over_total("BatchGetItem", fault, &bounds, count, reread),
        Ok(()) => fault,
    })?;
    bounds?;

    // An empty table name comes ahead of the projections, the duplicate keys
    // and the numbers below, and is listed with each empty AttributesToGet
    // (measured 2026-12-24 and 2026-12-31).
    extenddb_core::validation::table_name_length::check_request_items_member_bound(
        input.request_items.iter().map(|(key, entry)| {
            (
                key,
                entry.attributes_to_get.as_ref().is_some_and(Vec::is_empty),
            )
        }),
        limits.max_table_name_length,
    )?;
    // A table name of a bad length comes ahead of the parameter, projection,
    // duplicate key, NULL key and number checks of every table (measured
    // 2026-12-15).
    extenddb_core::validation::table_name_length::validate_request_items_keys(
        "BatchGetItem",
        input.request_items.keys(),
        limits,
    )?;

    // Reject mixing expression and non-expression parameters anywhere in the
    // request. The check is request-wide: ProjectionExpression on one table and
    // AttributesToGet on another is still a mix, matching Amazon DynamoDB.
    let has_projection_expr = input
        .request_items
        .values()
        .any(|ka| ka.projection_expression.is_some());
    let has_attributes_to_get = input
        .request_items
        .values()
        .any(|ka| ka.attributes_to_get.as_ref().is_some_and(|a| !a.is_empty()));
    if has_projection_expr && has_attributes_to_get {
        return Err(DynamoDbError::ValidationException(
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"
                .to_owned(),
        ));
    }

    // Validate every table's projection and duplicate keys before
    // any existence lookup (Amazon DynamoDB validates the whole request first).
    // Compiled projections are reused below; per-key schema check stays in the loop.
    let mut table_projections = TableProjections::new();
    for (table_name, ka) in &input.request_items {
        extenddb_core::expression::validate_expression_param_usage(
            ka.expression_attribute_names.as_ref(),
            ka.projection_expression
                .as_ref()
                .is_some_and(|s| !s.is_empty()),
            None,
            true,
            &[],
        )?;

        let (effective_proj_str, extra_proj_names) = effective_projection(ka);

        let parsed_projection = if let Some(ref proj_str) = effective_proj_str {
            Some(crate::expression_helpers::parse_projection_expr(
                proj_str, limits,
            )?)
        } else {
            None
        };
        let maps = if extra_proj_names.is_empty() {
            build_expression_maps(ka.expression_attribute_names.as_ref(), None)
        } else {
            // Merge extra names with any user-provided names.
            let mut merged = ka.expression_attribute_names.clone().unwrap_or_default();
            merged.extend(extra_proj_names);
            build_expression_maps(Some(&merged), None)
        };
        // Compile once per table: resolves #names and rejects overlapping
        // paths. DynamoDB checks overlap before the unused-name check, so this
        // runs first. Overlap rejection is scoped to a user-supplied expression.
        let projection = match parsed_projection {
            Some((ref paths, ref list_index)) => Some(Projection::compile(
                paths,
                list_index.as_deref(),
                &maps,
                ka.projection_expression.is_some(),
            )?),
            None => None,
        };
        // Then reject ExpressionAttributeNames entries the projection never
        // references, matching Amazon DynamoDB. Scoped to a user-supplied
        // ProjectionExpression.
        if ka.projection_expression.is_some()
            && let Some((ref paths, _)) = parsed_projection
        {
            crate::read_helpers::validate_projection_unused_names(
                ka.expression_attribute_names.as_ref(),
                paths,
            )?;
        }

        // Reject duplicate keys (pre-existence on Amazon DynamoDB).
        let keys = ka.keys.as_deref().unwrap_or_default();
        let mut seen_keys: HashSet<Vec<u8>> = HashSet::with_capacity(keys.len());
        for key in keys {
            if !seen_keys.insert(serialize_key_for_dedup(key)) {
                return Err(DynamoDbError::ValidationException(
                    "Provided list of item keys contains duplicates".to_owned(),
                ));
            }
            // A key value of type NULL is refused as the keys are compared:
            // after a duplicate earlier in the list, and ahead of the key
            // numbers, the total key count and the table lookup (measured
            // 2026-12-13 and 2026-12-18). A key that repeats an earlier one
            // was checked as that one, so this check can follow the
            // duplicate check. In a body the service reads in its later
            // pass, it is not refused (measured 2027-01-01).
            if !later_pass
                && key
                    .values()
                    .any(|value| matches!(value, extenddb_core::types::AttributeValue::Null))
            {
                return Err(DynamoDbError::ValidationException(NULL_VALUE.to_owned()));
            }
        }

        let roots = match parsed_projection {
            Some((ref paths, _)) => deep_path_roots(paths.iter().map(Vec::as_slice), &maps)?,
            None => Vec::new(),
        };
        table_projections.insert(table_name.clone(), (projection, roots));
    }

    // A number the service cannot read in a key is checked after every
    // table's projection and duplicate checks, and before the table lookups,
    // with tables in name order so that a request answers the same way each
    // time. Measured 2026-10-27, the service answered a duplicate key in the
    // first table of the request body ahead of a malformed number in the
    // second, which this pass follows, and a malformed number in the first
    // table ahead of a duplicate key in the second, where this pass reports
    // the duplicate, as before this check.
    let mut table_names: Vec<&String> = input.request_items.keys().collect();
    table_names.sort();
    for table_name in &table_names {
        let keys = input.request_items[*table_name]
            .keys
            .as_deref()
            .unwrap_or_default();
        extenddb_core::validation::number::operations::batch_get_keys(keys)?;
    }

    total?;
    Ok((input, table_projections))
}

/// Handle a `BatchGetItem` request.
///
/// Reads items from one or more tables by primary key. Each table's keys are
/// fetched individually via `get_item`, one key of each table in turn. Once a
/// table's reads reach [`table_bytes_budget`], or the items returned reach
/// [`RESPONSE_BYTES_BUDGET`], the keys not yet read go to `UnprocessedKeys`
/// under their table, with the table's request fields. A key left over by the
/// table's budget is charged one minimum read.
/// `DynamoDB` limit: max 100 keys total.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
pub async fn handle_batch_get_item(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    batch_get_item(body, ctx, &mut BTreeMap::new()).await
}

/// [`handle_batch_get_item`], adding the read throttle events of each table,
/// by catalog name, to `throttled_tables` (`read_throttle_events`). A 200
/// moves them to `DispatchMetrics::throttled_tables`; a batch whose every key
/// was throttled answers the throttle error and leaves them there.
pub(crate) async fn batch_get_item(
    body: Value,
    ctx: &OperationContext,
    throttled_tables: &mut BTreeMap<String, u32>,
) -> Result<DispatchResult, DynamoDbError> {
    let (input, table_projections) = check_request(Cow::Owned(body), &ctx.limits)?;
    // The partial-success boundary below compares against the whole request.
    let total_keys: usize = input
        .request_items
        .values()
        .map(|ka| ka.keys.as_deref().map_or(0, <[_]>::len))
        .sum();

    let mut responses: HashMap<String, Vec<Item>> = HashMap::new();
    // Keys a backend throttled, grouped by table. The service serves the rest
    // of the batch and returns these under `UnprocessedKeys` with the table's
    // request fields echoed (measured 2026-10-21: 2 partial responses, 16 of
    // 25 keys served, `ConsistentRead` and `ProjectionExpression` echoed);
    // when every key was throttled the call fails with the throttle error
    // instead (API Reference; documented, not reached in the sample).
    let mut unprocessed_keys: HashMap<String, KeysAndAttributes> = HashMap::new();
    let mut first_throttle: Option<DynamoDbError> = None;
    let mut throttled_keys: usize = 0;
    let mut throttled_per_table: BTreeMap<&String, usize> = BTreeMap::new();
    let mut total_rcu: f64 = 0.0;
    let mut total_pre_proj_bytes: usize = 0;
    let mut total_returned_bytes: usize = 0;
    let mut returned_count: u64 = 0;
    // Keyed by table name so ConsumedCapacity lists the tables in a stable
    // order. The service's order is not stable: twelve calls over three
    // tables returned all six orders, and one request order came back in two
    // different orders (measured 2026-10-24).
    let mut per_table_rcu: BTreeMap<String, f64> = BTreeMap::new();

    // Every table is looked up before the path and key checks of any table
    // (measured 2026-12-12: a path into a key attribute, or a key that does
    // not match the schema, beside a table that does not exist answers
    // ResourceNotFoundException).
    let mut key_infos = Vec::with_capacity(input.request_items.len());
    for table_name in input.request_items.keys() {
        let key_info = ctx
            .table_key_info_uncached(table_name)
            .await
            .map_err(storage_err_to_dynamo)?;
        key_infos.push(key_info);
    }

    // Check every table and key before the first read.
    for ((table_name, ka), key_info) in input.request_items.iter().zip(&key_infos) {
        let (_, roots) = &table_projections[table_name];
        // A projection path into a key attribute comes ahead of the key
        // checks (measured 2026-12-12).
        refuse_read_path_into_key(roots, key_info, false)?;
        for key in ka.keys.iter().flatten() {
            validate_batch_key_only(key, &key_info.key_schema, &key_info.attribute_definitions)?;
            validate_key_sizes(key, &key_info.key_schema, &ctx.limits)?;
        }
    }

    // Tables in name order, so a request that leaves a table over leaves the
    // same one each time.
    let mut tables: Vec<_> = input.request_items.iter().zip(&key_infos).collect();
    tables.sort_by_key(|((table_name, _), _)| *table_name);
    let mut table_bytes: HashMap<&String, usize> = HashMap::new();
    let longest = input
        .request_items
        .values()
        .map(|ka| ka.keys.as_deref().map_or(0, <[_]>::len))
        .max();
    for index in 0..longest.unwrap_or(0) {
        for &((table_name, ka), key_info) in &tables {
            let keys = ka.keys.as_deref().unwrap_or_default();
            let Some(key) = keys.get(index) else {
                continue;
            };
            // Each table carries its own ConsistentRead; one derivation serves both
            // the read that reaches storage and the capacity it is charged.
            let strongly_consistent = ka.consistent_read == Some(true);
            // The first key is always read, so a call makes progress.
            let table_cut = table_bytes.get(table_name).copied().unwrap_or(0)
                >= table_bytes_budget(keys.len());
            // shortcut: a request of one table is cut by its own budget alone, as
            // 40 keys came back 17 on the service; the total cuts 16. Requests
            // of several tables with long key lists (4 tables of 10 keys, 17
            // measured) are not covered. Revisit if a measurement finds the rule.
            let total_cut = total_returned_bytes >= RESPONSE_BYTES_BUDGET
                && (input.request_items.len() > 1 || table_cut);
            if table_cut || total_cut {
                unprocessed_keys
                    .entry(table_name.clone())
                    .or_insert_with(|| KeysAndAttributes {
                        keys: Some(Vec::new()),
                        consistent_read: ka.consistent_read,
                        projection_expression: ka.projection_expression.clone(),
                        expression_attribute_names: ka.expression_attribute_names.clone(),
                        attributes_to_get: ka.attributes_to_get.clone(),
                    })
                    .keys
                    .get_or_insert_default()
                    .push(key.clone());
                // Measured 2026-12-16: a key left by the table's own budget
                // costs one minimum read (strong 673.0 for 7 read and 1 left,
                // 962.0 for 10 and 2; eventual 385.0 for 8 and 2), while a key
                // left by the request total costs nothing (16 tables of 3 keys:
                // 1536.0 for 16 read).
                if table_cut {
                    let left_rcu = capacity_helpers::read_capacity_units(0, strongly_consistent);
                    total_rcu += left_rcu;
                    *per_table_rcu.entry(table_name.clone()).or_default() += left_rcu;
                }
                continue;
            }
            let item = match ctx
                .storage
                .get_item(key_info, key, ReadOptions::new(strongly_consistent))
                .await
            {
                Ok(item) => item,
                // A throttled key is not an error for the batch: it is reported
                // back unprocessed and the loop continues. Every other storage
                // error still fails the request.
                Err(StorageError::Service(e)) if e.is_throttle() => {
                    unprocessed_keys
                        .entry(table_name.clone())
                        .or_insert_with(|| KeysAndAttributes {
                            keys: Some(Vec::new()),
                            consistent_read: ka.consistent_read,
                            projection_expression: ka.projection_expression.clone(),
                            expression_attribute_names: ka.expression_attribute_names.clone(),
                            attributes_to_get: ka.attributes_to_get.clone(),
                        })
                        .keys
                        .get_or_insert_default()
                        .push(key.clone());
                    *throttled_per_table.entry(&key_info.table_name).or_default() += 1;
                    throttled_keys += 1;
                    if first_throttle.is_none() {
                        first_throttle = Some(e);
                    }
                    continue;
                }
                Err(e) => return Err(storage_err_to_dynamo(e)),
            };
            // An absent key is charged the minimum read (0.5 eventually
            // consistent, 1.0 strongly consistent) and keeps its table in
            // ConsumedCapacity, as GetItem does (measured 2026-10-24: one
            // absent key 0.5, two 1.0, one hundred 50.0, ConsistentRead 1.0
            // each).
            let size = item.as_ref().map_or(0, item_size_bytes);
            let item_rcu = capacity_helpers::read_capacity_units(size, strongly_consistent);
            total_rcu += item_rcu;
            *per_table_rcu.entry(table_name.clone()).or_default() += item_rcu;
            // A table appears in Responses once a key of it was read, as the
            // service lists it (measured 2026-12-15: a table with every key
            // left over is absent, a table of absent keys holds []).
            let table_items = responses.entry(table_name.clone()).or_default();
            let Some(item) = item else {
                continue;
            };
            *table_bytes.entry(table_name).or_default() += size;
            total_pre_proj_bytes += size;
            returned_count += 1;
            let item = match &table_projections[table_name].0 {
                Some(projection) => projection.apply(&item),
                None => item,
            };
            // The request total counts the item as returned, the table's
            // budget counts it as read (measured 2026-12-16: 48 of 48 with
            // ProjectionExpression `pk` over 16 tables, 16 or 17 of 40 in one).
            total_returned_bytes += item_size_bytes(&item);
            table_items.push(item);
        }
    }

    // Each table's throttled keys count as one range (`read_throttle_events`).
    for (table_name, keys) in throttled_per_table {
        *throttled_tables.entry(table_name.clone()).or_default() += read_throttle_events(keys);
    }

    // No key of any table could be read: the call fails with the first
    // throttle error (API Reference; measured 2026-11-24, 24 of 24
    // all-throttled batches answered 400, and 2026-12-05, 30 of 30 with one
    // table). "First" is the first throttled key of the loop above, which
    // reads key 0 of each table in name order, then key 1, and so on; with
    // tables of different billing modes either error class can come out. The service
    // answered such a batch once (2026-12-05) with the provisioned class and
    // one reason per table.
    if let Some(e) = first_throttle
        && throttled_keys == total_keys
    {
        return Err(e);
    }

    let consumed_capacity = capacity_helpers::batch_read_capacity(
        input.return_consumed_capacity,
        per_table_rcu.iter().map(|(t, cu)| (t.as_str(), *cu)),
    );

    // Per-item RCU already accumulated above (M-1: DynamoDB rounds per item, then sums).
    let rcu = total_rcu;

    let output = BatchGetItemOutput {
        responses,
        unprocessed_keys,
        consumed_capacity,
    };
    let body = serialize_output(&output)?;
    Ok(DispatchResult {
        body,
        metrics: DispatchMetrics {
            read_capacity_units: rcu,
            returned_item_count: returned_count,
            returned_bytes: total_pre_proj_bytes as u64,
            throttled_tables: std::mem::take(throttled_tables),
            ..Default::default()
        },
    })
}

/// `body` with each key value `{"NULL": false}` made `{"NULL": true}`, so the
/// duplicate key loop refuses it as a key value of type NULL. The service
/// answers the two values with the same text, at the same step (measured
/// 2026-12-13), ahead of its refusal of an empty set or a set member given
/// twice (measured 2026-12-17). So beside a key value of type NULL, each such
/// set, also in an `L` or `M`, becomes an `S` of its JSON text. For a set in
/// another table the service gives either text, and this gives the NULL text.
/// shortcut: the `S` equals a string key value with the same text, so
/// `[{"pk": {"SS": []}}, {"pk": {"S": "{\"SS\":[]}"}}, {"pk": {"NULL": true}}]`
/// answers the duplicate key text where the service answers the NULL text
/// (measured 2026-12-17). An exact answer needs the duplicate key loop to know
/// which values this rewrote.
/// The faults are the values that hold `"NULL": false`, the refused sets,
/// and the values the service reads in its later pass
/// ([`holds_unreadable_value`]) that have a fault there ([`fault`]). A type
/// beside a member that is not a type descriptor has none (#980). The
/// service reads the body in its later pass beside such a value, a null key,
/// a `NULL` or `BOOL` string that it reads as a boolean, or a `B` text that
/// only its second reading decodes ([`second_reading`]). Then the first fault
/// in the order the service reads the key values ([`hash_map_order`] for
/// tables and key members) stays, the others become readable, and the
/// returned flag is set, as the service answers that fault and refuses no
/// key value of type NULL (measured 2026-12-15, 2026-12-17 and 2027-01-01).
/// A kept fault that holds `"NULL": false` beside another member, or whose
/// [`fault`] is the one of `{"NULL": false}`, such as
/// `{"L": [{"NULL": false, "S": "a"}]}`, becomes `{"NULL": false}`, whose
/// text the service gives it beside `"S": "a"` or `"X": "1"` (measured
/// 2027-01-01). shortcut: beside a member with a fault of its own, such as
/// `"NS": []`, the service names that fault. The deserializer reads
/// the body as written, so it refuses a value of the wrong JSON type, a null
/// key and a string `NULL` or `BOOL` (#984) where the body writes them.
/// Inside an `L` or `M`, `{"NULL": false}` stays (#2143).
fn null_false_keys_as_null(body: Cow<'_, Value>) -> (Cow<'_, Value>, bool) {
    let null_false = |value: &Value| value.get("NULL") == Some(&Value::Bool(false));
    // A shallow scan, which reads no `L` or `M`, finds a body with no top-level
    // key value of type NULL. That body stays as it is, and a borrowed body
    // is not copied.
    if !key_values(&body["RequestItems"])
        .any(|value| value.get("NULL").is_some_and(Value::is_boolean))
    {
        return (body, false);
    }
    let mut body = body.into_owned();
    // One walk classifies each key value once. `values` holds the faults and
    // the other values of the later pass in the order the service reads them,
    // each with whether it is a fault and whether a refused set is its only
    // fault.
    let mut values = Vec::new();
    let mut keep_first = false;
    if let Some(tables) = body.get_mut("RequestItems").and_then(Value::as_object_mut) {
        for (_, table) in hash_map_order(tables.iter_mut()) {
            let keys = table.get_mut("Keys").and_then(Value::as_array_mut);
            for key in keys.into_iter().flatten() {
                keep_first |= key.is_null();
                let Some(key) = key.as_object_mut() else {
                    continue;
                };
                let mut members = Vec::with_capacity(key.len());
                let mut rewrite = false;
                for (name, value) in key.iter_mut() {
                    let later = holds_unreadable_value(value);
                    keep_first = keep_first
                        || later
                        || holds(value, boolean_string)
                        || holds(value, second_reading);
                    let set = !later && holds(value, refused_set);
                    let is_fault = null_false(value) || set || (later && fault(value).is_some());
                    rewrite |= is_fault || later;
                    members.push((name, (is_fault || later, is_fault, set, value)));
                }
                // Only the members of a key that holds one of these values
                // need the service's order.
                if rewrite {
                    values.extend(
                        hash_map_order(members)
                            .into_iter()
                            .filter(|(_, (rewrite, ..))| *rewrite)
                            .map(|(_, (_, is_fault, set, value))| (is_fault, set, value)),
                    );
                }
            }
        }
    }
    let mut keep = keep_first;
    for (is_fault, set, value) in values {
        if is_fault && keep {
            keep = false;
            let null_false_form = serde_json::json!({ "NULL": false });
            if null_false(value) || fault(value) == fault(&null_false_form) {
                *value = null_false_form;
            }
        } else if set {
            make_sets_readable(value);
        } else if is_fault {
            *value = null_value();
        } else {
            make_readable(value);
        }
    }
    (Cow::Owned(body), keep_first)
}

/// Whether `leaf` holds for a type descriptor and its payload in `value`, or
/// in a value an `L` or `M` in it holds.
fn holds(value: &Value, leaf: fn(&str, &Value) -> bool) -> bool {
    value
        .as_object()
        .into_iter()
        .flatten()
        .any(|(tag, payload)| match (tag.as_str(), payload) {
            ("L", Value::Array(items)) => items.iter().any(|item| holds(item, leaf)),
            ("M", Value::Object(members)) => members.values().any(|member| holds(member, leaf)),
            _ => leaf(tag, payload),
        })
}

/// An empty `SS`, `NS` or `BS`, or one that holds a member twice.
fn refused_set(tag: &str, payload: &Value) -> bool {
    matches!(tag, "SS" | "NS" | "BS")
        && payload.as_array().is_some_and(|set| is_set_fault(tag, set))
}

/// A `NULL` or `BOOL` given as a JSON string that the service reads as a
/// boolean ([`reads_as_boolean`]). The service refuses any other string with
/// `SerializationException` ahead of the other faults, as the deserializer
/// does (measured 2027-01-01).
fn boolean_string(tag: &str, payload: &Value) -> bool {
    matches!(tag, "NULL" | "BOOL") && payload.as_str().is_some_and(reads_as_boolean)
}

/// A `B` text or `BS` member that the standard decoder refuses and the
/// service's second reading decodes, such as `_w==` (see [`decode_base64`]).
fn second_reading(tag: &str, payload: &Value) -> bool {
    let second = |text: &str| !reads_unpadded(text) && decode_base64(text).is_ok();
    match (tag, payload) {
        ("B", Value::String(text)) => second(text),
        ("BS", Value::Array(set)) => set.iter().filter_map(Value::as_str).any(second),
        _ => false,
    }
}

/// `value` with each set that [`refused_set`] marks made an `S` of the set's
/// JSON text. A value of the wrong JSON type beside the set stays as it is.
fn make_sets_readable(value: &mut Value) {
    let Some(map) = value.as_object_mut() else {
        return;
    };
    if let Some(Value::Array(items)) = map.get_mut("L") {
        items.iter_mut().for_each(make_sets_readable);
    } else if let Some(Value::Object(members)) = map.get_mut("M") {
        members.values_mut().for_each(make_sets_readable);
    } else if holds(value, refused_set) {
        *value = serde_json::json!({ "S": value.to_string() });
    }
}

fn serialize_key_for_dedup(key: &Item) -> Vec<u8> {
    serde_json::to_vec(key).unwrap_or_default()
}

/// The attribute values of the `Keys` of `RequestItems`, in the order the
/// deserializer reads them.
fn key_values(request_items: &Value) -> impl Iterator<Item = &Value> {
    request_items
        .as_object()
        .into_iter()
        .flat_map(serde_json::Map::values)
        .filter_map(|table| table["Keys"].as_array())
        .flatten()
        .filter_map(Value::as_object)
        .flat_map(serde_json::Map::values)
}

/// The projection of one table: its `ProjectionExpression`, or its
/// `AttributesToGet` as an expression of `#_ag<i>` placeholders with the
/// names they stand for.
fn effective_projection(
    ka: &extenddb_core::types::KeysAndAttributes,
) -> (Option<String>, HashMap<String, String>) {
    if ka.projection_expression.is_some() {
        (ka.projection_expression.clone(), HashMap::new())
    } else if let Some(attrs) = &ka.attributes_to_get {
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
    }
}

/// The `ReadThrottleEvents` the service records for `keys` throttled keys of
/// one table of a `BatchGetItem`: one event per started 16 keys.
///
/// Measured on 2026-12-05 in us-east-1 from CloudWatch per-minute sums. On a
/// provisioned table refused for its capacity, a batch of k keys recorded
/// ceil(k / 16) events in 35 of 35 minutes: 1 for 1 to 16 keys, 2 for 17 to
/// 32, 3 for 33, 4 for 50 and 7 for 100. On an on-demand table, a batch with
/// two keys in one hot key range recorded 1 (274 batches). The service counts
/// each key range of a table apart: two keys in two hot key ranges recorded 2
/// (12 refusals). ExtendDB has no key ranges, so it counts the throttled keys
/// of a table as one range, and keys that the service holds in two ranges
/// count as one. The CloudWatch metrics page says that a batch of 10 keys is
/// processed as 10 `GetItem` events; the service recorded fewer.
fn read_throttle_events(keys: usize) -> u32 {
    u32::try_from(keys.div_ceil(16)).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::read_throttle_events;

    /// `read_throttle_events` against the `ReadThrottleEvents` the service
    /// recorded for one `BatchGetItem` on 2026-12-05 (CloudWatch per-minute
    /// sums). Each row: the throttled keys of one table and the events.
    #[test]
    fn read_throttle_events_follow_the_service() {
        let rows: [(usize, u32); 20] = [
            // A provisioned table refused for its capacity (35 minutes).
            (1, 1),
            (2, 1),
            (3, 1),
            (4, 1),
            (5, 1),
            (6, 1),
            (7, 1),
            (8, 1),
            (10, 1),
            (12, 1),
            (16, 1),
            (17, 2),
            (20, 2),
            (24, 2),
            (25, 2),
            (32, 2),
            (33, 3),
            (50, 4),
            (100, 7),
            // An on-demand table: two keys in one hot key range (274 batches).
            (2, 1),
        ];
        for (keys, events) in rows {
            assert_eq!(read_throttle_events(keys), events, "{keys} keys");
        }
    }
}
