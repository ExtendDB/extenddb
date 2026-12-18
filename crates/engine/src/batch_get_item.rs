// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchGetItem` operation handler.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Projection, deep_path_roots, refuse_read_path_into_key};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    BatchGetItemInput, BatchGetItemOutput, Item, KeysAndAttributes, item_size_bytes,
};
use extenddb_core::validation::{validate_batch_key_only, validate_key_sizes};
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::request_limits;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

/// A body read by [`read_request`]: the input, the result of the total key
/// count and the result of the name walk.
type RequestRead = (
    BatchGetItemInput,
    Result<(), DynamoDbError>,
    Result<(), DynamoDbError>,
);

/// Each table's compiled projection, if any, and the roots of its paths.
type TableProjections = HashMap<String, (Option<Projection>, Vec<String>)>;

/// The checks of a `BatchGetItem` body that come ahead of the
/// `AttributesToGet` name check: the shape of the body, the table and key
/// counts (the total comes last, see `request_limits`) and the request-wide
/// parameter mix. Returns the typed input, the result of the total count,
/// which [`check_request`] reports after the rest, and the result of the name
/// walk, which the caller reports after any fault of the body.
///
/// # Errors
///
/// Returns `DynamoDbError` for the first check that fails.
pub(crate) fn read_request(
    mut body: Cow<'_, Value>,
    limits: &LimitsConfig,
) -> Result<RequestRead, DynamoDbError> {
    // An empty ExpressionAttributeNames map in a table with a bad
    // AttributesToGet name waits for the name check below. A borrowed body is
    // copied only when some table holds such a map.
    let has_empty_map = |body: &Value| {
        body.get("RequestItems")
            .and_then(Value::as_object)
            .is_some_and(|tables| {
                tables.values().any(|table| {
                    table
                        .get("ExpressionAttributeNames")
                        .and_then(Value::as_object)
                        .is_some_and(serde_json::Map::is_empty)
                })
            })
    };
    if has_empty_map(&body)
        && let Some(tables) = body
            .to_mut()
            .get_mut("RequestItems")
            .and_then(Value::as_object_mut)
    {
        for table in tables.values_mut() {
            crate::attributes_to_get::defer_empty_names_map(table, |list| {
                crate::attributes_to_get::check_raw(list, limits).is_err()
            });
        }
    }
    // The table and key counts: RequestItems not empty, at most 100 tables,
    // at most 100 keys per table, at least one key per table, and the total,
    // which comes last, below. The server runs them before authorization.
    let (bounds, total) = request_limits::raw_checks("BatchGetItem", &body);
    // Over the total, the deserializer's refusal answers as
    // `request_limits::over_total` says. The keys are read again here,
    // because the read below moves an owned body. Within the total the
    // service reads a key without its padding.
    let reread = total
        .is_err()
        .then(|| request_limits::reread_fault(key_values(&body["RequestItems"])))
        .flatten();
    let input: BatchGetItemInput = request_limits::read(body).map_err(|fault| match &total {
        Err(count) => request_limits::over_total("BatchGetItem", fault, &bounds, count, reread),
        Ok(()) => fault,
    })?;
    bounds?;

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

    let names = refuse_bad_attributes_to_get_names(&input.request_items, limits);
    Ok((input, total, names))
}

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
    let (input, total, names) = read_request(body, limits)?;
    names?;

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
        let mut seen_keys: HashSet<Vec<u8>> = HashSet::with_capacity(ka.keys.len());
        for key in &ka.keys {
            if !seen_keys.insert(serialize_key_for_dedup(key)) {
                return Err(DynamoDbError::ValidationException(
                    "Provided list of item keys contains duplicates".to_owned(),
                ));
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
    for table_name in table_names {
        let keys = &input.request_items[table_name].keys;
        extenddb_core::validation::number::operations::batch_get_keys(keys)?;
    }

    extenddb_core::validation::table_name_length::validate_request_items_keys(
        "BatchGetItem",
        input.request_items.keys(),
        limits,
    )?;

    total?;
    Ok((input, table_projections))
}

/// Handle a `BatchGetItem` request.
///
/// Reads items from one or more tables by primary key. Each table's keys are
/// fetched individually via `get_item`. `DynamoDB` limits: max 100 keys total,
/// max 16 MB response size.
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
    let total_keys: usize = input.request_items.values().map(|ka| ka.keys.len()).sum();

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
    let mut total_rcu: f64 = 0.0;
    let mut total_pre_proj_bytes: usize = 0;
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

    for ((table_name, ka), key_info) in input.request_items.iter().zip(&key_infos) {
        let (projection, roots) = &table_projections[table_name];
        let projection = projection.as_ref();
        // A projection path into a key attribute comes ahead of the key
        // checks (measured 2026-12-12).
        refuse_read_path_into_key(roots, key_info, false)?;
        // Each table carries its own ConsistentRead; one derivation serves both
        // the read that reaches storage and the capacity it is charged.
        let strongly_consistent = ka.consistent_read == Some(true);
        let read_opts = ReadOptions::new(strongly_consistent);

        let mut table_items: Vec<Item> = Vec::new();
        let mut table_unprocessed: Vec<Item> = Vec::new();
        for key in &ka.keys {
            validate_batch_key_only(key, &key_info.key_schema, &key_info.attribute_definitions)?;
            validate_key_sizes(key, &key_info.key_schema, &ctx.limits)?;

            let item = match ctx.storage.get_item(key_info, key, read_opts).await {
                Ok(item) => item,
                // A throttled key is not an error for the batch: it is reported
                // back unprocessed and the loop continues. Every other storage
                // error still fails the request.
                Err(StorageError::Service(e)) if e.is_throttle() => {
                    table_unprocessed.push(key.clone());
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
            let Some(item) = item else {
                continue;
            };
            total_pre_proj_bytes += size;
            returned_count += 1;
            let item = if let Some(projection) = projection {
                projection.apply(&item)
            } else {
                item
            };
            table_items.push(item);
        }
        // A table whose every key was throttled is left out of `Responses`
        // and, having no served read, of `ConsumedCapacity` (measured
        // 2026-12-05: 30 of 30 answers beside a served table).
        let served = table_unprocessed.len() < ka.keys.len();
        if !table_unprocessed.is_empty() {
            *throttled_tables
                .entry(key_info.table_name.clone())
                .or_default() += read_throttle_events(table_unprocessed.len());
            // The request's KeysAndAttributes with Keys reduced to the
            // unprocessed ones, in request order (the service's order is not
            // measured: its served and unprocessed lists came back in neither
            // request nor sorted order); the other fields are echoed as sent
            // (ConsistentRead and ProjectionExpression measured,
            // ExpressionAttributeNames and AttributesToGet documented).
            unprocessed_keys.insert(
                table_name.clone(),
                KeysAndAttributes {
                    keys: table_unprocessed,
                    consistent_read: ka.consistent_read,
                    projection_expression: ka.projection_expression.clone(),
                    expression_attribute_names: ka.expression_attribute_names.clone(),
                    attributes_to_get: ka.attributes_to_get.clone(),
                },
            );
        }
        if served {
            responses.insert(table_name.clone(), table_items);
        }
    }

    // No key of any table could be read: the call fails with the first
    // throttle error (API Reference; measured 2026-11-24, 24 of 24
    // all-throttled batches answered 400, and 2026-12-05, 30 of 30 with one
    // table). "First" is the request map's iteration order, so with tables of
    // different billing modes either error class can come out. The service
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

/// Refuse the first table whose `AttributesToGet` holds an empty, oversized
/// or repeated name (see [`crate::attributes_to_get`]), before any table is
/// looked up.
///
/// This runs after the request-wide `ProjectionExpression` mix and ahead of
/// every table's `ExpressionAttributeNames` usage check, also one in the same
/// table (measured in Dec 2026). With faults in several tables, the service
/// reports one of them at random from call to call (measured in Dec 2026:
/// splits from 5 of 12 to 10 of 12). This pass reports the first table in
/// name order, which is always one of the service's answers.
///
/// The name also comes ahead of a key listed twice in the same table and of an
/// empty `ExpressionAttributeNames` map in the same table (us-east-1,
/// 2026-12-11 and 2026-12-12, twice out of twice each). With the key listed
/// twice in another table, DynamoDB answers the duplicate keys or the name,
/// one or the other from call to call; this pass answers the name.
fn refuse_bad_attributes_to_get_names(
    request_items: &HashMap<String, KeysAndAttributes>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let mut table_names: Vec<&String> = request_items.keys().collect();
    table_names.sort();
    for table_name in table_names {
        if let Some(attrs) = &request_items[table_name].attributes_to_get {
            crate::attributes_to_get::check_names(attrs.iter().map(String::as_str), limits)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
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

    use super::*;
    use serde_json::json;

    fn tables(spec: &[(&str, Value)]) -> HashMap<String, KeysAndAttributes> {
        spec.iter()
            .map(|(name, ka)| {
                (
                    (*name).to_owned(),
                    serde_json::from_value(ka.clone()).expect("valid KeysAndAttributes"),
                )
            })
            .collect()
    }

    fn check(request_items: &HashMap<String, KeysAndAttributes>) -> Result<(), DynamoDbError> {
        refuse_bad_attributes_to_get_names(request_items, &LimitsConfig::default())
    }

    fn answer(request_items: &HashMap<String, KeysAndAttributes>) -> String {
        match check(request_items) {
            Err(DynamoDbError::ValidationException(msg)) => msg,
            other => panic!("expected a ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn repeats_in_two_tables_report_the_first_table_in_name_order() {
        // Each call builds a new map, and each map has its own random hash
        // seed, so a pass in map order would change its answer across calls.
        for _ in 0..200 {
            let items = tables(&[
                ("tb", json!({"Keys": [], "AttributesToGet": ["b", "b"]})),
                ("ta", json!({"Keys": [], "AttributesToGet": ["a", "a"]})),
            ]);
            assert!(answer(&items).ends_with("attribute name: a"));
        }
    }

    #[test]
    fn faults_in_two_tables_report_the_first_table_in_name_order() {
        for _ in 0..200 {
            let items = tables(&[
                ("tb", json!({"Keys": [], "AttributesToGet": ["b", "b"]})),
                ("ta", json!({"Keys": [], "AttributesToGet": ["", "a"]})),
            ]);
            assert_eq!(answer(&items), "Empty attribute name");
        }
    }

    #[test]
    fn a_repeat_is_reported_ahead_of_a_usage_fault_in_the_same_table() {
        // ExpressionAttributeNames with no ProjectionExpression beside the
        // repeat: the service answers the duplicate (measured in Dec 2026).
        let items = tables(&[(
            "ta",
            json!({"Keys": [], "ExpressionAttributeNames": {"#x": "x"},
                   "AttributesToGet": ["a", "a"]}),
        )]);
        assert!(answer(&items).ends_with("Duplicate value in attribute name: a"));
    }

    #[test]
    fn a_bad_name_comes_ahead_of_the_total_key_count() {
        // 51 keys in each of two tables: each table is under its own limit
        // and the request is over the total (#1924).
        let keys: Vec<Value> = (0..51)
            .map(|i| json!({"pk": {"S": format!("k{i}")}}))
            .collect();
        let request = |list: Value| {
            json!({"RequestItems": {
                "tab": {"Keys": keys, "AttributesToGet": list},
                "tbb": {"Keys": keys}}})
        };
        for (list, want) in [
            (
                json!(["a", "a"]),
                "One or more parameter values were invalid: Duplicate value in attribute name: a",
            ),
            (
                json!(["a", "b"]),
                "Too many items requested for the BatchGetItem call",
            ),
        ] {
            match check_request(Cow::Owned(request(list.clone())), &LimitsConfig::default()) {
                Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, want, "{list}"),
                other => panic!(
                    "{list}: expected a ValidationException, got {:?}",
                    other.err()
                ),
            }
        }
    }

    #[test]
    fn requests_without_a_bad_name_pass() {
        let items = tables(&[
            ("ta", json!({"Keys": [], "AttributesToGet": ["a", "b"]})),
            (
                "tb",
                json!({"Keys": [], "ExpressionAttributeNames": {"#x": "x"}}),
            ),
        ]);
        assert!(check(&items).is_ok());
    }
}
