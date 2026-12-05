// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchGetItem` operation handler.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::Projection;
use extenddb_core::types::{
    BatchGetItemInput, BatchGetItemOutput, Item, KeySchemaElement, KeysAndAttributes,
    hash_key_elements, item_size_bytes,
};
use extenddb_core::validation::{validate_batch_key_only, validate_key_sizes};
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::request_limits;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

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
    let input: BatchGetItemInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    // Validate the table and key counts: RequestItems not empty, at most 100
    // tables, at most 100 keys per table and in total, at least one key per
    // table. The server runs the same checks before authorization.
    let counts: Vec<(&str, Option<usize>)> = input
        .request_items
        .iter()
        .map(|(table_name, ka)| (table_name.as_str(), Some(ka.keys.len())))
        .collect();
    request_limits::check_batch_counts("BatchGetItem", &counts)?;
    // The partial-success boundary below compares against the whole request.
    let total_keys: usize = counts.iter().map(|(_, n)| n.unwrap_or(0)).sum();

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
    let mut table_projections: HashMap<String, Option<Projection>> = HashMap::new();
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

        let (effective_proj_str, extra_proj_names) = if ka.projection_expression.is_some() {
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
        };

        let parsed_projection = if let Some(ref proj_str) = effective_proj_str {
            Some(crate::expression_helpers::parse_projection_expr(
                proj_str,
                &ctx.limits,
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
            Some(ref paths) => Some(Projection::compile(
                paths,
                &maps,
                ka.projection_expression.is_some(),
            )?),
            None => None,
        };
        // Then reject ExpressionAttributeNames entries the projection never
        // references, matching Amazon DynamoDB. Scoped to a user-supplied
        // ProjectionExpression.
        if ka.projection_expression.is_some()
            && let Some(ref paths) = parsed_projection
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

        table_projections.insert(table_name.clone(), projection);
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
    let mut per_table_rcu: HashMap<String, f64> = HashMap::new();

    for (table_name, ka) in &input.request_items {
        let key_info = ctx
            .table_key_info_uncached(table_name)
            .await
            .map_err(storage_err_to_dynamo)?;

        let projection = table_projections.get(table_name).and_then(Option::as_ref);

        let mut table_items: Vec<Item> = Vec::new();
        let mut table_unprocessed: Vec<Item> = Vec::new();
        let mut table_ranges: Vec<Option<String>> = Vec::new();
        for key in &ka.keys {
            validate_batch_key_only(key, &key_info.key_schema, &key_info.attribute_definitions)?;
            validate_key_sizes(key, &key_info.key_schema, &ctx.limits)?;

            let fetched = match ctx.storage.get_item(&key_info, key).await {
                Ok(fetched) => fetched,
                // A throttled key is not an error for the batch: it is reported
                // back unprocessed and the loop continues. Every other storage
                // error still fails the request.
                Err(StorageError::Service(e)) if e.is_throttle() => {
                    table_ranges
                        .push(names_key_range(&e).then(|| key_range(&key_info.key_schema, key)));
                    table_unprocessed.push(key.clone());
                    throttled_keys += 1;
                    if first_throttle.is_none() {
                        first_throttle = Some(e);
                    }
                    continue;
                }
                Err(e) => return Err(storage_err_to_dynamo(e)),
            };
            if let Some(item) = fetched {
                let size = item_size_bytes(&item);
                let strongly_consistent = ka.consistent_read == Some(true);
                let item_rcu = capacity_helpers::read_capacity_units(size, strongly_consistent);
                total_rcu += item_rcu;
                *per_table_rcu.entry(table_name.clone()).or_default() += item_rcu;
                total_pre_proj_bytes += size;
                returned_count += 1;
                let item = if let Some(projection) = projection {
                    projection.apply(&item)
                } else {
                    item
                };
                table_items.push(item);
            }
        }
        // A table whose every key was throttled is left out of `Responses`
        // and, having no served read, of `ConsumedCapacity` (measured
        // 2026-12-05: 30 of 30 answers beside a served table).
        let served = table_unprocessed.len() < ka.keys.len();
        if !table_ranges.is_empty() {
            *throttled_tables
                .entry(key_info.table_name.clone())
                .or_default() += read_throttle_events(table_ranges);
        }
        if !table_unprocessed.is_empty() {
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

/// The `ReadThrottleEvents` the service records for the throttled keys of one
/// table of a `BatchGetItem`, from the key range of each key: one event per
/// started 16 keys of each range. The keys whose throttle named no key range
/// (`None`) count as one range, the whole table.
///
/// Measured on 2026-12-05 in us-east-1 from CloudWatch per-minute sums. On a
/// provisioned table refused for its capacity, a batch of k keys recorded
/// ceil(k / 16) events in 35 of 35 minutes: 1 for 1 to 16 keys, 2 for 17 to
/// 32, 3 for 33, 4 for 50 and 7 for 100. On an on-demand table, a batch of
/// two keys in two hot key ranges recorded 2, and two keys in one range
/// recorded 1. The CloudWatch metrics page says that a batch of 10 keys is
/// processed as 10 `GetItem` events; the service recorded fewer.
fn read_throttle_events<R: Ord>(ranges: impl IntoIterator<Item = Option<R>>) -> u32 {
    let mut keys: BTreeMap<Option<R>, u32> = BTreeMap::new();
    for range in ranges {
        *keys.entry(range).or_default() += 1;
    }
    keys.values().map(|n| n.div_ceil(16)).sum()
}

/// Whether a throttle error names a key range (a hot key): a reason with the
/// `KeyRangeThroughputExceeded` limit. Any other throttle (the table's
/// capacity, an on-demand cap, an account limit, or no reasons list) is a
/// throttle of the whole table.
fn names_key_range(error: &DynamoDbError) -> bool {
    error.throttling_reasons().is_some_and(|reasons| {
        reasons
            .iter()
            .any(|r| r.reason.ends_with("KeyRangeThroughputExceeded"))
    })
}

/// The key range of `key`, a key of a table with `key_schema`: its partition
/// key value, as JSON text. ExtendDB has no key ranges of its own; the
/// partition key value is the unit of the server's per-partition throttle
/// bucket.
fn key_range(key_schema: &[KeySchemaElement], key: &Item) -> String {
    let values: Vec<_> = hash_key_elements(key_schema)
        .iter()
        .map(|e| key.get(&e.attribute_name))
        .collect();
    serde_json::to_string(&values).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use extenddb_core::types::{AttributeValue, Item, KeySchemaElement, KeyType};

    use super::{key_range, read_throttle_events};

    /// Keys with one partition key value share a key range, whatever their
    /// sort key.
    #[test]
    fn a_key_range_is_the_partition_key_value() {
        let schema = [("pk", KeyType::Hash), ("sk", KeyType::Range)].map(|(name, key_type)| {
            KeySchemaElement {
                attribute_name: name.to_owned(),
                key_type,
            }
        });
        let key = |pk: &str, sk: &str| {
            Item::from([
                ("pk".to_owned(), AttributeValue::S(pk.to_owned())),
                ("sk".to_owned(), AttributeValue::S(sk.to_owned())),
            ])
        };
        let range = |pk, sk| key_range(&schema, &key(pk, sk));
        assert_eq!(range("a", "1"), range("a", "2"));
        assert_ne!(range("a", "1"), range("b", "1"));
    }

    /// `read_throttle_events` against the `ReadThrottleEvents` the service
    /// recorded for one `BatchGetItem` per minute on 2026-12-05 (CloudWatch
    /// sums). Each row: the throttled keys as (key range, keys in it), `None`
    /// for a throttle of the whole table, and the events the service recorded.
    #[test]
    fn read_throttle_events_follow_the_service() {
        type Row = (&'static [(Option<&'static str>, usize)], u32);
        let rows: [Row; 21] = [
            // A provisioned table refused for its capacity (35 minutes).
            (&[(None, 1)], 1),
            (&[(None, 2)], 1),
            (&[(None, 3)], 1),
            (&[(None, 4)], 1),
            (&[(None, 5)], 1),
            (&[(None, 6)], 1),
            (&[(None, 7)], 1),
            (&[(None, 8)], 1),
            (&[(None, 10)], 1),
            (&[(None, 12)], 1),
            (&[(None, 16)], 1),
            (&[(None, 17)], 2),
            (&[(None, 20)], 2),
            (&[(None, 24)], 2),
            (&[(None, 25)], 2),
            (&[(None, 32)], 2),
            (&[(None, 33)], 3),
            (&[(None, 50)], 4),
            (&[(None, 100)], 7),
            // An on-demand table: two hot key ranges, and two keys of one range.
            (&[(Some("hot"), 1), (Some("other"), 1)], 2),
            (&[(Some("hot"), 2)], 1),
        ];
        for (ranges, events) in rows {
            let keys = ranges
                .iter()
                .flat_map(|(range, n)| std::iter::repeat_n(*range, *n));
            assert_eq!(read_throttle_events(keys), events, "{ranges:?}");
        }
    }
}
