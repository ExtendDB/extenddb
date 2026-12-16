// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchGetItem` operation handler.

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

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::request_limits;
use crate::serialize_output;
use crate::{DispatchMetrics, DispatchResult};

/// The checks of a `BatchGetItem` body that come ahead of the
/// `AttributesToGet` name check: the shape of the body, the table and key
/// counts and the request-wide parameter mix. Returns the typed input and the
/// result of the name walk, which the caller reports after any fault of the
/// body.
pub(crate) fn read_request(
    mut body: Value,
    limits: &LimitsConfig,
) -> Result<(BatchGetItemInput, Result<(), DynamoDbError>), DynamoDbError> {
    // An empty ExpressionAttributeNames map in a table with a bad
    // AttributesToGet name waits for the name check below.
    if let Some(tables) = body.get_mut("RequestItems").and_then(Value::as_object_mut) {
        for table in tables.values_mut() {
            crate::attributes_to_get::defer_empty_names_map(table, |list| {
                crate::attributes_to_get::check_raw(list, limits).is_err()
            });
        }
    }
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
    Ok((input, names))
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
    let (input, names) = read_request(body, &ctx.limits)?;
    names?;

    // Validate every table's projection and duplicate keys before
    // any existence lookup (Amazon DynamoDB validates the whole request first).
    // Compiled projections are reused below; per-key schema check stays in the loop.
    let mut table_projections: HashMap<String, (Option<Projection>, Vec<String>)> = HashMap::new();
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
        &ctx.limits,
    )?;

    let mut responses: HashMap<String, Vec<Item>> = HashMap::new();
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
        for key in &ka.keys {
            validate_batch_key_only(key, &key_info.key_schema, &key_info.attribute_definitions)?;
            validate_key_sizes(key, &key_info.key_schema, &ctx.limits)?;

            let item = ctx
                .storage
                .get_item(key_info, key, read_opts)
                .await
                .map_err(storage_err_to_dynamo)?;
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
        responses.insert(table_name.clone(), table_items);
    }

    let consumed_capacity = capacity_helpers::batch_read_capacity(
        input.return_consumed_capacity,
        per_table_rcu.iter().map(|(t, cu)| (t.as_str(), *cu)),
    );

    // Per-item RCU already accumulated above (M-1: DynamoDB rounds per item, then sums).
    let rcu = total_rcu;

    let output = BatchGetItemOutput {
        responses,
        unprocessed_keys: HashMap::new(),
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

fn serialize_key_for_dedup(key: &Item) -> Vec<u8> {
    serde_json::to_vec(key).unwrap_or_default()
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
