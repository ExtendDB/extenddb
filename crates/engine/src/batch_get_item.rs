// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `BatchGetItem` operation handler.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{Projection, deep_path_roots, refuse_read_path_into_key};
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::{BatchGetItemInput, BatchGetItemOutput, Item, item_size_bytes};
use extenddb_core::validation::{validate_batch_key_only, validate_key_sizes};
use extenddb_storage::ReadOptions;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::query_key_values::is_set_fault;
use crate::query_key_values::unreadable::{null_value, unreadable};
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
    let input: BatchGetItemInput =
        serde_json::from_value(null_false_keys_as_null(body)).map_err(crate::deserialize_error)?;

    // Validate the table and key counts: RequestItems not empty, at most 100
    // tables, at most 100 keys per table and in total, at least one key per
    // table. The server runs the same checks before authorization.
    let counts: Vec<(&str, Option<usize>)> = input
        .request_items
        .iter()
        .map(|(table_name, ka)| (table_name.as_str(), Some(ka.keys.len())))
        .collect();
    request_limits::check_batch_counts("BatchGetItem", &counts)?;

    // A table name of a bad length comes ahead of the parameter, projection,
    // duplicate key, NULL key and number checks of every table (measured
    // 2026-12-15). The call skips an empty name, which #1119 covers.
    extenddb_core::validation::table_name_length::validate_request_items_keys(
        "BatchGetItem",
        input.request_items.keys(),
        &ctx.limits,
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
            // A key value of type NULL is refused as the keys are compared:
            // after a duplicate earlier in the list, and ahead of the key
            // numbers and the table lookup (measured 2026-12-13). A key that
            // repeats an earlier one was checked as that one, so this check
            // can follow the duplicate check.
            if key
                .values()
                .any(|value| matches!(value, extenddb_core::types::AttributeValue::Null))
            {
                return Err(DynamoDbError::ValidationException(
                    crate::query_key_values::NULL_VALUE.to_owned(),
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

/// `body` with each key value `{"NULL": false}` made `{"NULL": true}`, so the
/// duplicate key loop refuses it as a key value of type NULL. The service
/// answers the two values with the same text, at the same step (measured
/// 2026-12-13). That step comes ahead of the set checks of the table's keys
/// (measured 2026-12-17). So beside a key value of type NULL, each set that is
/// empty or holds a member twice, in a key value or in an `L` or `M` it holds,
/// becomes an `S` of its JSON text. The deserializer reads that `S`, and it
/// equals only the same set, so the duplicate key loop compares the keys as
/// written. The service takes the tables one at a time, in an order that
/// changes between requests, so a set in another table gets the NULL text
/// here, one of the two texts the service gives for it.
/// The service answers otherwise when a key value of any table, or a value
/// an `L` or `M` in it holds, is one it cannot read as one type, when a key is
/// a JSON null, and when a `NULL` or `BOOL` is a string (measured 2026-12-15).
/// Then it gives the deserializer's text for the first of the values it
/// cannot read, the sets it refuses and the `{"NULL": false}` values, in the
/// order it reads them: the tables and the members of a key in
/// [`hash_map_order`], the keys in list order. So that first value stays as
/// it is, the other sets become `S` values, and the other values become
/// `{"NULL": true}`. A body with no key value of type NULL stays as it is, as
/// on `main`. The deserializer reads the rest of the body as written, so a value
/// of the wrong JSON type is refused where the body writes it, as the service
/// refuses it while it reads the JSON. The deserializer also refuses a null
/// key and a string `NULL` or `BOOL` where the body writes them, as on `main`:
/// the service answers a null key with a text of its own, and reads the
/// string as a boolean (#984). Inside an `L` or `M`, `{"NULL": false}` stays
/// as it is, and the deserializer refuses it. #2143 covers its order against
/// the other key faults.
fn null_false_keys_as_null(mut body: Value) -> Value {
    let null_false = |value: &Value| value.get("NULL") == Some(&Value::Bool(false));
    // A shallow scan, which reads no `L` or `M`, finds a body with no top-level
    // key value of type NULL. That body stays as it is.
    let any_null = body
        .get("RequestItems")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|tables| tables.values())
        .filter_map(|table| table.get("Keys").and_then(Value::as_array))
        .flatten()
        .filter_map(Value::as_object)
        .flat_map(|key| key.values())
        .any(|value| value.get("NULL").is_some_and(Value::is_boolean));
    if !any_null {
        return body;
    }
    // One walk classifies each key value once. `faults` holds the values that
    // are `{"NULL": false}`, that `unreadable` marks or that hold a set the
    // deserializer refuses, in the order the service reads them, each with
    // whether such a set is its only fault.
    let mut faults = Vec::new();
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
                let mut key_fault = false;
                for (name, value) in key.iter_mut() {
                    let is_unreadable = unreadable(value);
                    keep_first = keep_first || is_unreadable || boolean_string(value);
                    let set = !is_unreadable && holds_refused_set(value);
                    let fault = null_false(value) || is_unreadable || set;
                    key_fault |= fault;
                    members.push((name, (fault, set, value)));
                }
                // Only the members of a key that holds one of these values
                // need the service's order.
                if key_fault {
                    let ordered = hash_map_order(members).into_iter();
                    faults.extend(
                        ordered
                            .filter(|(_, (fault, _, _))| *fault)
                            .map(|(_, (_, set, value))| (set, value)),
                    );
                }
            }
        }
    }
    for (set, value) in faults.into_iter().skip(usize::from(keep_first)) {
        if set {
            make_sets_readable(value);
        } else {
            *value = null_value();
        }
    }
    body
}

/// Whether `value`, or a value an `L` or `M` in it holds, is a set the
/// deserializer refuses: an empty `SS`, `NS` or `BS`, or one that holds a
/// member twice.
fn holds_refused_set(value: &Value) -> bool {
    value
        .as_object()
        .into_iter()
        .flatten()
        .any(|(tag, payload)| match (tag.as_str(), payload) {
            ("SS" | "NS" | "BS", Value::Array(members)) => is_set_fault(tag, members),
            ("L", Value::Array(items)) => items.iter().any(holds_refused_set),
            ("M", Value::Object(members)) => members.values().any(holds_refused_set),
            _ => false,
        })
}

/// `value` with each set [`holds_refused_set`] finds made an `S` of the set's
/// JSON text. A value of the wrong JSON type beside the set stays as it is.
fn make_sets_readable(value: &mut Value) {
    let Some(map) = value.as_object_mut() else {
        return;
    };
    if let Some(Value::Array(items)) = map.get_mut("L") {
        items.iter_mut().for_each(make_sets_readable);
    } else if let Some(Value::Object(members)) = map.get_mut("M") {
        members.values_mut().for_each(make_sets_readable);
    } else if holds_refused_set(value) {
        *value = serde_json::json!({ "S": value.to_string() });
    }
}

/// Whether `value`, or a value an `L` or `M` in it holds, gives `NULL` or
/// `BOOL` as a JSON string.
fn boolean_string(value: &Value) -> bool {
    value
        .as_object()
        .into_iter()
        .flatten()
        .any(|(tag, payload)| match (tag.as_str(), payload) {
            ("NULL" | "BOOL", Value::String(_)) => true,
            ("L", Value::Array(items)) => items.iter().any(boolean_string),
            ("M", Value::Object(members)) => members.values().any(boolean_string),
            _ => false,
        })
}

fn serialize_key_for_dedup(key: &Item) -> Vec<u8> {
    serde_json::to_vec(key).unwrap_or_default()
}
