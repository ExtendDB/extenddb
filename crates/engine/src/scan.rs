// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `Scan` operation handler.

use std::collections::HashMap;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    ExpressionKind, ExpressionMaps, Projection, deep_path_roots, expression_paths,
    refuse_read_path_into_key,
};
use extenddb_core::types::{
    IndexType, ProjectionType, ScanInput, ScanOutput, Select, TableKeyInfo,
    VECTOR_INDEX_BACKFILLING_SCAN_PREFIX, VECTOR_INDEX_SCAN_NOT_SUPPORTED,
};
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::expression_helpers::build_expression_maps;
use crate::index_helpers::{
    VectorIndexReadRefusal, classify_unresolved_index_read, combined_lek_key_schema,
    index_read_result, unresolved_index_error,
};
use crate::legacy_filter::desugar_filter;
use crate::read_helpers::{PostRead, read_page};
use crate::serialize_output;
use crate::start_key::validate_scan_exclusive_start_key;
use crate::{DispatchMetrics, DispatchResult};

/// The checks of a `Scan` body that come ahead of the `AttributesToGet` name
/// check: the enum fields, the shape of the body, the range checks and the
/// table ARN length. Returns the typed input and the result of the name walk,
/// which the caller reports after any fault of the body.
pub(crate) fn read_request(
    mut body: Value,
    limits: &extenddb_core::limits::LimitsConfig,
) -> Result<(ScanInput, Result<(), DynamoDbError>), DynamoDbError> {
    // Pre-scanned before typed deserialization. Scan AGGREGATES its invalid
    // enums with Select's clause ahead of ReturnConsumedCapacity's, the
    // opposite of Query on both counts (Query stops at the first, RCC-first).
    // Measured 2026-08-24 (us-east-1): both invalid answers "2 validation
    // errors detected: ... 'select' ...; ... 'returnConsumedCapacity' ...".
    // An empty, oversized or repeated AttributesToGet name comes ahead of an
    // invalid Select and after an invalid ReturnConsumedCapacity (measured in
    // Dec 2026), so an invalid Select is dropped from the body for such a
    // list; the name check below then refuses the request. With both enums
    // invalid beside such a list DynamoDB answered the one
    // returnConsumedCapacity error (us-east-1, 2026-12-11 and 2026-12-12).
    let names = crate::attributes_to_get::check_raw(&body, limits);
    crate::expression_helpers::empty::defer_select(&mut body, names.is_err());
    crate::validate_enum_fields(
        &body,
        &[
            crate::EnumField {
                json_name: "Select",
                valid: &[
                    "SPECIFIC_ATTRIBUTES",
                    "COUNT",
                    "ALL_ATTRIBUTES",
                    "ALL_PROJECTED_ATTRIBUTES",
                ],
                clause: crate::EnumClause::Named("select"),
            },
            crate::EnumField {
                json_name: "ReturnConsumedCapacity",
                valid: &["INDEXES", "TOTAL", "NONE"],
                clause: crate::EnumClause::Named("returnConsumedCapacity"),
            },
        ],
    )?;
    // An empty ExpressionAttributeNames map waits for the name check below.
    crate::attributes_to_get::defer_empty_names_map(&mut body, |_| names.is_err());
    let input: ScanInput = serde_json::from_value(body).map_err(crate::deserialize_error)?;
    validate_scan_ranges(&input)?;
    extenddb_core::validation::table_name_length::validate_table_arn_length(&input.table_name)?;
    Ok((input, names))
}

/// Handle a `Scan` request.
///
/// Reads all items from the table (or segment), applies `FilterExpression`
/// post-read, applies `ProjectionExpression`, and enforces the 1 MB limit.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
#[allow(clippy::cast_possible_wrap)] // item counts won't exceed i64::MAX
pub async fn handle_scan(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    let (input, names) = read_request(body, &ctx.limits)?;

    // Limit and the Segment range checks come first (in `read_request`), then
    // the Filter and Projection expressions and the Segment pairing checks,
    // all before the existence check; index resolution, the Select checks
    // that need the index and the key checks stay after it.

    // --- Legacy vs expression mutual exclusivity checks ---
    let has_fe = input.filter_expression.is_some();
    let has_sf = input.scan_filter.as_ref().is_some_and(|m| !m.is_empty());
    let has_pe = input.projection_expression.is_some();
    let has_atg = input
        .attributes_to_get
        .as_ref()
        .is_some_and(|a| !a.is_empty());
    let has_cond_op = input.conditional_operator.is_some();

    // The range checks on Limit, Segment and TotalSegments ran in
    // `read_request`: they are parameter-level checks the service runs ahead
    // of every expression check (measured 2026-10-14: a Scan with an
    // undefined filter value and Limit 0 reports the limit; see
    // `validate_scan_ranges`). That Segment and TotalSegments go together, and
    // Segment is below TotalSegments, is checked after the expressions (see
    // below).

    // An empty, oversized or repeated AttributesToGet name comes after the
    // Limit and Segment range checks and ahead of the parameter mix, the
    // ExpressionAttributeNames and ExpressionAttributeValues usage checks and
    // both ConditionalOperator checks. DynamoDB answered the name for each
    // mix of a FilterExpression (valid, not parsing, with an undefined value,
    // or empty), of ScanFilter with ProjectionExpression or FilterExpression,
    // of ConditionalOperator with ProjectionExpression, and of
    // ProjectionExpression with FilterExpression (us-east-1, 2026-12-11 and
    // 2026-12-12; the first rows in Dec 2026).
    names?;

    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("AttributesToGet", has_atg),
            ("ScanFilter", has_sf),
            ("ConditionalOperator", has_cond_op),
        ],
        &[
            ("ProjectionExpression", has_pe),
            ("FilterExpression", has_fe),
        ],
    )?;
    // Values over the size limit come next, ahead of an empty
    // FilterExpression (measured 2026-12-15).
    extenddb_core::expression::check_expression_values_size(
        input.expression_attribute_values.as_ref(),
        &ctx.limits,
    )?;
    // An empty FilterExpression comes next (see `expression_helpers::empty`).
    crate::expression_helpers::empty::refuse_empty_expression(
        input.filter_expression.as_deref(),
        ExpressionKind::Filter,
    )?;

    let maps = build_expression_maps(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
    );

    let has_filter_expr = input
        .filter_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    let has_proj_expr = input
        .projection_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    // No values suffix when the request's AttributeValues parse.
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        has_proj_expr || has_filter_expr,
        input.expression_attribute_values.as_ref(),
        has_filter_expr,
        &[],
    )?;

    // ConditionalOperator requires a ScanFilter with two or more conditions.
    extenddb_core::validation::validate_conditional_operator_usage(
        has_cond_op,
        input.scan_filter.as_ref().map_or(0, HashMap::len),
    )?;

    // Parse FilterExpression or desugar legacy ScanFilter. The expression
    // form runs the service's ordered semantic walk (references, functions,
    // operand types) here, ahead of the projection, the unused check, and the
    // table lookup, so an undefined `:q` is a request error even when no row
    // would be evaluated (measured 2026-10-14 on an empty table). A legacy
    // ScanFilter skips the parser; desugar_filter checks each
    // ComparisonOperator against its value count and types with the service's
    // messages, still before any row is read.
    let (filter, filter_maps) =
        if let Some(sf) = input.scan_filter.as_ref().filter(|sf| !sf.is_empty()) {
            let cond_op = input.conditional_operator.unwrap_or_default();
            let (expr, fmaps) = desugar_filter(sf, cond_op)?;
            (Some(expr), Some(fmaps))
        } else {
            match input.filter_expression.as_deref() {
                Some(expr) => (
                    Some(crate::expression_helpers::parse_condition_checked(
                        expr,
                        &maps,
                        &ctx.limits,
                        true,
                        ExpressionKind::Filter,
                    )?),
                    None,
                ),
                None => (None, None),
            }
        };

    // The operator count of a FilterExpression comes after its references and
    // operand types, which `parse_condition_checked` checked above, and before
    // the projection, the unused placeholder check and the table lookup
    // (measured 2026-10-25 and 2026-11-19: the count beats an unused value, a
    // missing table and an unknown IndexName, and an undefined placeholder or
    // an operand of the wrong type beats the count). A legacy ScanFilter of
    // 160 conditions is accepted (measured 2026-10-25), so it is not counted.
    // The size of the filter with its names and values follows the count
    // (measured 2026-12-15).
    if filter_maps.is_none()
        && let Some(ref f) = filter
        && let Some(text) = input.filter_expression.as_deref()
    {
        extenddb_core::expression::validate_operator_count(
            f,
            ExpressionKind::Filter,
            ctx.limits.max_expression_operators,
        )?;
        extenddb_core::expression::check_resolved_expression_size(
            text,
            &maps,
            ExpressionKind::Filter,
            &ctx.limits,
        )?;
    }

    // Parse ProjectionExpression or desugar legacy AttributesToGet
    let (effective_projection_str, extra_proj_names) = if input.projection_expression.is_some() {
        (input.projection_expression.clone(), HashMap::new())
    } else if let Some(ref attrs) = input.attributes_to_get {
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

    let projection = if let Some(ref proj_str) = effective_projection_str {
        Some(crate::expression_helpers::parse_projection_expr(
            proj_str,
            &ctx.limits,
        )?)
    } else {
        None
    };

    // Compile once: resolves #names and rejects overlapping paths. Overlap
    // rejection is scoped to a user-supplied ProjectionExpression.
    let compiled_projection = match projection {
        Some((ref paths, ref list_index)) => {
            let mut names = maps.names.clone();
            for (k, v) in &extra_proj_names {
                let stripped = k.strip_prefix('#').unwrap_or(k);
                names.insert(stripped.to_owned(), v.clone());
            }
            let proj_maps = ExpressionMaps::new(names, HashMap::new());
            Some(Projection::compile(
                paths,
                list_index.as_deref(),
                &proj_maps,
                input.projection_expression.is_some(),
            )?)
        }
        None => None,
    };

    // Validate Select vs ProjectionExpression and index requirements (shared
    // with Query so both reject the same combinations identically).
    extenddb_core::validation::validate_select_projection(
        input.select,
        input
            .projection_expression
            .as_deref()
            .is_some_and(|s| !s.is_empty()),
        input
            .attributes_to_get
            .as_ref()
            .is_some_and(|a| !a.is_empty()),
        input.index_name.is_some(),
        extenddb_core::validation::IS_SCAN,
    )?;

    // Validate unused expression attributes
    {
        let exprs: Vec<&extenddb_core::expression::Expr> = filter.iter().collect();
        let mut extra_names = std::collections::HashSet::new();
        if let Some((ref proj, _)) = projection {
            for path in proj {
                for el in path {
                    if let extenddb_core::expression::PathElement::Attribute(name) = el
                        && let Some(ref_name) = name.strip_prefix('#')
                    {
                        extra_names.insert(ref_name.to_owned());
                    }
                }
            }
        }
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &[],
            &extra_names,
            &std::collections::HashSet::new(),
        )?;
    }

    // Segment and TotalSegments go together, and Segment is below
    // TotalSegments. The service checks this after the expressions and the
    // unused names and values, and before the table lookup (measured
    // 2026-10-27: an undefined filter value is reported ahead of a Segment
    // with no TotalSegments, which is reported ahead of a missing table).
    // DynamoDB returns a different message per direction.
    match (input.segment, input.total_segments) {
        (Some(_), None) => {
            return Err(DynamoDbError::ValidationException(
                "The TotalSegments parameter is required but was not present in the request when Segment parameter is present"
                    .to_owned(),
            ));
        }
        (None, Some(_)) => {
            return Err(DynamoDbError::ValidationException(
                "The Segment parameter is required but was not present in the request when parameter TotalSegments is present"
                    .to_owned(),
            ));
        }
        (Some(seg), Some(total)) if seg >= total => {
            return Err(DynamoDbError::ValidationException(format!(
                "The Segment parameter is zero-based and must be less than parameter TotalSegments: \
                 Segment: {seg} is not less than TotalSegments: {total}"
            )));
        }
        _ => {}
    }

    // P118: Fetch key_info first so we can use table_id for index lookup.
    let key_info = ctx
        .table_key_info(&input.table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    // GSI/LSI: resolve index metadata if scanning a secondary index.
    // Uses table_id from pre-fetched key_info to skip redundant table lookup (P118 #4).
    // A vector index is not a row in the `indexes` catalog, so a not-found
    // result is re-resolved against the vector index metadata before the
    // name is treated as absent. A vector index is searched only via the
    // vector search API, never scanned; the refusal fires here, before the
    // ConsistentRead check (measured 2026-08-20; Query is the opposite order).
    let index_info = match input.index_name {
        Some(ref idx_name) => {
            match ctx
                .storage
                .index_info_by_table_id(&key_info.table_id, idx_name)
                .await
            {
                // Defense in depth: no in-tree backend stores a vector index in
                // `indexes`, but if one ever surfaces here it must be refused,
                // not sent down the GSI/LSI data path.
                Ok(info) if info.index_type == IndexType::Vector => {
                    return Err(DynamoDbError::ValidationException(
                        VECTOR_INDEX_SCAN_NOT_SUPPORTED.to_owned(),
                    ));
                }
                Ok(info) => Some(info),
                Err(err @ StorageError::IndexNotFound(_)) => {
                    return Err(
                        match classify_unresolved_index_read(ctx, &key_info, idx_name).await? {
                            VectorIndexReadRefusal::NotFound => storage_err_to_dynamo(
                                unresolved_index_error(ctx, &key_info, err).await,
                            ),
                            VectorIndexReadRefusal::Backfilling => {
                                DynamoDbError::ValidationException(format!(
                                    "{VECTOR_INDEX_BACKFILLING_SCAN_PREFIX}{idx_name}"
                                ))
                            }
                            VectorIndexReadRefusal::NotSupported => {
                                DynamoDbError::ValidationException(
                                    VECTOR_INDEX_SCAN_NOT_SUPPORTED.to_owned(),
                                )
                            }
                        },
                    );
                }
                Err(err) => return Err(storage_err_to_dynamo(err)),
            }
        }
        None => None,
    };

    // ConsistentRead is not supported on GSI scans (tenet 1: fidelity).
    if input.consistent_read == Some(true)
        && let Some(ref idx) = index_info
        && idx.index_type == IndexType::Gsi
    {
        return Err(DynamoDbError::ValidationException(
            "Consistent reads are not supported on global secondary indexes".to_owned(),
        ));
    }

    // Select=ALL_ATTRIBUTES requires an ALL-projection GSI (shared with Query).
    if let Some(ref idx) = index_info {
        extenddb_core::validation::validate_all_attributes_index_support(
            input.select,
            idx.index_type == IndexType::Gsi,
            idx.projection.projection_type == ProjectionType::All,
            &idx.index_name,
        )?;
    }

    // For index scans, build a key_info that reflects the index's key schema.
    let scan_key_info = if let Some(ref idx) = index_info {
        TableKeyInfo {
            table_name: key_info.table_name.clone(),
            account_id: key_info.account_id.clone(),
            table_id: key_info.table_id.clone(),
            key_schema: idx.key_schema.clone(),
            base_key_schema: key_info.key_schema.clone(),
            attribute_definitions: key_info.attribute_definitions.clone(),
            has_lsi: key_info.has_lsi,
            global_secondary_indexes: key_info.global_secondary_indexes.clone(),
            local_secondary_indexes: key_info.local_secondary_indexes.clone(),
            stream_specification: None, // Scans don't capture stream records
            vector_indexes: key_info.vector_indexes.clone(),
            creation_date_time: key_info.creation_date_time,
        }
    } else {
        key_info.clone()
    };

    // A projection path, then a filter path, into a key attribute of the
    // table or of the index scanned (measured 2026-12-12).
    let key_paths = projection
        .iter()
        .flat_map(|(paths, _)| paths)
        .map(Vec::as_slice)
        .chain(filter.iter().flat_map(expression_paths));
    refuse_read_path_into_key(&deep_path_roots(key_paths, &maps)?, &scan_key_info, false)?;

    // Validate Select vs ProjectionExpression and index requirements
    if let Some(Select::AllProjectedAttributes) = input.select
        && index_info.is_none()
    {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"
                .to_owned(),
        ));
    }
    if let Some(Select::Count) = input.select
        && effective_projection_str.is_some()
    {
        return Err(DynamoDbError::ValidationException(
            "Cannot specify the ProjectionExpression when Select is COUNT".to_owned(),
        ));
    }

    let index_proj = if matches!(input.select, Some(Select::AllProjectedAttributes)) {
        index_info.as_ref()
    } else {
        None
    };

    // Build the combined expression maps for post-read evaluation.
    let combined_maps = {
        let mut names = maps.names.clone();
        let mut values = maps.values.clone();

        if let Some(ref fm) = filter_maps {
            values.extend(fm.values.clone());
        }
        if !extra_proj_names.is_empty() {
            for (k, v) in &extra_proj_names {
                let stripped = k.strip_prefix('#').unwrap_or(k);
                names.insert(stripped.to_owned(), v.clone());
            }
        }
        ExpressionMaps::new(names, values)
    };

    // Validate ExclusiveStartKey matches the key schema
    if let Some(ref start_key) = input.exclusive_start_key {
        validate_scan_exclusive_start_key(start_key, &key_info, index_info.as_ref())?;

        // Parallel scan: the ExclusiveStartKey must belong to the segment being
        // scanned. Segment assignment is backend-private (each backend hashes or
        // partitions differently), so the backend answers membership and the
        // engine owns the refusal, uniformly across backends. Without this, a
        // LastEvaluatedKey from one segment replayed against another returns a
        // silently wrong page instead of an error. Message measured against the
        // service (us-east-1).
        if let (Some(seg), Some(total)) = (input.segment, input.total_segments) {
            let in_segment = ctx
                .storage
                .scan_key_in_segment(
                    &scan_key_info,
                    start_key,
                    seg,
                    total,
                    input.index_name.as_deref(),
                )
                .await;
            let in_segment = index_read_result(ctx, &key_info, in_segment)
                .await
                .map_err(storage_err_to_dynamo)?;
            if !in_segment {
                return Err(DynamoDbError::ValidationException(format!(
                    "The provided starting key is invalid: Invalid ExclusiveStartKey. \
                     Please use ExclusiveStartKey with correct Segment. \
                     TotalSegments: {total} Segment: {seg}"
                )));
            }
        }
    }

    // Determine which key schema to use for LastEvaluatedKey extraction.
    // For index scans the LEK carries the index key and the base table key,
    // and the same shape addresses each chunk read from storage.
    let lek_key_schema = combined_lek_key_schema(&key_info.key_schema, index_info.as_ref());

    // Read the page from storage in chunks, applying FilterExpression,
    // ProjectionExpression, and the page budget as items arrive.
    let post = PostRead {
        filter: filter.as_ref(),
        projection: compiled_projection.as_ref(),
        maps: &combined_maps,
        lek_key_schema: &lek_key_schema,
        select: input.select.as_ref(),
        index_proj,
        base_key_schema: &key_info.key_schema,
    };
    let strongly_consistent = input.consistent_read == Some(true);
    let read_opts = ReadOptions::new(strongly_consistent);
    let page = read_page(
        input.limit,
        input.exclusive_start_key.as_ref(),
        &post,
        |cursor, count| {
            let read = ctx.storage.scan_rows(
                &scan_key_info,
                Some(count),
                cursor,
                input.segment,
                input.total_segments,
                input.index_name.as_deref(),
                read_opts,
            );
            let key_info = &key_info;
            Box::pin(async move { index_read_result(ctx, key_info, read.await).await })
        },
    )
    .await?;
    let result = page.post;

    // Capacity metering: RCU based on the pre-projection size of the evaluated items.
    let pre_projection_bytes = page.evaluated_bytes;
    let rcu = capacity_helpers::read_capacity_units(pre_projection_bytes, strongly_consistent);

    let output = ScanOutput {
        items: result.items,
        count: result.count,
        scanned_count: result.scanned_count,
        last_evaluated_key: result.last_evaluated_key,
        consumed_capacity: capacity_helpers::page_read_capacity(
            input.return_consumed_capacity,
            &input.table_name,
            index_info.as_ref(),
            rcu,
        ),
    };

    let body = serialize_output(&output)?;
    #[allow(clippy::cast_sign_loss)] // count is non-negative
    Ok(DispatchResult {
        body,
        metrics: DispatchMetrics {
            read_capacity_units: rcu,
            returned_item_count: result.count as u64,
            returned_bytes: pre_projection_bytes as u64,
            index_name: input.index_name,
            ..Default::default()
        },
    })
}

/// Refuse a Limit, Segment or TotalSegments value outside its range. Each
/// field is checked when it is present, with or without its partner
/// (measured 2026-10-25 and 2026-11-23: `TotalSegments: 0` alone, or
/// `Segment: -1` alone, answers that field's range, not the missing
/// partner). For values inside the int32 range the service lists every
/// fault of one request in the order Limit, Segment, TotalSegments; this
/// check reports the first of them. A missing partner is reported by the
/// pairing check in `handle_scan`.
fn validate_scan_ranges(input: &ScanInput) -> Result<(), DynamoDbError> {
    // The service's Limit text carries neither the value nor a lower-case
    // member name, for Scan as for Query (measured 2026-10-27).
    if let Some(limit) = input.limit
        && limit < 1
    {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1".to_owned(),
        ));
    }
    if let Some(seg) = input.segment {
        if seg < 0 {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{seg}' at 'segment' failed to satisfy constraint: Member must have value greater than or equal to 0"
            )));
        }
        if seg > 999_999 {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{seg}' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 999999"
            )));
        }
    }
    if let Some(total) = input.total_segments {
        if total < 1 {
            return Err(DynamoDbError::ValidationException(
                "The parameter TotalSegments should be greater than or equal to 1".to_owned(),
            ));
        }
        if total > 1_000_000 {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{total}' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000"
            )));
        }
    }
    Ok(())
}
