// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `Query` operation handler.

use serde_json::Value;

use extenddb_core::error::{DynamoDbError, query_conditions_exceed_key_attributes};
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::expression::PathElement;
use extenddb_core::expression::key_condition_clause_count;
use extenddb_core::expression::{deep_path_roots, expression_paths, refuse_read_path_into_key};
use extenddb_core::types::{
    IndexType, KeyType, QueryOutput, Select, TableKeyInfo, VECTOR_INDEX_QUERY_NOT_SUPPORTED,
};
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::capacity_helpers;
use crate::create_table::storage_err_to_dynamo;
use crate::index_helpers::{
    VectorIndexReadRefusal, classify_unresolved_index_read, combined_lek_key_schema,
    index_read_result, unresolved_index_error, validate_query_select_index_support,
};
use crate::legacy_filter::{
    desugar_key_conditions, reject_empty_key_values, reject_query_filter_on_key,
};
use crate::read_helpers::{PostRead, read_page};
use crate::serialize_output;
use crate::start_key::{
    QueryReadShape, page_ends_at_far_end, validate_query_exclusive_start_key,
    validate_query_start_key_bounds,
};
use crate::{DispatchMetrics, DispatchResult};

mod request_checks;

use request_checks::CheckedRequest;
pub use request_checks::refuse_duplicate_key_condition;

/// Handle a `Query` request.
///
/// Parses `KeyConditionExpression`, queries the storage layer, applies
/// `FilterExpression` post-read, applies `ProjectionExpression`, and
/// enforces the 1 MB response size limit.
///
/// # Errors
///
/// Returns `DynamoDbError` for validation failures, missing tables, or storage errors.
#[allow(clippy::cast_possible_wrap)] // item counts won't exceed i64::MAX
pub async fn handle_query(
    body: Value,
    ctx: &OperationContext,
) -> Result<DispatchResult, DynamoDbError> {
    let CheckedRequest {
        input,
        maps,
        filter,
        filter_maps,
        key_condition_expression,
        extra_proj_names,
        compiled_projection,
        projection_roots,
    } = request_checks::check_request(body, &ctx.limits)?;

    // P118: Fetch key_info first so we can use table_id for index lookup.
    let key_info = ctx
        .table_key_info(&input.table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    // GSI/LSI: resolve index metadata if querying a secondary index.
    // Uses table_id from pre-fetched key_info to skip redundant table lookup (P118 #4).
    // A vector index is not a row in the `indexes` catalog, so a not-found
    // result is re-resolved against the vector index metadata before the
    // name is treated as absent.
    let (index_info, vector_index_named) = match input.index_name {
        Some(ref idx_name) => {
            match ctx
                .storage
                .index_info_by_table_id(&key_info.table_id, idx_name)
                .await
            {
                // Defense in depth: no in-tree backend stores a vector index in
                // `indexes`, but if one ever surfaces here it must be refused,
                // not sent down the GSI/LSI data path.
                Ok(info) if info.index_type == IndexType::Vector => (None, true),
                Ok(info) => (Some(info), false),
                Err(err @ StorageError::IndexNotFound(_)) => {
                    match classify_unresolved_index_read(ctx, &key_info, idx_name).await? {
                        VectorIndexReadRefusal::NotFound => {
                            return Err(storage_err_to_dynamo(
                                unresolved_index_error(ctx, &key_info, err).await,
                            ));
                        }
                        // Query refuses a backfilling vector index with the same
                        // message as an active one (measured 2026-08-20; Scan
                        // differs). The refusal itself fires further down, after
                        // the KeyConditionExpression checks.
                        VectorIndexReadRefusal::Backfilling
                        | VectorIndexReadRefusal::NotSupported => (None, true),
                    }
                }
                Err(err) => return Err(storage_err_to_dynamo(err)),
            }
        }
        None => (None, false),
    };

    // For index queries, build a key_info that reflects the index's key schema
    // so the storage layer uses the correct SK column for the index table.
    let query_key_info = if let Some(ref idx) = index_info {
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
            stream_specification: None, // Queries don't capture stream records
            vector_indexes: key_info.vector_indexes.clone(),
            creation_date_time: key_info.creation_date_time,
        }
    } else {
        key_info.clone()
    };

    // No key condition at all, and an empty legacy KeyConditions, are refused
    // ahead of the Select checks, on a table and on every index type
    // (measured 2026-12-18 and on a vector index 2026-12-23, two sends each).
    // The empty KeyConditions is refused here, before its desugar below
    // reports a missing key schema element.
    refuse_absent_key_condition(&input, key_condition_expression.is_some())?;

    // Validate Select vs ProjectionExpression and index requirements (shared
    // with Scan so both reject the same combinations identically). The service
    // reports them ahead of every key condition fault: a missing key schema
    // element, a missing HASH equality, a wrong-typed value, an entry outside
    // the key schema, for KeyConditionExpression and legacy KeyConditions
    // alike (measured 2026-12-18), and ahead of the vector index refusal
    // (measured 2026-12-23).
    validate_select(&input)?;

    // A map or list value over the item size limit follows the Select checks
    // and the absent key condition, and comes ahead of the ConsistentRead
    // check, the clause count and every key condition fault (measured
    // 2026-12-25).
    extenddb_core::expression::check_expression_value_item_sizes(
        input.expression_attribute_values.iter().flatten(),
        &ctx.limits,
    )?;

    // ConsistentRead is not supported on GSI queries (tenet 1: fidelity).
    // Measured 2026-08-20: it fires for a vector index too, with the same
    // wording, and before the vector-index refusal.
    if input.consistent_read == Some(true)
        && (vector_index_named
            || index_info
                .as_ref()
                .is_some_and(|idx| idx.index_type == IndexType::Gsi))
    {
        return Err(DynamoDbError::ValidationException(
            "Consistent reads are not supported on global secondary indexes".to_owned(),
        ));
    }

    // A key condition with no equality on the HASH attribute of the key schema
    // queried skips the classification below, and `refuse_without_hash_equality`
    // refuses it. Legacy KeyConditions always has that equality, or its desugar
    // below refuses it.
    let lacks_hash_equality = matches!(
        &key_condition_expression,
        Some(Ok(kc)) if kc.lacks_hash_equality(&query_key_info.key_schema, &maps.names)
    );

    // More clauses than key attributes answer the count message ahead of the
    // HASH wording, a value type and the shape faults of the parser, on every
    // key schema (measured 2026-12-14, two sends each, legacy KeyConditions
    // too, and a three-attribute index). The Select checks are reported
    // before it.
    if !vector_index_named {
        let clauses = match (&key_condition_expression, &input.key_conditions) {
            (Some(Ok(kc)), _) => kc.clause_count(),
            (Some(Err(_)), _) => input
                .key_condition_expression
                .as_deref()
                .and_then(|expr| extenddb_core::expression::tokenize(expr).ok())
                .map_or(0, |tokens| key_condition_clause_count(&tokens)),
            (None, Some(kc)) => kc.len(),
            (None, None) => 0,
        };
        let key_attributes = query_key_info.key_schema.len();
        if clauses > key_attributes {
            validate_select(&input)?;
            return Err(DynamoDbError::ValidationException(
                query_conditions_exceed_key_attributes(clauses, key_attributes),
            ));
        }
    }

    // The key condition: parsed above from KeyConditionExpression, or
    // desugared here from legacy KeyConditions, which needs the key schema
    // and the attribute types of the queried table or index.
    let (mut key_condition, legacy_kc_maps) = match key_condition_expression {
        // Parsed and checked above. A fault in its shape answers here, after
        // the table checks. A key condition with no equality on the HASH
        // attribute is refused below, also after the table checks (measured
        // 2026-11-23: `pk > :a` on a table that does not exist answers
        // ResourceNotFoundException).
        Some(parsed) => (parsed?, None),
        None => {
            let Some(ref kc) = input.key_conditions else {
                return Err(DynamoDbError::ValidationException(
                    EITHER_KEY_CONDITION.to_owned(),
                ));
            };
            let (kc_parsed, kc_maps) = desugar_key_conditions(
                kc,
                &query_key_info.key_schema,
                &query_key_info.attribute_definitions,
            )?;
            (kc_parsed, Some(kc_maps))
        }
    };

    // A vector index is searched only via the vector search API, never
    // queried. Measured 2026-08-20 and 2026-12-23: the service refuses after
    // the key condition presence, syntax and Select checks, hence below the
    // parse.
    if vector_index_named {
        return Err(DynamoDbError::ValidationException(
            VECTOR_INDEX_QUERY_NOT_SUPPORTED.to_owned(),
        ));
    }

    // Use legacy maps for key condition resolution if KeyConditions was used
    let effective_maps = if let Some(ref kc_maps) = legacy_kc_maps {
        kc_maps
    } else {
        &maps
    };

    let pk_attr = &query_key_info.key_schema[0].attribute_name;
    // Assign every clause to its key attribute through the classification
    // authorization also uses to find dynamodb:LeadingKeys, so both read the
    // same clause as the partition key. On a multi-attribute key schema (several
    // HASH or several RANGE attributes) every clause is assigned by name, every
    // HASH attribute needs an equality and the RANGE conditions must cover a
    // leading run of the RANGE attributes with equalities before the last one.
    // On a multi-attribute key schema the service reports a wrong-typed value
    // after those structural rules and before the non-key rule, so the
    // classifier runs the type check there.
    //
    // On a multi-attribute key schema the classifier refuses a clause on an
    // attribute outside the key schema (`Query condition missed key schema
    // element`), so the type check reads only the queried key schema's
    // definitions there. For an index query the table's list also holds the
    // base table's key and the other indexes' key attributes. Measured
    // 2026-10-30 on a GSI with HASH `GSI2PK` and RANGE `GSI2SK`: `GSI2PK = :h
    // AND PK = :k` answers `Query condition missed key schema element: GSI2SK`
    // whether `:k` has the table's type for `PK` or not, so the service's type
    // check does not see an attribute outside the queried key schema.
    //
    // On a single-attribute key schema the service reports a wrong-typed value
    // after the missing-key, filter, projection, unused-value and Select
    // checks (measured 2026-11-06). The classifier does not run the type check
    // there, and `validate_key_condition_types` reports the value below. `pk =
    // :n` on an S key with a second clause on a non-key attribute reports the
    // type, not a missing key schema element (measured 2026-10-21). That
    // query gets its type answer from `refuse_non_key_clause`, which checks
    // the HASH value before it refuses the clause.
    // Legacy `KeyConditions` are checked by the classifier: against the key
    // schema's definitions on a multi-attribute key schema and against the
    // table's on a single-attribute one. The check below runs only where the
    // classifier did not check (`!check_types_here`). For a legacy value of
    // the wrong type on a single-attribute key schema, the service reports the
    // projection, Select, filter, QueryFilter and unused-value checks first
    // (measured 2026-11-11 and 2026-11-12). The Select checks run above, so
    // the classifier's check answers ahead of the others there, where the
    // service does not.
    let multipart = extenddb_core::types::is_multipart_key_schema(&query_key_info.key_schema);
    let key_schema_definitions: Vec<extenddb_core::types::AttributeDefinition> = query_key_info
        .attribute_definitions
        .iter()
        .filter(|def| {
            query_key_info
                .key_schema
                .iter()
                .any(|ks| ks.attribute_name == def.attribute_name)
        })
        .cloned()
        .collect();
    let type_definitions = if multipart {
        &key_schema_definitions
    } else {
        &query_key_info.attribute_definitions
    };
    let check_types_here = multipart || legacy_kc_maps.is_some();
    // A key condition with no equality clause, and on a schema with one HASH
    // attribute an equality on another attribute paired with a non-equality
    // on the HASH attribute (`sk = :x AND pk > :y`), has no partition key
    // clause to assign or check. It skips the classification and the value
    // checks here and is refused after the expression validations below,
    // where the key schema picks the wording (measured 2026-10-23: an unused
    // value, an invalid FilterExpression or ProjectionExpression and an
    // invalid Select are reported ahead of it, and an unused value and an
    // invalid FilterExpression ahead of a wrong-typed value in its clause on
    // the HASH attribute). See `refuse_without_hash_equality`.
    if !lacks_hash_equality {
        key_condition.resolve_key_schema_with(
            &query_key_info.key_schema,
            &effective_maps.names,
            |path, value| {
                if check_types_here {
                    check_key_value_type(path, value, type_definitions, effective_maps)
                } else {
                    Ok(())
                }
            },
        )?;
        // On a single-attribute key schema, validate that the partition key is
        // referenced in the condition. The classifier has already required an
        // equality on every HASH attribute of a multi-attribute one.
        if !multipart {
            let pk_resolved = resolve_path_attr_name(&key_condition.pk_path, &effective_maps.names);
            if pk_resolved.as_deref() != Some(pk_attr.as_str()) {
                return Err(DynamoDbError::ValidationException(
                    extenddb_core::error::missed_key_schema_element(pk_attr),
                ));
            }
        }
    }

    // A key condition that skipped the classification above is refused here,
    // the key schema of the table or index queried picking the wording. An
    // ExclusiveStartKey or a key value size is checked after it (measured
    // 2026-10-23). Legacy KeyConditions is desugared above with an equality
    // clause, or refused there, so it never lacks the HASH equality.
    if lacks_hash_equality {
        refuse_without_hash_equality(
            &key_condition,
            &query_key_info.key_schema,
            &query_key_info.attribute_definitions,
            effective_maps,
        )?;
    } else if let Some(kc) = input
        .key_conditions
        .as_ref()
        .filter(|_| legacy_kc_maps.is_some())
    {
        // Legacy KeyConditions: an entry outside the key schema, after the
        // Select checks (measured 2026-12-14, Select ALL_PROJECTED_ATTRIBUTES
        // without an index answers its own message, Select COUNT the
        // missed element).
        if !multipart {
            crate::legacy_filter::refuse_non_key_entry(kc, &query_key_info.key_schema)?;
        }
    } else {
        // A clause on an attribute outside the key schema: the service names
        // the RANGE attribute, after a wrong-typed value in the HASH clause
        // and ahead of the ExclusiveStartKey and key size checks (measured
        // 2026-12-14).
        refuse_non_key_clause(
            &key_condition,
            &query_key_info.key_schema,
            &query_key_info.attribute_definitions,
            effective_maps,
        )?;
    }

    // An empty legacy KeyConditions key value, then a legacy QueryFilter on a
    // key of the queried table or index. The service reports both after the
    // key schema and Select checks above, on every key schema, and before the
    // key value size check and the ExclusiveStartKey check (measured
    // 2026-10-24 and 2026-11-12).
    if let Some(kc) = input.key_conditions.as_ref() {
        reject_empty_key_values(kc, &query_key_info.key_schema)?;
    }
    if let Some(qf) = input.query_filter.as_ref().filter(|qf| !qf.is_empty()) {
        reject_query_filter_on_key(qf, &query_key_info.key_schema)?;
    }

    // When Select=ALL_PROJECTED_ATTRIBUTES, capture the index info for post-read filtering.
    let index_proj = if matches!(input.select, Some(Select::AllProjectedAttributes)) {
        index_info.as_ref()
    } else {
        None
    };

    // Build the combined expression maps used for storage query and post-read evaluation.
    // Merges the base request maps with any legacy desugared maps and projection name maps.
    let combined_maps = {
        let mut names = maps.names.clone();
        let mut values = maps.values.clone();

        if let Some(ref kc_maps) = legacy_kc_maps {
            values.extend(kc_maps.values.clone());
        }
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

    // A key condition value whose type is not the key attribute's type is
    // refused after the key schema, filter, projection, unused value and
    // Select checks and before the ExclusiveStartKey check (measured
    // 2026-10-24). The classifier above checked the values of legacy
    // `KeyConditions` and of every multi-attribute key schema.
    if !check_types_here {
        crate::query_key_values::validate_key_condition_types(
            &key_condition,
            effective_maps,
            &query_key_info.attribute_definitions,
        )?;
    }

    // A projection path into a key attribute of the table or of the index
    // queried, then a filter path into a key of the table that the index
    // queried does not have, after the key condition value types and before
    // the key value sizes (measured 2026-12-12). DynamoDB refuses a filter on
    // a key of the table or index queried with another message.
    refuse_read_path_into_key(&projection_roots, &query_key_info, false)?;
    if let Some(ref filter) = filter {
        let roots = deep_path_roots(expression_paths(filter), &maps)?;
        refuse_read_path_into_key(&roots, &query_key_info, true)?;
    }

    // Refuse key values over the key size limits (hash 2048 bytes, all range
    // values together 1024 bytes) before any storage read. Order measured
    // 2026-10-23 with a 2049-byte hash value plus one other fault: a missing
    // table, a wrong IndexName, ConsistentRead on a GSI, Limit 0, a key
    // condition that misses the key schema, a wrong-typed key value (checked
    // above), a FilterExpression syntax error and an unused expression value
    // are all reported ahead of the size; an invalid ExclusiveStartKey is
    // reported after it. KeyConditions is checked like the expression.
    extenddb_core::validation::validate_query_key_sizes(
        &key_condition,
        &query_key_info.key_schema,
        effective_maps,
        &ctx.limits,
    )?;

    // Validate ExclusiveStartKey matches the key schema
    if let Some(ref start_key) = input.exclusive_start_key {
        validate_query_exclusive_start_key(start_key, &key_info, index_info.as_ref())?;
        validate_query_start_key_bounds(
            start_key,
            &key_condition,
            effective_maps,
            QueryReadShape {
                key_schema: &query_key_info.key_schema,
                on_index: index_info.is_some(),
                forward: input.scan_index_forward,
            },
        )?;
    }

    // Select=ALL_ATTRIBUTES requires an ALL-projection GSI (shared with Scan).
    // The service reports it after every check above: the key condition,
    // Select, empty key value, QueryFilter key, key size and ExclusiveStartKey
    // checks (measured 2026-10-23 and 2026-11-12, and on a KEYS_ONLY GSI in
    // us-east-1 on 2026-11-20).
    validate_query_select_index_support(input.select, index_info.as_ref())?;

    // Determine which key schema to use for LastEvaluatedKey extraction.
    // For index queries, the LEK includes both the index key and the base table key,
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
        key_at_budget: false,
        index_proj,
        base_key_schema: &key_info.key_schema,
        vector_indexes: if index_info.is_some() {
            &[]
        } else {
            &key_info.vector_indexes
        },
    };
    let strongly_consistent = input.consistent_read == Some(true);
    let read_opts = ReadOptions::new(strongly_consistent);
    let page = read_page(
        input.limit,
        input.exclusive_start_key.as_ref(),
        &post,
        |cursor, count| {
            let read = ctx.storage.query_rows(
                &query_key_info,
                &key_condition,
                &combined_maps,
                input.scan_index_forward,
                Some(count),
                cursor,
                input.index_name.as_deref(),
                read_opts,
            );
            let key_info = &key_info;
            Box::pin(async move { index_read_result(ctx, key_info, read.await).await })
        },
    )
    .await?;
    let mut result = page.post;
    // A page that ends at the far end of the sort key range carries no key;
    // the start key check would refuse it.
    if let Some(ref last_key) = result.last_evaluated_key
        && page_ends_at_far_end(
            last_key,
            &key_condition,
            effective_maps,
            QueryReadShape {
                key_schema: &query_key_info.key_schema,
                on_index: index_info.is_some(),
                forward: input.scan_index_forward,
            },
        )
    {
        result.last_evaluated_key = None;
    }

    // Capacity metering: RCU based on the billed size of the evaluated items
    // before projection, which is their stored size on a secondary index.
    let pre_projection_bytes = page.evaluated_bytes;
    let rcu = capacity_helpers::read_capacity_units(page.billed_bytes, strongly_consistent);

    let output = QueryOutput {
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

/// Resolve a path's top-level attribute name, handling `#name` references.
/// Returns `None` if the path is empty or the name reference is unresolved.
fn resolve_path_attr_name(
    path: &[PathElement],
    names: &std::collections::HashMap<String, String>,
) -> Option<String> {
    match path.first() {
        Some(PathElement::Attribute(name)) => {
            if let Some(ref_name) = name.strip_prefix('#') {
                names.get(ref_name).cloned()
            } else {
                Some(name.clone())
            }
        }
        _ => None,
    }
}

/// Refuse a key condition value whose type differs from the attribute
/// definition of the attribute it names.
///
/// Measured on the service 2026-10-21: an S key compared with an N value,
/// an N sort key compared with an S value in `=`, `>`, `begins_with` or a
/// BETWEEN bound, and the same on an index, all answer
/// `One or more parameter values were invalid: Condition parameter type does
/// not match schema type`, on single-attribute and multi-attribute key
/// schemas alike. A clause on an attribute without a definition in
/// `attribute_definitions` is not checked here. On a multi-attribute key
/// schema the caller passes the queried key schema's definitions only, and the
/// classifier reports a clause on any other attribute.
pub(crate) fn check_key_value_type(
    path: &[PathElement],
    expr: &extenddb_core::expression::Expr,
    attribute_definitions: &[extenddb_core::types::AttributeDefinition],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    use extenddb_core::expression::Expr;
    use extenddb_core::types::{AttributeValue, ScalarAttributeType};

    let Some(attr) = resolve_path_attr_name(path, &maps.names) else {
        return Ok(());
    };
    let Some(def) = attribute_definitions
        .iter()
        .find(|d| d.attribute_name == attr)
    else {
        return Ok(());
    };
    let Expr::Placeholder(name) = expr else {
        return Ok(());
    };
    let Some(value) = maps.values.get(name) else {
        return Ok(());
    };
    let matches = matches!(
        (def.attribute_type, value),
        (ScalarAttributeType::S, AttributeValue::S(_))
            | (ScalarAttributeType::N, AttributeValue::N(_))
            | (ScalarAttributeType::B, AttributeValue::B(_))
    );
    if matches {
        Ok(())
    } else {
        Err(DynamoDbError::ValidationException(
            crate::query_key_values::KEY_CONDITION_TYPE_MISMATCH.to_owned(),
        ))
    }
}

/// Refuse a key condition with no equality on the HASH attribute, which
/// `handle_query` passes here after the expression validations, in the
/// service's two steps:
///
/// 1. On a key schema with one HASH and at most one RANGE attribute, a value
///    in a clause on the HASH attribute whose type differs from the
///    attribute's definition. The parse refused a `begins_with` value that is
///    not a string or a binary value.
/// 2. The key schema's wording (`KeyCondition::refuse_without_hash_equality`).
///
/// `tests/python/test_query_lone_non_equality.py` lists the measured rows.
fn refuse_without_hash_equality(
    key_condition: &extenddb_core::expression::KeyCondition,
    key_schema: &[extenddb_core::types::KeySchemaElement],
    attribute_definitions: &[extenddb_core::types::AttributeDefinition],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if !extenddb_core::types::is_multipart_key_schema(key_schema) {
        check_hash_value_types(key_condition, key_schema, attribute_definitions, maps)?;
    }
    key_condition.refuse_without_hash_equality(key_schema, &maps.names)
}

/// Check the value type of every clause operand on the HASH attribute.
fn check_hash_value_types(
    key_condition: &extenddb_core::expression::KeyCondition,
    key_schema: &[extenddb_core::types::KeySchemaElement],
    attribute_definitions: &[extenddb_core::types::AttributeDefinition],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if let Some(hash) = key_schema.iter().find(|ks| ks.key_type == KeyType::Hash) {
        for (path, value) in key_condition.operands_naming(&hash.attribute_name, &maps.names) {
            check_key_value_type(path, value, attribute_definitions, maps)?;
        }
    }
    Ok(())
}

const EITHER_KEY_CONDITION: &str = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.";

/// The refusals of a request with no usable key condition, which the service
/// reports ahead of the Select checks.
fn refuse_absent_key_condition(
    input: &extenddb_core::types::QueryInput,
    has_expression: bool,
) -> Result<(), DynamoDbError> {
    let text = match (&input.key_conditions, has_expression) {
        (None, false) => EITHER_KEY_CONDITION,
        (Some(kc), false) if kc.is_empty() => "Conditions must be at least length 1",
        _ => return Ok(()),
    };
    Err(DynamoDbError::ValidationException(text.to_owned()))
}

/// The Select and ProjectionExpression checks shared with Scan.
fn validate_select(input: &extenddb_core::types::QueryInput) -> Result<(), DynamoDbError> {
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
    )
}

/// Check the value type of the HASH clause, then refuse a sort key clause on
/// an attribute that is not the RANGE attribute.
fn refuse_non_key_clause(
    key_condition: &extenddb_core::expression::KeyCondition,
    key_schema: &[extenddb_core::types::KeySchemaElement],
    attribute_definitions: &[extenddb_core::types::AttributeDefinition],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    check_hash_value_types(key_condition, key_schema, attribute_definitions, maps)?;
    key_condition.refuse_non_key_clause(key_schema, &maps.names)
}

/// Reject an explicitly empty `KeyConditionExpression` with DynamoDB's exact
/// message. An absent expression (`None`) is allowed here; required-ness is
/// enforced later. Only the empty-string case (`Some("")`) is rejected, and it
/// is rejected up front — before expression-parameter-usage checks — to match
/// real DynamoDB's ordering.
fn reject_empty_key_condition_expression(expr: Option<&str>) -> Result<(), DynamoDbError> {
    if expr == Some("") {
        return Err(DynamoDbError::ValidationException(
            "Invalid KeyConditionExpression: The expression can not be empty;".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(all(test, feature = "partiql"))]
#[path = "query_missing_table_tests.rs"]
mod missing_table_tests;

#[cfg(test)]
mod empty_key_condition_tests {
    use super::reject_empty_key_condition_expression;
    use extenddb_core::error::DynamoDbError;

    #[test]
    fn empty_string_is_rejected_with_canonical_message() {
        match reject_empty_key_condition_expression(Some("")) {
            Err(DynamoDbError::ValidationException(msg)) => assert_eq!(
                msg,
                "Invalid KeyConditionExpression: The expression can not be empty;"
            ),
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn absent_expression_is_allowed_here() {
        assert!(reject_empty_key_condition_expression(None).is_ok());
    }

    #[test]
    fn non_empty_expression_is_allowed() {
        assert!(reject_empty_key_condition_expression(Some("pk = :v")).is_ok());
    }
}

#[cfg(test)]
mod no_hash_equality_tests;

#[cfg(test)]
#[path = "query_begins_with_tests.rs"]
mod begins_with_tests;

#[cfg(test)]
#[path = "query_gate_tests.rs"]
mod gate_tests;

#[cfg(test)]
mod exclusive_start_key_tests {
    use extenddb_core::error::{DynamoDbError, INVALID_START_KEY};
    use extenddb_core::types::{MULTI_ATTRIBUTE_VALUE, QueryInput, ScanInput};
    use serde_json::json;

    // The production deserialize path (serde_json::from_value + deserialize_error),
    // exactly as query.rs and scan.rs run it.
    fn query_err(esk: serde_json::Value) -> DynamoDbError {
        serde_json::from_value::<QueryInput>(json!({
            "TableName": "T",
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {"S": "p0"}},
            "ExclusiveStartKey": esk,
        }))
        .map_err(crate::deserialize_error)
        .unwrap_err()
    }
    fn scan_err(esk: serde_json::Value) -> DynamoDbError {
        serde_json::from_value::<ScanInput>(json!({ "TableName": "T", "ExclusiveStartKey": esk }))
            .map_err(crate::deserialize_error)
            .unwrap_err()
    }

    /// The engine maps the descriptor count refusals and an empty `NS` to a
    /// `ValidationException`, on Query and Scan. The core table pins the full
    /// set of shapes.
    #[test]
    fn start_key_refusals_are_validation_exceptions() {
        let multi = format!("{INVALID_START_KEY}: {MULTI_ATTRIBUTE_VALUE}");
        for (esk, text) in [
            (
                json!({"pk": {"L": [{"X": "1"}]}}),
                "The provided starting key is invalid: Supplied AttributeValue is empty, \
                 must contain exactly one of the supported datatypes",
            ),
            (json!({"pk": {"S": "a", "N": "1"}}), multi.as_str()),
            (
                json!({"pk": {"NS": []}}),
                "One or more parameter values were invalid: An number set  may not be empty",
            ),
        ] {
            for err in [query_err(esk.clone()), scan_err(esk.clone())] {
                match err {
                    DynamoDbError::ValidationException(m) => assert_eq!(m, text, "{esk}"),
                    other => panic!("expected ValidationException for {esk}, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn valid_and_absent_start_keys_deserialize() {
        use extenddb_core::types::AttributeValue;
        let q: QueryInput = serde_json::from_value(json!({
            "TableName": "T",
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {"S": "p0"}},
            "ExclusiveStartKey": {"pk": {"S": "k"}},
        }))
        .unwrap();
        assert_eq!(
            q.exclusive_start_key.unwrap().get("pk"),
            Some(&AttributeValue::S("k".to_owned()))
        );
        // Absent and explicit null both deserialize to None, for Query and Scan.
        let q2: QueryInput = serde_json::from_value(json!({
            "TableName": "T",
            "KeyConditionExpression": "pk = :v",
            "ExpressionAttributeValues": {":v": {"S": "p0"}},
        }))
        .unwrap();
        assert!(q2.exclusive_start_key.is_none());
        let s: ScanInput =
            serde_json::from_value(json!({ "TableName": "T", "ExclusiveStartKey": null })).unwrap();
        assert!(s.exclusive_start_key.is_none());
    }
}
