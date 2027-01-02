// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateTable` operation handler.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{BillingMode, OnDemandThroughput, UpdateTableInput};
use serde_json::Value;

use crate::OperationContext;
use crate::serialize_output;

/// Handle `UpdateTable` — modify billing mode, throughput, deletion protection,
/// or GSI configuration.
///
/// REQ-CTRL-003: `UpdateTable` must support changing billing mode, provisioned
/// throughput, and GSI create/delete.
///
/// # Errors
///
/// Returns `ValidationException` if no fields are specified, or if switching to
/// `PROVISIONED` without providing throughput values.
/// Returns `ResourceNotFoundException` if the table does not exist.
/// Returns `ResourceInUseException` if the table is not ACTIVE, or if the
/// request changes its capacity while it is `UPDATING`.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_update_table(
    mut body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    // Per-member enum validation precedes everything else, including the table
    // lookup, matching the measured service ordering. A member of the wrong
    // JSON type answers first, then the table name, as on CreateTable
    // (measured 2026-12-02). Then a TableClass outside its set, ahead of the
    // rest of the request: the BillingMode fault, a missing StreamEnabled,
    // and a KeyType or AttributeType outside its set, which the typed read
    // refuses (measured 2026-11-18, 2026-11-25 and 2026-12-18).
    let enum_faults = crate::nested_enums::EnumFaults::update_table(&mut body)?;
    // A missing, null or empty name, or a bare name of a bad length, answers
    // alone, after a member of the wrong JSON type and ahead of the
    // TableClass and of the member constraint faults (measured 2026-12-24).
    // The server gate has checked an ARN and a name outside the pattern.
    match body.get("TableName") {
        None | Some(Value::Null) => {
            return Err(
                crate::nested_enums::EnumFaults::update_table_type_fault(&body).unwrap_or_else(
                    || {
                        DynamoDbError::ValidationException(
                            "1 validation error detected: Value null at 'tableName' failed to \
                             satisfy constraint: Member must not be null"
                                .to_owned(),
                        )
                    },
                ),
            );
        }
        Some(Value::String(name)) if name.is_empty() => {
            return Err(
                crate::nested_enums::EnumFaults::update_table_type_fault(&body)
                    .unwrap_or_else(crate::create_table::empty_table_name),
            );
        }
        Some(Value::String(name)) if !name.starts_with("arn:") => {
            if let Err(fault) = extenddb_core::validation::validate_table_name(name, &ctx.limits) {
                return Err(
                    crate::nested_enums::EnumFaults::update_table_type_fault(&body)
                        .unwrap_or(fault),
                );
            }
        }
        _ => {}
    }
    if let Some(fault) = crate::nested_enums::table_class_fault(&body) {
        return Err(fault);
    }
    // Then every member constraint fault in one message (see
    // `crate::table_constraints`).
    enum_faults.check()?;
    let mut input: UpdateTableInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;
    input.resolve_table_throughput_mode();

    if input.table_name.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "TableName must not be empty".to_owned(),
        ));
    }

    crate::vector_gate::ensure_update_table_supported(
        input.vector_index_updates.as_ref(),
        ctx.storage.as_vector_search(),
    )?;
    // The member constraints of the vector index changes come first. Their
    // other rules follow the index rules below.
    extenddb_core::validation::validate_vector_index_update_members(
        input.vector_index_updates.as_ref(),
    )?;
    // Same collapse CreateTable applies, for the same reason: an index added by
    // either path must reach every backend in one shape.
    for update in input.vector_index_updates.iter_mut().flatten() {
        if let Some(create) = update.create.as_mut() {
            create.normalize_search_schema();
        }
    }

    let has_gsi_updates = input
        .global_secondary_index_updates
        .as_ref()
        .is_some_and(|u| !u.is_empty());
    // Vector index changes count as a specified field. Measured 2026-08-06: the
    // service accepts an UpdateTable carrying only VectorIndexUpdates, which is
    // how the backfill lifecycle was observed. Omitting it here rejected that
    // request as empty, so a vector-capable backend could never have been reached
    // by the one operation the contract models a lifecycle for. An empty list is
    // not a change, matching how the capability gate treats it.
    let has_vector_updates = input
        .vector_index_updates
        .as_ref()
        .is_some_and(|u| !u.is_empty());

    // Validate: at least one field must be specified. An UpdateTable carrying
    // only WarmThroughput is accepted (measured 2026-10-23).
    if input.billing_mode.is_none()
        && input.provisioned_throughput.is_none()
        && input.deletion_protection_enabled.is_none()
        && input.stream_specification.is_none()
        && input.table_class.is_none()
        && input.on_demand_throughput.is_none()
        && input.warm_throughput.is_none()
        && !has_gsi_updates
        && !has_vector_updates
    {
        return Err(DynamoDbError::ValidationException(
            "At least one of BillingMode, ProvisionedThroughput, DeletionProtectionEnabled, StreamSpecification, GlobalSecondaryIndexUpdates, or WarmThroughput must be specified".to_owned(),
        ));
    }

    // Switching to PROVISIONED requires explicit throughput values.
    if matches!(input.billing_mode, Some(BillingMode::Provisioned))
        && input.provisioned_throughput.is_none()
    {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: ProvisionedThroughput must be specified when BillingMode is PROVISIONED".to_owned(),
        ));
    }

    // PAY_PER_REQUEST with ProvisionedThroughput is invalid.
    if matches!(input.billing_mode, Some(BillingMode::PayPerRequest))
        && input.provisioned_throughput.is_some()
    {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST".to_owned(),
        ));
    }

    // Validate throughput values (must be >= 1).
    if let Some(ref tp) = input.provisioned_throughput
        && let Some(e) = extenddb_core::validation::provisioned_below_minimum_error(
            tp.read_capacity_units,
            tp.write_capacity_units,
            "provisionedThroughput",
        )
    {
        return Err(e);
    }
    // An index name answers before the capacity bound, and the bound before
    // an empty index update (measured on a missing table). The order of a
    // name against the other element rules beside the bound is not measured.
    if let Some(tp) = &input.provisioned_throughput {
        crate::gsi_updates::validate_gsi_update_names(&input)?;
        extenddb_core::validation::provisioned_limits::check_table_capacity_bounds(tp)?;
    }

    // The index rules answer before the stream rules and the table
    // WarmThroughput rule below, and after the billing mode and throughput
    // rules above (measured 2026-12-09: a 9-element index Create, an undefined
    // index key, two actions in one element and a repeated index name each
    // answered first beside StreamEnabled without a view type; a 9-element
    // Create answered first beside a stream disable with a view type and
    // beside WarmThroughput with BillingMode; PROVISIONED without throughput,
    // PAY_PER_REQUEST with throughput and a table throughput of 0 each
    // answered before the stream rule and the index length).
    crate::gsi_updates::validate_gsi_updates_with(&input, enum_faults.null_projections())?;

    // A switch to PROVISIONED beside a vector index Create or Delete gets the
    // text the stores give for a table with vector indexes, before the table
    // is read: after the throughput and index update rules above and before
    // the vector index rules below (measured 2026-12-15 on a table that does
    // not exist). The stores keep the checks that need the table.
    if matches!(input.billing_mode, Some(BillingMode::Provisioned)) && has_vector_updates {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::types::VECTOR_TABLE_REQUIRES_PAY_PER_REQUEST_MODE.to_owned(),
        ));
    }

    // The other vector index rules, with the per-index rules CreateTable
    // applies, so a malformed index is rejected identically whichever path it
    // arrives by. The service answers the element, attribute definition,
    // ProjectionType and projection count rules, element by element, after the
    // billing, throughput and index update rules above and before the stream
    // rules below (measured 2026-12-15 and 2026-12-17).
    // A null or missing ProjectionType of a Create answers after that
    // element's other rules and before the next element (measured
    // 2026-12-28).
    extenddb_core::validation::validate_vector_index_updates_with(
        input.vector_index_updates.as_ref(),
        input.attribute_definitions.as_deref().unwrap_or_default(),
        enum_faults.null_projections(),
    )?;

    validate_stream_specification(&input)?;
    // A disable carries no view type (measured 2026-10-24 on a never-streamed
    // table and on an enabled one alike; checked before the no-stream rule).
    if let Some(spec) = &input.stream_specification
        && !spec.stream_enabled
        && spec.stream_view_type.is_some()
    {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: If stream is being disabled, then UpdateViewType must not be specified".to_owned(),
        ));
    }

    // A table-level WarmThroughput stands alone in its request, with the
    // measured per-companion sentences (measured 2026-10-23). Checked before
    // the value rules, as the service does: it fired on requests whose values
    // were otherwise valid. GlobalSecondaryIndexUpdates is accepted beside it.
    // The index rules and the view type check above come first: the service
    // answers their sentences beside WarmThroughput, with or without
    // DeletionProtectionEnabled or BillingMode (measured 2026-11-25).
    extenddb_core::validation::validate_warm_throughput_is_only_operation(&input)?;

    // A stream change is refused beside some other changes, and nothing
    // applies (measured 2026-10-24 and 2026-11-11). TableClass gets its
    // only-operation sentence before the table is read, as the service answers
    // for a missing table, and after the view type check above (measured
    // 2026-12-07). Billing or throughput (the IOPS sentence), an index
    // Create or Delete (the index sentence), and an index WarmThroughput or
    // DeletionProtection (their only-operation sentences) are refused by
    // `stream_change_companion`, after the index checks above and the stream
    // state check below. Not measured: the order of TableClass against those;
    // the order of the stream state refusals against the index, WarmThroughput
    // and DeletionProtection sentences (measured against the IOPS sentence and
    // a bare index Update only); and OnDemandThroughput beside a stream change,
    // which stays accepted here although the service refuses it (#2719).
    // For a table that does not exist the same sentences answer ahead of the
    // missing table, except that a BillingMode without ProvisionedThroughput
    // is no companion (measured 2026-12-24). There DeletionProtection answers
    // ahead of an index WarmThroughput, and beside a BillingMode an index
    // sentence can answer first (`missing_table_index_sentence`, measured
    // 2026-12-30).
    if input.stream_specification.is_some() && input.table_class.is_some() {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::validation::TABLE_CLASS_MUST_BE_ONLY_OPERATION.to_owned(),
        ));
    }
    let companion = stream_change_companion(&input, true);
    // The service answers the one online index limit after the stream rules,
    // the table lookup and the stream change sentence (measured 2026-12-17).
    let index_limit = extenddb_core::validation::online_index_limit(&input);

    // A created GSI's projected attributes count toward the table's limit
    // together with the indexes it already has, its vector indexes included
    // (measured 2026-12-17): the total CreateTable checks, and so the total a
    // restore of this table's backups checks. The SQLite and PostgreSQL
    // stores check a vector index Create against the same total, after their
    // own checks of it, which the service answers first (measured 2026-12-17).
    let projects_attributes = input
        .global_secondary_index_updates
        .as_ref()
        .is_some_and(|u| {
            u.iter().any(|u| {
                u.create.as_ref().is_some_and(|c| {
                    c.projection
                        .non_key_attributes
                        .as_ref()
                        .is_some_and(|a| !a.is_empty())
                })
            })
        });
    // WarmThroughput may not go below the current values, a created index's
    // follows the table's billing mode, and an index Update carrying nothing
    // answers a sentence that names the mode: all need the table as it is.
    let touches_warm = crate::warm_throughput::touches_warm_throughput(&input);
    let bare_update = crate::gsi_updates::has_bare_update(&input);
    // A switch to PAY_PER_REQUEST stores the on-demand minimum as the warm
    // throughput of a provisioned table that is below it, so it needs the table.
    let switches_to_on_demand = matches!(input.billing_mode, Some(BillingMode::PayPerRequest));
    // The provisioned-capacity maxima are checked against what the table holds
    // now, so they need the table too. One read serves every check below.
    let raises_capacity =
        extenddb_core::validation::provisioned_limits::changes_provisioned_capacity(&input);
    // A GSI Delete is answered with the index listed in its place among the
    // table's GSIs before the request (`list_deleting_indexes`), so it needs
    // the table too.
    let deleted_gsis: Vec<String> = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.delete.as_ref().map(|d| d.index_name.clone()))
        .collect();
    // A created GSI counts toward the table's limit of GSIs with the indexes
    // it already has (`refuse_past_the_gsi_limit`), so it needs the table.
    // This covers each created GSI that projects attributes too.
    let creates_gsi = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .any(|u| u.create.is_some());
    // A created vector index's attribute is checked against the table's key
    // attributes (`refuse_redefined_key_attributes`), so it needs the table.
    let creates_vector_index = input
        .vector_index_updates
        .iter()
        .flatten()
        .any(|u| u.create.is_some());
    let mut gsis_before = Vec::new();
    if companion.is_some()
        || index_limit.is_err()
        || creates_gsi
        || creates_vector_index
        || touches_warm
        || bare_update
        || switches_to_on_demand
        || raises_capacity
        || !deleted_gsis.is_empty()
    {
        let existing = ctx
            .storage
            .describe_table(
                &ctx.account_id,
                extenddb_core::types::DescribeTableInput {
                    table_name: input.table_name.clone(),
                },
            )
            .await
            .map_err(|e| {
                // For a table that does not exist, the service answers the
                // companion sentence ahead of the missing table (measured
                // 2026-12-24, twice per row), except for a billing mode
                // change without ProvisionedThroughput.
                if matches!(e, extenddb_storage::error::StorageError::TableNotFound(_))
                    && let Some(sentence) = missing_table_index_sentence(&input)
                        .or_else(|| stream_change_companion(&input, false).map(str::to_owned))
                {
                    return DynamoDbError::ValidationException(sentence);
                }
                update_table_err_to_dynamo(e, &input.table_name)
            })?;
        // The stream state refusals (`Table already has an enabled stream`,
        // `Table has no stream to disable`) come before the companion sentence
        // (measured for the IOPS one, 2026-10-24) and before a bare index
        // Update's (measured 2026-11-11).
        if let Some(spec) = &input.stream_specification {
            extenddb_storage::stream_lineage::stream_change(
                &input.table_name,
                existing.stream_specification.as_ref(),
                spec,
            )
            .map_err(|e| update_table_err_to_dynamo(e, &input.table_name))?;
        }
        if let Some(companion) = companion {
            return Err(DynamoDbError::ValidationException(companion.to_owned()));
        }
        index_limit?;
        // In this order: the WarmThroughput value rules; an index Update
        // without WarmThroughput that gets the PAY_PER_REQUEST sentence; an
        // index Update with WarmThroughput on an index the table does not
        // have; the GSI count; the budget; and any other index Update without
        // WarmThroughput. Measured on 2026-12-19 on a PAY_PER_REQUEST table
        // with 20 GSIs: the table's rule and an index Update's rule before an
        // Update that carries nothing, and a created GSI's rule before the
        // count, the budget and such an Update. Beside a GSI Create past the
        // count, the service answered either the text of an Update that
        // carries nothing or the count text (2026-12-19 and 2026-12-20), and
        // the count text for an Update with only OnDemandThroughput, with the
        // Create within the budget and over it (2026-12-20). This order gives
        // the text of the Update that carries nothing there, which main gave
        // beside a Create within the budget (main answered the budget text
        // beside a Create over it), and keeps main's order of that Update and
        // an Update of an index the table does not have.
        if touches_warm {
            crate::warm_throughput::validate_warm_throughput_updates(&input, &existing)?;
        }
        let pay_per_request = crate::gsi_updates::pay_per_request_after(
            &input,
            existing.billing_mode_summary.as_ref(),
        );
        if bare_update {
            crate::gsi_updates::refuse_bare_updates(&input, pay_per_request, true)?;
        }
        crate::warm_throughput::refuse_warm_updates_of_missing_indexes(&input, &existing)?;
        refuse_past_the_gsi_limit(&input, &existing, ctx.limits.max_gsis_per_table)?;
        if projects_attributes {
            extenddb_core::validation::validate_projected_attribute_total(
                extenddb_core::validation::index_budget::projected_after_index_updates(
                    &existing, &input,
                ),
            )?;
        }
        if bare_update {
            crate::gsi_updates::refuse_bare_updates(&input, pay_per_request, false)?;
        }
        // Ahead of every answer to a name that an index of the table holds:
        // the stores' and `refuse_ahead_of_the_maxima`'s. Beside a table
        // `ProvisionedThroughput` the service answers the IOPS sentence
        // first, which ExtendDB does not give (#1742), so such a request
        // keeps the answer it had.
        if input.provisioned_throughput.is_none() {
            refuse_redefined_key_attributes(&input, &existing)?;
        }
        if switches_to_on_demand {
            // After every validation: the client cannot send WarmThroughput
            // beside BillingMode, so this is the only way both reach a backend.
            input.warm_throughput =
                crate::warm_throughput::on_demand_switch_warm_throughput(&existing);
        }
        if raises_capacity {
            refuse_ahead_of_the_maxima(&input, &existing)?;
            crate::table_limits::enforce_update_table(ctx, &input, &existing).await?;
            // After every validation, as for the switch above: the client
            // cannot send WarmThroughput beside ProvisionedThroughput.
            if let Some(warm) =
                crate::warm_throughput::provisioned_change_warm_throughput(&input, &existing)
            {
                input.warm_throughput = Some(warm);
            }
        }
        if !deleted_gsis.is_empty() {
            gsis_before = existing.global_secondary_indexes.unwrap_or_default();
        }
    }

    let table_name = input.table_name.clone();
    // Kept for the post-condition check below, since `input` is moved into the
    // backend call.
    let vector_index_updates = input.vector_index_updates.clone();
    let sent_on_demand = input.on_demand_throughput.clone();
    let mut desc = ctx
        .storage
        .update_table(&ctx.account_id, input)
        .await
        .map_err(|e| update_table_err_to_dynamo(e, &table_name))?;

    // A declared-capable backend must not silently drop the vector index change.
    // Checked against the description it returned, so this cannot be opted out of.
    crate::vector_gate::ensure_vector_updates_applied(vector_index_updates.as_ref(), &desc)?;

    // Drop the cached TableKeyInfo: index changes, stream-spec changes, and
    // throughput changes all alter what the cached value contains.
    //
    // NOTE: UpdateTable does NOT currently accept Tags. If that ever
    // changes, also invalidate `resource_tags` for the table ARN here —
    // the request itself populates resource_tags during authorize_request,
    // so a stale empty entry would otherwise hide the new tags. See
    // handle_create_table for the same pattern.
    ctx.auth_cache
        .invalidate_table_key_info(&ctx.account_id, &table_name)
        .await;

    desc.prepare_for_response();
    answer_sent_minus_one(&mut desc.on_demand_throughput, sent_on_demand.as_ref());
    let output = extenddb_core::types::UpdateTableOutput {
        table_description: desc,
    };
    let mut out = serialize_output(&output)?;
    list_deleting_indexes(&mut out, &gsis_before, &deleted_gsis);
    Ok(out)
}

/// List each GSI in `deleted` in the answer `out` at `IndexStatus`
/// `DELETING`, in its place in `before`, the table's GSIs before the request.
/// The stores drop the index inside the request, so the description they
/// return lacks it, and lacks `GlobalSecondaryIndexes` when it was the only
/// one.
///
/// The service answers a GSI `Delete` with the index in its place at
/// `DELETING`, the other GSIs unchanged. The entry has only `IndexArn`,
/// `IndexName`, `IndexSizeBytes`, `IndexStatus`, `ItemCount` and a
/// `ProvisionedThroughput` with the index's `ReadCapacityUnits` and
/// `WriteCapacityUnits`, `NumberOfDecreasesToday` 0 and no change times. It
/// has no `OnDemandThroughput`, `WarmThroughput` or `Backfilling` member,
/// also when the index had one (measured in us-east-1 on 2026-12-18).
/// `DescribeTable` lists the index `DELETING` too until it is gone, less than
/// 10 seconds on an empty table. No store keeps a `DELETING` index, so this
/// server's `DescribeTable` omits it.
fn list_deleting_indexes(
    out: &mut Value,
    before: &[extenddb_core::types::GsiDescription],
    deleted: &[String],
) {
    for (place, gsi) in before.iter().enumerate() {
        if !deleted.contains(&gsi.index_name) {
            continue;
        }
        let pt = gsi.provisioned_throughput.as_ref();
        let entry = serde_json::json!({
            "IndexName": gsi.index_name,
            "IndexArn": gsi.index_arn,
            "IndexSizeBytes": gsi.index_size_bytes,
            "ItemCount": gsi.item_count,
            "IndexStatus": "DELETING",
            "ProvisionedThroughput": {
                "ReadCapacityUnits": pt.map_or(0, |p| p.read_capacity_units),
                "WriteCapacityUnits": pt.map_or(0, |p| p.write_capacity_units),
                "NumberOfDecreasesToday": 0,
            },
        });
        if let Some(list) = out
            .get_mut("TableDescription")
            .and_then(Value::as_object_mut)
            .and_then(|d| {
                d.entry("GlobalSecondaryIndexes")
                    .or_insert_with(|| Value::Array(Vec::new()))
                    .as_array_mut()
            })
        {
            list.insert(place.min(list.len()), entry);
        }
    }
}

/// Put each -1 that the request sets into the `UpdateTable` answer. The
/// backend stores such a member as absent
/// ([`UpdateTableInput::on_demand_after`]), and `DynamoDB` reports the -1 in
/// its answer only (measured in us-east-1 on 2026-12-15).
fn answer_sent_minus_one(
    answer: &mut Option<OnDemandThroughput>,
    sent: Option<&OnDemandThroughput>,
) {
    let Some(sent) = sent
        .filter(|s| s.max_read_request_units == Some(-1) || s.max_write_request_units == Some(-1))
    else {
        return;
    };
    let answer = answer.get_or_insert(OnDemandThroughput::UNSET);
    for (sent, answer) in [
        (
            sent.max_read_request_units,
            &mut answer.max_read_request_units,
        ),
        (
            sent.max_write_request_units,
            &mut answer.max_write_request_units,
        ),
    ] {
        if sent == Some(-1) {
            *answer = sent;
        }
    }
}

/// Enabling a stream requires a view type. The sentence is the service's
/// ([`extenddb_storage::stream_lineage::STREAM_VIEW_TYPE_REQUIRED`]). The
/// service reports a defective index Create and a missing
/// ProvisionedThroughput before this, and this before the warm throughput
/// rule and the table lookup (measured 2026-10-25 and 2026-11-25), so the call
/// sits after the billing and index rules and before the warm rule and the
/// backend call, where it also precedes the already-enabled refusal. The
/// `CreateTable` form has its own sentence.
fn validate_stream_specification(input: &UpdateTableInput) -> Result<(), DynamoDbError> {
    if let Some(spec) = &input.stream_specification
        && spec.stream_enabled
        && spec.stream_view_type.is_none()
    {
        return Err(DynamoDbError::ValidationException(
            extenddb_storage::stream_lineage::STREAM_VIEW_TYPE_REQUIRED.to_owned(),
        ));
    }
    Ok(())
}

/// The sentence the service refuses a stream change with when the same
/// `UpdateTable` also changes the table's billing or throughput, creates or
/// deletes an index, sets an index's `WarmThroughput`, or changes deletion
/// protection. `None` when the request carries no stream change or no such
/// companion; an index `Update` without `WarmThroughput` is not one (measured
/// 2026-11-11). A vector index `Create` or `Delete` is an index change too,
/// alone, beside another one, and beside `DeletionProtectionEnabled`
/// (measured 2026-12-17). With both the billing and the index companion
/// present the IOPS sentence is answered (measured); the order of the
/// `WarmThroughput` and deletion-protection sentences against the others is
/// not measured.
///
/// With `table_exists` false, a `BillingMode` without `ProvisionedThroughput`
/// is not a companion: the service answers `ResourceNotFoundException` for it
/// (measured 2026-12-24). And `DeletionProtectionEnabled` answers ahead of an
/// index `WarmThroughput` (measured 2026-12-30). On an existing table any
/// `BillingMode` counts, which differs from the service for a mode the table
/// already has and for a real mode switch (#2722).
fn stream_change_companion(input: &UpdateTableInput, table_exists: bool) -> Option<&'static str> {
    use extenddb_core::validation::{
        DELETION_PROTECTION_MUST_BE_ONLY_OPERATION, INDEX_CHANGE_WITH_STREAM_CHANGE,
        WARM_THROUGHPUT_MUST_BE_ONLY_OPERATION,
    };
    input.stream_specification.as_ref()?;
    if input.provisioned_throughput.is_some() || (table_exists && input.billing_mode.is_some()) {
        return Some(
            "One or more parameter values were invalid: You cannot modify stream status while updating table IOPS",
        );
    }
    if input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .any(|u| u.create.is_some() || u.delete.is_some())
        || input
            .vector_index_updates
            .iter()
            .flatten()
            .any(|u| u.create.is_some() || u.delete.is_some())
    {
        return Some(INDEX_CHANGE_WITH_STREAM_CHANGE);
    }
    // An index Update's, since a Create answered above; a table-level
    // WarmThroughput beside a stream change is refused earlier, by
    // `validate_warm_throughput_is_only_operation`.
    let protection = input.deletion_protection_enabled.is_some();
    if !table_exists && protection {
        return Some(DELETION_PROTECTION_MUST_BE_ONLY_OPERATION);
    }
    if crate::warm_throughput::touches_warm_throughput(input) {
        return Some(WARM_THROUGHPUT_MUST_BE_ONLY_OPERATION);
    }
    protection.then_some(DELETION_PROTECTION_MUST_BE_ONLY_OPERATION)
}

/// For a table that does not exist, the index sentences the service answers
/// ahead of `stream_change_companion` when a stream change comes with a
/// `BillingMode` (measured 2026-12-30, twice per row). Under PAY_PER_REQUEST
/// the first index `Update` that carries `WarmThroughput` gets its
/// only-operation sentence. Under PROVISIONED with `ProvisionedThroughput`
/// the first index `Create` or `Update` without `ProvisionedThroughput` gets
/// the not-specified sentence. The service answers the same without a stream
/// change and on a table that exists, where ExtendDB does not (#2720, #3052).
fn missing_table_index_sentence(input: &UpdateTableInput) -> Option<String> {
    input.stream_specification.as_ref()?;
    let mut actions = input.global_secondary_index_updates.iter().flatten();
    match input.billing_mode {
        Some(BillingMode::PayPerRequest) => actions
            .filter_map(|u| u.update.as_ref())
            .find(|a| a.warm_throughput.is_some())
            .map(|a| crate::gsi_updates::index_warm_throughput_only_operation(&a.index_name)),
        Some(BillingMode::Provisioned) if input.provisioned_throughput.is_some() => actions
            .find_map(|u| match (&u.create, &u.update) {
                (Some(c), _) if c.provisioned_throughput.is_none() => Some(&c.index_name),
                (_, Some(a)) if a.provisioned_throughput.is_none() => Some(&a.index_name),
                _ => None,
            })
            .map(|name| {
                format!(
                    "One or more parameter values were invalid: ProvisionedThroughput is not \
                     specified for index: {name}"
                )
            }),
        _ => None,
    }
}

/// The refusals that the service answers ahead of the provisioned-capacity
/// maxima, with the backend's texts. One is `ResourceInUseException` on a
/// table that is not `ACTIVE` (measured 2026-11-27 on CREATING, DELETING and
/// UPDATING tables). The other is an index `Create` naming an index the table
/// holds. The backend makes its own checks again when it applies the change.
///
/// - A CREATING table gets `TableBeingCreated`, a CREATING restore target
///   `TableNotActive`, and a DELETING table `TableBeingDeleted`, the
///   backend's answers to those stored statuses. The service answers a
///   CREATING restore target `ResourceNotFoundException` for its first
///   seconds (3 s on one table, more than 20 s on another), then a refusal
///   whose text depends on the change (#2157).
/// - An UPDATING table is inside the window of an earlier change, and storage
///   keeps it `ACTIVE`. An index `Create` with no table `ProvisionedThroughput`
///   or `BillingMode` beside it gets the text that the service gave it while
///   the table's throughput was updating (#1091, measured 2026-11-17, and
///   2026-12-07 at 1/1 and at 80001 units). Every other request that sets a
///   provisioned throughput gets `capacity_change_in_window`, the backend's
///   answer to a capacity change in the window, whose text the service gave
///   there (measured 2026-11-13 to 2026-11-17), where the backend refuses
///   only a change of the billing mode or the units. The service's text over
///   a maximum is not measured, and neither is its text for an index `Create`
///   beside a table capacity member or after a change other than a throughput
///   change.
fn refuse_ahead_of_the_maxima(
    input: &UpdateTableInput,
    existing: &extenddb_core::types::TableDescription,
) -> Result<(), DynamoDbError> {
    use extenddb_core::types::TableStatus;
    use extenddb_storage::error::StorageError;
    let table = &input.table_name;
    let creates = || {
        input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter_map(|u| u.create.as_ref())
    };
    let refusal = match existing.table_status {
        TableStatus::Active => None,
        TableStatus::Updating
            if input.provisioned_throughput.is_none()
                && input.billing_mode.is_none()
                && creates().next().is_some() =>
        {
            Some(StorageError::IndexesInUse(format!(
                "Attempt to change a resource which is still in use: Can't create or delete \
                 indexes while table IOPS are being updated. Table: {table}"
            )))
        }
        TableStatus::Updating => Some(extenddb_storage::util::capacity_change_in_window(table)),
        TableStatus::Creating if crate::create_table::is_being_created(existing) => {
            Some(StorageError::TableBeingCreated(table.clone()))
        }
        TableStatus::Creating => Some(StorageError::TableNotActive(table.clone())),
        TableStatus::Deleting => Some(StorageError::TableBeingDeleted(table.clone())),
    };
    if let Some(refusal) = refusal {
        return Err(update_table_err_to_dynamo(refusal, table));
    }
    let held = |name: &str| {
        let gsis = existing.global_secondary_indexes.iter().flatten();
        let lsis = existing.local_secondary_indexes.iter().flatten();
        gsis.map(|g| &g.index_name)
            .chain(lsis.map(|l| &l.index_name))
            .any(|n| n == name)
    };
    let taken = creates().find(|c| held(&c.index_name));
    match taken {
        Some(create) => Err(update_table_err_to_dynamo(
            StorageError::IndexAlreadyExists(create.index_name.clone()),
            table,
        )),
        None => Ok(()),
    }
}

/// Refuse a GSI `Create` that takes the table past `limit` indexes. The
/// service counts the table's GSIs and vector indexes and each created GSI,
/// whatever the GSI projects. It answers this text after the `WarmThroughput`
/// rules and ahead of the budget of projected attributes (measured in
/// us-east-1 on 2026-12-19), and ahead of an index `Update` with only
/// `OnDemandThroughput` (measured 2026-12-20). Beside an index `Update` that
/// carries nothing it answers either text, and this check comes after that
/// `Update`'s refusal (measured 2026-12-19 and 2026-12-20). It answers a table
/// that is CREATING and a name that an index of the table holds first
/// (measured 2026-12-19). The stores answer a table that is not ACTIVE and
/// such a name, so this leaves both to the stores. While a GSI or a vector
/// index of the table is not ACTIVE, this check answers the one online index
/// limit when the count would refuse, as the service does with a vector index
/// CREATING (measured 2026-12-19). Below the count, the SQLite and PostgreSQL
/// stores answer that limit for a GSI that is CREATING, and no store answers
/// it for a vector index that is CREATING (#2378). A `Delete` is not
/// subtracted: the service refuses a `Delete` beside a `Create` with the one
/// online index limit (measured 2026-12-12), which this server does not apply
/// to GSI actions alone (#1742, #2417).
fn refuse_past_the_gsi_limit(
    input: &UpdateTableInput,
    existing: &extenddb_core::types::TableDescription,
    limit: usize,
) -> Result<(), DynamoDbError> {
    use extenddb_core::types::{IndexStatus, ONLINE_INDEX_LIMIT, TableStatus};
    if existing.table_status != TableStatus::Active {
        return Ok(());
    }
    let gsis = existing
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default();
    let vector_indexes = existing.vector_indexes.as_deref().unwrap_or_default();
    let held = |name: &str| {
        let lsis = existing.local_secondary_indexes.iter().flatten();
        gsis.iter()
            .map(|g| &g.index_name)
            .chain(lsis.map(|l| &l.index_name))
            .chain(vector_indexes.iter().map(|v| &v.index_name))
            .any(|n| n == name)
    };
    let created = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.create.as_ref())
        .filter(|c| !held(&c.index_name))
        .count();
    if created == 0 || gsis.len() + vector_indexes.len() + created <= limit {
        return Ok(());
    }
    let building = gsis.iter().any(|g| g.index_status != "ACTIVE")
        || vector_indexes
            .iter()
            .any(|v| v.index_status != IndexStatus::Active);
    Err(DynamoDbError::LimitExceededException(if building {
        ONLINE_INDEX_LIMIT.to_owned()
    } else {
        format!(
            "Subscriber limit exceeded: Number of global secondary indexes exceeds per-table \
             limit of {limit}"
        )
    }))
}

/// Refuse an index `Create` whose key attribute, or whose vector attribute,
/// the table already has with another type. The service answers this ahead
/// of a name that an index of the table holds, for a GSI `Create` and for a
/// vector index `Create` (#2472, measured in us-east-1 on 2026-12-20 and
/// 2027-01-01). It checks the key attributes of a created GSI in the order of
/// its key schema, a table key and a GSI key alike, and answers the first one
/// whose type differs. A vector attribute, which is type `L`, differs from
/// any key attribute, an LSI key included (measured 2026-12-15, #2300). A
/// changed definition that the created index does not use is not refused
/// here. The existing element has the key type of the table's key schema,
/// else of the first GSI, else of the first LSI that holds the attribute
/// (measured 2027-01-02: an LSI's RANGE and a GSI's HASH give HASH). For an
/// attribute that two GSIs hold with different key types, the measured table
/// listed the HASH one first, so which of the two gives the key type is not
/// measured. A table that is not ACTIVE, or one with an index that is not
/// ACTIVE, is left to the stores, as in `refuse_past_the_gsi_limit`: while a
/// GSI builds, the service answers the one online index limit first (measured
/// 2027-01-02). So is a vector index `Create` on a table that stays
/// PROVISIONED, which the service answers with the PAY_PER_REQUEST rule first
/// (measured 2027-01-02).
fn refuse_redefined_key_attributes(
    input: &UpdateTableInput,
    existing: &extenddb_core::types::TableDescription,
) -> Result<(), DynamoDbError> {
    use extenddb_core::types::{IndexStatus, KeyType, ScalarAttributeType, TableStatus};
    use extenddb_core::validation::scalar_type_tag;
    let building = existing
        .global_secondary_indexes
        .iter()
        .flatten()
        .any(|g| g.index_status != "ACTIVE")
        || existing
            .vector_indexes
            .iter()
            .flatten()
            .any(|v| v.index_status != IndexStatus::Active);
    if existing.table_status != TableStatus::Active || building {
        return Ok(());
    }
    let key_type_tag = |k: KeyType| match k {
        KeyType::Hash => "HASH",
        KeyType::Range => "RANGE",
    };
    // The type the table defines for `name`, and the key type of the first
    // key schema that holds it.
    let held = |name: &str| -> Option<(ScalarAttributeType, KeyType)> {
        let defined = existing
            .attribute_definitions
            .iter()
            .find(|d| d.attribute_name == name)?;
        let lsis = existing.local_secondary_indexes.iter().flatten();
        let gsis = existing.global_secondary_indexes.iter().flatten();
        let key = std::iter::once(&existing.key_schema)
            .chain(gsis.map(|g| &g.key_schema))
            .chain(lsis.map(|l| &l.key_schema))
            .flatten()
            .find(|k| k.attribute_name == name)?;
        Some((defined.attribute_type, key.key_type))
    };
    let definitions = input.attribute_definitions.as_deref().unwrap_or_default();
    let gsi_creates = input.global_secondary_index_updates.iter().flatten();
    for create in gsi_creates.filter_map(|u| u.create.as_ref()) {
        for key in &create.key_schema {
            let name = key.attribute_name.as_str();
            let new = definitions.iter().find(|d| d.attribute_name == name);
            if let (Some(new), Some((old_type, old_key))) = (new, held(name))
                && new.attribute_type != old_type
            {
                return Err(DynamoDbError::ValidationException(
                    extenddb_core::types::key_attribute_redefines_key(
                        name,
                        scalar_type_tag(old_type),
                        key_type_tag(old_key),
                        scalar_type_tag(new.attribute_type),
                        key_type_tag(key.key_type),
                    ),
                ));
            }
        }
    }
    if !crate::gsi_updates::pay_per_request_after(input, existing.billing_mode_summary.as_ref()) {
        return Ok(());
    }
    let vector_creates = input.vector_index_updates.iter().flatten();
    for create in vector_creates.filter_map(|u| u.create.as_ref()) {
        let name = create.vector_attribute.attribute_name.as_str();
        if let Some((old_type, old_key)) = held(name) {
            return Err(DynamoDbError::ValidationException(
                extenddb_core::types::vector_attribute_redefines_key(
                    name,
                    scalar_type_tag(old_type),
                    key_type_tag(old_key),
                    create.dimensions,
                ),
            ));
        }
    }
    Ok(())
}

/// Map a backend failure from `update_table` onto the wire error.
///
/// A named function rather than an inline closure so every arm is reachable from
/// a unit test. Two of them are not reachable any other way: no in-tree backend
/// yet returns `Unsupported` or `IndexesInUse` from `update_table`, and the
/// vector capability gate refuses vector requests before the backend is called
/// at all, so a wire test cannot provoke either one today.
pub(crate) fn update_table_err_to_dynamo(
    e: extenddb_storage::error::StorageError,
    table_name: &str,
) -> DynamoDbError {
    use extenddb_storage::error::StorageError;
    match e {
        StorageError::TableNotFound(_name) => {
            DynamoDbError::ResourceNotFoundException("Requested resource not found".to_string())
        }
        StorageError::TableNotActive(name) => {
            DynamoDbError::ResourceInUseException(format!("Table {name} is not in ACTIVE state"))
        }
        // The service words a DELETING table (measured 2026-10-24) and a
        // table that CreateTable is still creating (measured 2026-12-18)
        // differently from the other non-ACTIVE statuses.
        StorageError::TableBeingDeleted(name) => crate::create_table::table_being_deleted(&name),
        StorageError::TableBeingCreated(name) => crate::create_table::table_being_created(&name),
        // The service gives a global secondary index `Create` of a name that
        // an ACTIVE index holds the text of a vector index `Create` of one,
        // whichever index family holds the name (measured 2026-12-18). A name
        // that an index still CREATING holds gets `ResourceInUseException`
        // from the service (#2378), which this arm cannot tell apart.
        StorageError::IndexAlreadyExists(_) => DynamoDbError::ValidationException(
            extenddb_core::types::VECTOR_INDEX_ALREADY_EXISTS.to_owned(),
        ),
        StorageError::IndexNotFound(name) => DynamoDbError::ResourceNotFoundException(format!(
            "Requested resource not found: Index {name} for table {table_name}"
        )),
        StorageError::NoOpUpdate(msg) => DynamoDbError::ValidationException(msg),
        StorageError::Validation(msg) => DynamoDbError::ValidationException(msg),
        StorageError::LimitExceeded(msg) => DynamoDbError::LimitExceededException(msg),
        // Not a fault, so deliberately not logged at error level: the backend
        // never claimed the feature. Same mapping CreateTable uses; without this
        // arm a capability refusal fell through to a 500, which tells a caller
        // the server is broken when the request simply cannot be served here.
        StorageError::Unsupported(msg) => DynamoDbError::ValidationException(msg),
        // The change is refused by the resource's current state, not by the
        // request. The backend supplies the whole message because only it knows
        // the state.
        StorageError::IndexesInUse(msg) => DynamoDbError::ResourceInUseException(msg),
        StorageError::Service(e) => crate::create_table::service_err_to_dynamo(e),
        other => {
            log_storage_fault!(other, "storage internal error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
    }
}

#[cfg(test)]
#[path = "update_table_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "update_table_status_tests.rs"]
mod status_tests;
