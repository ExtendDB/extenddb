// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateTable` operation handler.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{BillingMode, UpdateTableInput};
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
/// Returns `ResourceInUseException` if the table is not ACTIVE.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_update_table(
    mut body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    // Per-member enum validation precedes everything else, including the table
    // lookup, matching the measured service ordering. The service answers a
    // TableClass outside its set ahead of the BillingMode fault.
    let table_class = crate::nested_enums::table_class_fault(&body);
    crate::validate_enum_fields(
        &body,
        &[
            crate::EnumField {
                json_name: "BillingMode",
                valid: &["PROVISIONED", "PAY_PER_REQUEST"],
                clause: crate::EnumClause::Named("billingMode"),
            },
            crate::EnumField {
                json_name: "TableThroughputMode",
                valid: &["PROVISIONED", "PAY_PER_REQUEST"],
                clause: crate::EnumClause::Named("tableThroughputMode"),
            },
        ],
    )
    .map_err(|e| table_class.clone().unwrap_or(e))?;

    crate::require_stream_enabled_member(&body)?;
    let enum_faults = crate::nested_enums::EnumFaults::update_table(&mut body)?;
    let mut input: UpdateTableInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;
    if let Some(spec) = input.sse_specification.as_mut() {
        check_sse_member_types(spec)?;
    }
    // The service checks the table name before it answers the table class
    // fault, as on CreateTable (measured 2026-12-02).
    if let Some(fault) = table_class {
        extenddb_core::validation::validate_table_name(&input.table_name, &ctx.limits)?;
        return Err(fault);
    }
    enum_faults.check()?;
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
    // Same per-index rules CreateTable applies, so a malformed index is rejected
    // identically whichever path it arrives by.
    extenddb_core::validation::validate_vector_index_updates(
        input.vector_index_updates.as_ref(),
        input.attribute_definitions.as_deref().unwrap_or_default(),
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
    // only WarmThroughput is accepted (measured 2026-10-23), and so is one
    // carrying only SSESpecification (measured 2026-11-18).
    if input.billing_mode.is_none()
        && input.provisioned_throughput.is_none()
        && input.deletion_protection_enabled.is_none()
        && input.stream_specification.is_none()
        && input.table_class.is_none()
        && input.on_demand_throughput.is_none()
        && input.warm_throughput.is_none()
        && input.sse_specification.is_none()
        && !has_gsi_updates
        && !has_vector_updates
    {
        return Err(DynamoDbError::ValidationException(
            "At least one of BillingMode, ProvisionedThroughput, DeletionProtectionEnabled, StreamSpecification, GlobalSecondaryIndexUpdates, or WarmThroughput must be specified".to_owned(),
        ));
    }

    // Validate: enabling streams requires a view type.
    if let Some(spec) = &input.stream_specification
        && spec.stream_enabled
        && spec.stream_view_type.is_none()
    {
        return Err(DynamoDbError::ValidationException(
            "StreamViewType must be specified when StreamEnabled is true".to_owned(),
        ));
    }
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

    // Switching to PROVISIONED requires explicit throughput values.
    if matches!(input.billing_mode, Some(BillingMode::Provisioned))
        && input.provisioned_throughput.is_none()
    {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: ProvisionedThroughput must be specified when changing BillingMode to PROVISIONED".to_owned(),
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

    // Validate throughput values (must be > 0).
    if let Some(ref tp) = input.provisioned_throughput
        && (tp.read_capacity_units < 1 || tp.write_capacity_units < 1)
    {
        return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: ReadCapacityUnits and WriteCapacityUnits must each be at least 1".to_owned(),
            ));
    }

    // `check_sse_member_types` has read an Enabled written as a string. The
    // service reads a specification without Enabled that names SSEType or
    // KMSMasterKeyId as one with Enabled true (measured 2026-11-18), and a
    // null Enabled as absent (measured 2026-12-02: a null Enabled beside
    // AES256 gets the AES256 sentence). The backends read Enabled as a
    // boolean.
    if let Some(spec) = input.sse_specification.as_mut() {
        let named = |k: &str| spec.get(k).is_some_and(|v| !v.is_null());
        let implied = spec.get("Enabled").is_none_or(Value::is_null)
            && (named("SSEType") || named("KMSMasterKeyId"));
        let enabled = spec
            .get("Enabled")
            .and_then(Value::as_bool)
            .or(implied.then_some(true));
        if let (Some(enabled), Some(members)) = (enabled, spec.as_object_mut()) {
            members.insert("Enabled".to_owned(), Value::Bool(enabled));
        }
    }
    // The service answers these after a BillingMode of PROVISIONED without
    // ProvisionedThroughput, and before the table lookup (measured
    // 2026-11-18).
    crate::create_table::check_sse_specification(input.sse_specification.as_ref())?;
    // A specification travels alone, refused before the table lookup
    // (measured 2026-11-18 beside each of these). A stream change beside
    // ProvisionedThroughput answers its own sentence first (measured
    // 2026-11-18), and beside WarmThroughput the specification gets the same
    // sentence from the WarmThroughput rule below.
    if input.sse_specification.is_some()
        && !(input.stream_specification.is_some() && input.provisioned_throughput.is_some())
        && (input.billing_mode.is_some()
            || input.provisioned_throughput.is_some()
            || input.deletion_protection_enabled.is_some()
            || input.stream_specification.is_some()
            || input.table_class.is_some()
            || input.on_demand_throughput.is_some()
            || has_gsi_updates)
    {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::validation::SSE_MUST_BE_ONLY_OPERATION.to_owned(),
        ));
    }

    // A table-level WarmThroughput stands alone in its request, with the
    // measured per-companion sentences (measured 2026-10-23). Checked before
    // the value rules, as the service does: it fired on requests whose values
    // were otherwise valid. GlobalSecondaryIndexUpdates is accepted beside it.
    extenddb_core::validation::validate_warm_throughput_is_only_operation(&input)?;

    crate::gsi_updates::validate_gsi_updates(&input)?;

    // A stream change is refused beside some other changes, and nothing
    // applies (measured 2026-10-24 and 2026-11-11). TableClass gets its
    // only-operation sentence before the table is read, as the service answers
    // for a missing table. Billing or throughput (the IOPS sentence), an index
    // Create or Delete (the index sentence), and an index WarmThroughput or
    // DeletionProtection (their only-operation sentences) are refused by
    // `stream_change_companion`, after the index checks above and the stream
    // state check below. Not measured: the order of TableClass against those;
    // the order of the stream state refusals against the index, WarmThroughput
    // and DeletionProtection sentences (measured against the IOPS sentence and
    // a bare index Update only); and OnDemandThroughput beside a stream change,
    // which stays accepted.
    if input.stream_specification.is_some() && input.table_class.is_some() {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::validation::TABLE_CLASS_MUST_BE_ONLY_OPERATION.to_owned(),
        ));
    }
    let companion = stream_change_companion(&input);

    // A created GSI's projected attributes count toward the table's limit
    // together with the indexes it already has: the total CreateTable checks,
    // and so the total a restore of this table's backups checks.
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
    // A specification that disables encryption is refused on a table with the
    // default encryption, after the table lookup (measured 2026-11-18).
    let disables_sse = input
        .sse_specification
        .as_ref()
        .is_some_and(|spec| spec.get("Enabled") != Some(&Value::Bool(true)));
    if companion.is_some()
        || projects_attributes
        || touches_warm
        || bare_update
        || switches_to_on_demand
        || disables_sse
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
            .map_err(|e| update_table_err_to_dynamo(e, &input.table_name))?;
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
        if disables_sse && existing.sse_description.is_none() {
            return Err(DynamoDbError::ValidationException(
                "One or more parameter values were invalid: Table is already encrypted by default"
                    .to_owned(),
            ));
        }
        if let Some(updates) = &input.global_secondary_index_updates
            && projects_attributes
        {
            extenddb_core::validation::validate_projected_attribute_total(
                projected_after_gsi_updates(&existing, updates),
            )?;
        }
        if bare_update {
            let pay_per_request = crate::gsi_updates::pay_per_request_after(
                &input,
                existing.billing_mode_summary.as_ref(),
            );
            crate::gsi_updates::refuse_bare_updates(&input, pay_per_request)?;
        }
        if touches_warm {
            crate::warm_throughput::validate_warm_throughput_updates(&input, &existing)?;
        }
        if switches_to_on_demand {
            // After every validation: the client cannot send WarmThroughput
            // beside BillingMode, so this is the only way both reach a backend.
            input.warm_throughput =
                crate::warm_throughput::on_demand_switch_warm_throughput(&existing);
        }
    }

    let table_name = input.table_name.clone();
    // Kept for the post-condition check below, since `input` is moved into the
    // backend call.
    let vector_index_updates = input.vector_index_updates.clone();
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
    let output = extenddb_core::types::UpdateTableOutput {
        table_description: desc,
    };
    serialize_output(&output)
}

/// The sentence the service refuses a stream change with when the same
/// `UpdateTable` also changes the table's billing or throughput, creates or
/// deletes an index, sets an index's `WarmThroughput`, or changes deletion
/// protection. `None` when the request carries no stream change or no such
/// companion; an index `Update` without `WarmThroughput` is not one (measured
/// 2026-11-11). With both the billing and the index companion present the
/// IOPS sentence is answered (measured); the order of the WarmThroughput and
/// deletion-protection sentences against the others is not measured.
fn stream_change_companion(input: &UpdateTableInput) -> Option<&'static str> {
    use extenddb_core::validation::{
        DELETION_PROTECTION_MUST_BE_ONLY_OPERATION, INDEX_CHANGE_WITH_STREAM_CHANGE,
        WARM_THROUGHPUT_MUST_BE_ONLY_OPERATION,
    };
    input.stream_specification.as_ref()?;
    if input.billing_mode.is_some() || input.provisioned_throughput.is_some() {
        return Some(
            "One or more parameter values were invalid: You cannot modify stream status while updating table IOPS",
        );
    }
    if input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .any(|u| u.create.is_some() || u.delete.is_some())
    {
        return Some(INDEX_CHANGE_WITH_STREAM_CHANGE);
    }
    // An index Update's, since a Create answered above; a table-level
    // WarmThroughput beside a stream change is refused earlier, by
    // `validate_warm_throughput_is_only_operation`.
    if crate::warm_throughput::touches_warm_throughput(input) {
        return Some(WARM_THROUGHPUT_MUST_BE_ONLY_OPERATION);
    }
    if input.deletion_protection_enabled.is_some() {
        return Some(DELETION_PROTECTION_MUST_BE_ONLY_OPERATION);
    }
    None
}

/// The table's projected `NonKeyAttributes` once `updates` apply: its LSIs,
/// its GSIs that are not deleted, and the GSIs created.
fn projected_after_gsi_updates(
    existing: &extenddb_core::types::TableDescription,
    updates: &[extenddb_core::types::GlobalSecondaryIndexUpdate],
) -> usize {
    let deleted = |name: &str| {
        updates
            .iter()
            .filter_map(|u| u.delete.as_ref())
            .any(|d| d.index_name == name)
    };
    extenddb_core::validation::projected_non_key_attribute_count(
        existing
            .global_secondary_indexes
            .iter()
            .flatten()
            .filter(|g| !deleted(&g.index_name))
            .map(|g| &g.projection)
            .chain(
                existing
                    .local_secondary_indexes
                    .iter()
                    .flatten()
                    .map(|l| &l.projection),
            )
            .chain(
                updates
                    .iter()
                    .filter_map(|u| u.create.as_ref())
                    .map(|c| &c.projection),
            ),
    )
}

/// Refuses an `SSESpecification` that is not a JSON object, an `Enabled` that
/// is not a boolean once [`crate::create_table::read_sse_enabled`] has read a
/// string, and an `SSEType` or `KMSMasterKeyId` that is not a string, as the
/// service refuses them while it reads the body. Measured 2026-11-25: `"x"`
/// gets `Unexpected field type` and an `SSEType` of 5 gets `NUMBER_VALUE
/// cannot be converted to String`. Measured 2026-12-02: an `Enabled` of 1 or
/// 0 gets `NUMBER_VALUE cannot be converted to Boolean`, of `[true]` no
/// message, and of `{}` the structure message. The other texts are those of
/// [`crate::streams_iterator_params::check_member_types`].
fn check_sse_member_types(spec: &mut Value) -> Result<(), DynamoDbError> {
    if !spec.is_object() {
        return Err(DynamoDbError::SerializationException(
            "Unexpected field type".to_owned(),
        ));
    }
    crate::create_table::read_sse_enabled(Some(&mut *spec))?;
    crate::streams_iterator_params::check_member_types(
        spec,
        &[
            ("Enabled", "Boolean"),
            ("SSEType", "String"),
            ("KMSMasterKeyId", "String"),
        ],
    )
}

/// Map a backend failure from `update_table` onto the wire error.
///
/// A named function rather than an inline closure so every arm is reachable from
/// a unit test. Two of them are not reachable any other way: no in-tree backend
/// yet returns `Unsupported` or `IndexesInUse` from `update_table`, and the
/// vector capability gate refuses vector requests before the backend is called
/// at all, so a wire test cannot provoke either one today.
fn update_table_err_to_dynamo(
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
        StorageError::IndexAlreadyExists(name) => DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Index already exists: {name}"
        )),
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
        other => {
            tracing::error!(internal_error = %other, "storage internal error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
    }
}

#[cfg(test)]
#[path = "update_table_tests.rs"]
mod tests;
