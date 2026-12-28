// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeTimeToLive` and `UpdateTimeToLive` operation handlers.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    DescribeTimeToLiveInput, DescribeTimeToLiveOutput, TableStatus, TimeToLiveDescription,
    TimeToLiveSpecification, TimeToLiveSpecificationOutput, TimeToLiveStatus,
    UpdateTimeToLiveInput, UpdateTimeToLiveOutput,
};
use extenddb_core::validation::validate_table_name;
use extenddb_storage::error::StorageError;
use serde_json::Value;

use crate::OperationContext;
use crate::serialize_output;

/// Gate a `DescribeTimeToLive` request on the table's catalog status.
///
/// The service refuses the call while the table is `CREATING` or `DELETING`,
/// with one sentence that names the state, and serves it while the table is
/// `ACTIVE` or `UPDATING`. Measured: `DELETING` on 2026-10-25 on three tables,
/// the refusal coming back before and after an `UpdateTimeToLive` inside the
/// same window; `CREATING` and `UPDATING` on 2026-10-26, five calls each.
/// `UpdateTimeToLive` has its own refusal, see [`table_is_deleting`].
fn check_describe_status(status: TableStatus) -> Result<(), DynamoDbError> {
    let state = match status {
        TableStatus::Creating => "CREATING",
        TableStatus::Deleting => "DELETING",
        TableStatus::Active | TableStatus::Updating => return Ok(()),
    };
    Err(DynamoDbError::ValidationException(
        extenddb_core::error::error_message(
            extenddb_core::error::ErrorMessageKey::DescribeTtlInState,
            &[state],
        ),
    ))
}

/// Handle `DescribeTimeToLive` — return TTL configuration for a table.
///
/// # Errors
///
/// Returns `ValidationException` if the table is `CREATING` or `DELETING`.
/// Returns `ResourceNotFoundException` if the table does not exist.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_describe_time_to_live(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: DescribeTimeToLiveInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    validate_table_name(&input.table_name, &ctx.limits)?;

    // The TTL columns live on the catalog row, which outlives the status
    // change, so the read below answers for a DELETING table too: the status
    // is what decides, and the key-info read cannot supply it.
    let status = crate::table_lifecycle::read_table_description(&input.table_name, ctx)
        .await
        .map_err(storage_to_dynamo)?
        .table_status;
    check_describe_status(status)?;

    let desc = ctx
        .storage
        .describe_ttl(&ctx.account_id, &input.table_name)
        .await
        .map_err(storage_to_dynamo)?;

    let output = DescribeTimeToLiveOutput {
        time_to_live_description: desc,
    };
    serialize_output(&output)
}

/// Gate an `UpdateTimeToLive` request on the table's current TTL state.
///
/// A table mid-transition rejects further changes: the backfill and the queue
/// drain are both keyed to the current generation, and admitting a toggle now
/// would race them. The client retries once the transition lands (matching
/// DynamoDB, which also refuses updates in ENABLING and DISABLING).
///
/// With TTL enabled, a request that names another attribute is refused in
/// both forms, and the message carries the stored name. The comparison is
/// byte-exact: `DynamoDB` refuses `TTL` and `ttl ` for a table enabled on
/// `ttl`. Steady states otherwise reject only the idempotent no-op.
fn check_ttl_transition(
    current: &TimeToLiveDescription,
    requested: &TimeToLiveSpecification,
) -> Result<(), DynamoDbError> {
    match current.time_to_live_status {
        TimeToLiveStatus::Enabling | TimeToLiveStatus::Disabling => {
            Err(DynamoDbError::ValidationException(
                "Time to live is being updated for this table. Retry the request once the \
                 current change completes."
                    .to_owned(),
            ))
        }
        TimeToLiveStatus::Enabled => match current.attribute_name.as_deref() {
            Some(stored) if stored != requested.attribute_name => {
                Err(DynamoDbError::ValidationException(format!(
                    "TimeToLive is active on a different AttributeName: current AttributeName \
                     is {stored}"
                )))
            }
            _ if requested.enabled => Err(DynamoDbError::ValidationException(
                "TimeToLive is already enabled".to_owned(),
            )),
            _ => Ok(()),
        },
        TimeToLiveStatus::Disabled if !requested.enabled => Err(
            DynamoDbError::ValidationException("TimeToLive is already disabled".to_owned()),
        ),
        TimeToLiveStatus::Disabled => Ok(()),
    }
}

/// Whether `table_name` is `DELETING`, for [`handle_update_time_to_live`].
///
/// In the window the service runs the TTL state checks first: a second enable
/// answers `TimeToLive is already enabled`, a request naming another attribute
/// of an enabled table answers that check's text, and a disable of a disabled
/// table answers `TimeToLive is already disabled`. A request that would change
/// the TTL answers `ResourceInUseException` (measured 2026-12-28, six windows
/// of 4.3 to 9.9 s). The service serves such a change for a short time after
/// `DeleteTable` returns, which ended between 0.0 and 2.5 s in those windows;
/// ExtendDB refuses it for the whole window. A failed status read answers
/// `false`, so the request goes on and the read after the write decides the
/// index work, as before.
async fn table_is_deleting(table_name: &str, ctx: &OperationContext) -> bool {
    match crate::table_lifecycle::read_table_description(table_name, ctx).await {
        Ok(desc) => desc.table_status == TableStatus::Deleting,
        Err(e) => {
            tracing::warn!("TTL status read failed for {table_name}, the write goes on: {e}");
            false
        }
    }
}

/// The TTL description the state checks see on a `DELETING` table. The
/// service reports `ENABLED` and `DISABLED` at once after a change (measured
/// 2026-12-28), so it has no `ENABLING` or `DISABLING` state in the window to
/// answer for. ExtendDB can hold one there: an enable whose write lands after
/// `DeleteTable` marked the row builds no index, so PostgreSQL and Cassandra
/// read `ENABLING` until the table is gone. Such a row is checked as the state
/// it moves to.
fn settled(mut current: TimeToLiveDescription) -> TimeToLiveDescription {
    current.time_to_live_status = match current.time_to_live_status {
        TimeToLiveStatus::Enabling | TimeToLiveStatus::Enabled => TimeToLiveStatus::Enabled,
        TimeToLiveStatus::Disabling | TimeToLiveStatus::Disabled => TimeToLiveStatus::Disabled,
    };
    current
}

/// Handle `UpdateTimeToLive`: enable or disable TTL on a table attribute.
///
/// When enabling, kicks off creation of a `PostgreSQL` expression index on the
/// TTL attribute. When disabling, marks TTL disabled (sweeper stops) then
/// drops the index.
///
/// # Errors
///
/// Returns `ValidationException` if the attribute name is empty, if TTL is
/// already in the requested state (idempotency check), or if TTL is enabled
/// on an attribute other than the one the request names.
/// Returns `ResourceInUseException` if the table is `DELETING` and the
/// request passed those checks.
/// Returns `ResourceNotFoundException` if the table does not exist.
/// Returns `InternalServerError` on storage failures.
pub async fn handle_update_time_to_live(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: UpdateTimeToLiveInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    validate_table_name(&input.table_name, &ctx.limits)?;
    validate_ttl_attribute_name(&input.time_to_live_specification.attribute_name)?;

    let deleting = table_is_deleting(&input.table_name, ctx).await;
    let mut current = ctx
        .storage
        .describe_ttl(&ctx.account_id, &input.table_name)
        .await
        .map_err(storage_to_dynamo)?;
    if deleting {
        current = settled(current);
    }

    check_ttl_transition(&current, &input.time_to_live_specification)?;
    if deleting {
        return Err(DynamoDbError::ResourceInUseException(
            extenddb_core::error::error_message(
                extenddb_core::error::ErrorMessageKey::TtlTableBeingDeleted,
                &[&input.table_name],
            ),
        ));
    }

    // Resolve the old attribute before committing the disable. If the catalog
    // is inconsistent, fail without leaving a partially applied request.
    let ttl_attribute_to_drop = if !input.time_to_live_specification.enabled {
        Some(current.attribute_name.clone().ok_or_else(|| {
            DynamoDbError::InternalServerError("TTL attribute is missing".to_owned())
        })?)
    } else {
        None
    };

    ctx.storage
        .update_ttl(
            &ctx.account_id,
            &input.table_name,
            &input.time_to_live_specification.attribute_name,
            input.time_to_live_specification.enabled,
        )
        .await
        .map_err(storage_to_dynamo)?;

    // The status decides whether the index work below runs at all. It is read
    // again after the write, so a delete that marked the row after the check
    // above and before this read is seen here. A mark that lands after this read and before the
    // index statements is not: that work then runs on a DELETING table. A
    // missing row means the delete finished after the write and removed the
    // row the write landed on, so there is no index left to change. A failed
    // read skips an enable's index work, with a warning, as a failed index
    // statement below does: the write is made, and the TTL worker's
    // pending-index pass builds the index later. A disable's drop runs after
    // a failed read: skipped, the index would stay on an ACTIVE table on
    // SQLite and MongoDB, where no later pass drops it (PostgreSQL's TTL
    // worker drops a disabled table's index on its next pass).
    let skip_index_ddl =
        match crate::table_lifecycle::read_table_description(&input.table_name, ctx).await {
            Ok(desc) => desc.table_status == TableStatus::Deleting,
            Err(StorageError::TableNotFound(_)) => true,
            Err(e) if input.time_to_live_specification.enabled => {
                tracing::warn!("TTL index work skipped for {}: {e}", input.table_name);
                true
            }
            Err(e) => {
                tracing::warn!(
                    "TTL status read failed for {}, the index drop runs: {e}",
                    input.table_name
                );
                false
            }
        };

    if skip_index_ddl {
        // No index DDL for a table being deleted: the delete removes its data
        // table or collection with the index, so the catalog write above is
        // the whole change. If it ran, a PostgreSQL DROP INDEX would retry for
        // up to 5 s behind whatever holds the data table, and the table's
        // data-plane requests would queue behind each attempt; a MongoDB
        // create_index on the dropped collection would create the collection
        // again, and no catalog document would be left to name it.
    } else if input.time_to_live_specification.enabled {
        // Backends that report ENABLING (Cassandra, PostgreSQL) get the
        // backfill kicked off in the background: it is a full table scan, and
        // awaiting it made the API call take as long as the table is large.
        // The caller sees ENABLING until readiness is published; if the task
        // dies unfinished, the TTL worker's pending-index pass retries (on
        // Cassandra, from the durable cursor). Backends that report Enabled
        // immediately (SQLite, MongoDB) keep the awaited call: detaching it
        // would leave a table claiming Enabled while its index does not yet
        // exist, with no observable transition state.
        let transitional = ctx
            .storage
            .describe_ttl(&ctx.account_id, &input.table_name)
            .await
            .map(|d| d.time_to_live_status == TimeToLiveStatus::Enabling)
            .unwrap_or(false);
        if transitional {
            let storage = ctx.storage.clone();
            let account_id = ctx.account_id.clone();
            let table_name = input.table_name.clone();
            let attr = input.time_to_live_specification.attribute_name.clone();
            #[allow(
                clippy::disallowed_methods,
                reason = "reached only when the backend reports Enabling; the SQLite backend, \
                          the only one in the wasm build, reports Enabled or Disabled"
            )]
            tokio::spawn(async move {
                if let Err(e) = storage
                    .create_ttl_index(&account_id, &table_name, &attr)
                    .await
                {
                    tracing::warn!("TTL queue backfill deferred for {table_name}: {e}");
                }
            });
        } else if let Err(e) = ctx
            .storage
            .create_ttl_index(
                &ctx.account_id,
                &input.table_name,
                &input.time_to_live_specification.attribute_name,
            )
            .await
        {
            tracing::warn!("TTL index creation deferred for {}: {e}", input.table_name);
        }
    } else {
        // Disable path: metadata already updated (sweeper won't pick up this table).
        // Drop the index. Safe because sweeper checks ttl_index_ready which is now FALSE.
        if let Some(ttl_attribute) = ttl_attribute_to_drop.as_deref()
            && let Err(e) = ctx
                .storage
                .drop_ttl_index(&ctx.account_id, &input.table_name, ttl_attribute)
                .await
        {
            tracing::warn!("TTL index drop failed for {}: {e}", input.table_name);
        }
    }

    let output = UpdateTimeToLiveOutput {
        time_to_live_specification: TimeToLiveSpecificationOutput {
            attribute_name: input.time_to_live_specification.attribute_name,
            enabled: input.time_to_live_specification.enabled,
        },
    };
    serialize_output(&output)
}

/// Validate a TTL attribute name.
///
/// Real `DynamoDB` allows any UTF-8 (1–255 bytes). However, the TTL attribute
/// name is interpolated into `PostgreSQL` DDL (expression index creation) where
/// parameterized queries are not possible. We use a strict allowlist:
/// `^[a-zA-Z0-9._-]+$` (1–255 bytes). This eliminates the entire class of
/// SQL injection risk. See `docs/differences-from-dynamodb.md`.
///
/// Defense-in-depth per `docs/adr/sql-injection-defense.md`.
fn validate_ttl_attribute_name(name: &str) -> Result<(), DynamoDbError> {
    if name.is_empty() || name.len() > 255 {
        return Err(DynamoDbError::ValidationException(
            "TimeToLiveSpecification.AttributeName must be between 1 and 255 characters".to_owned(),
        ));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        return Err(DynamoDbError::ValidationException(
            "TimeToLiveSpecification.AttributeName contains invalid characters".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn storage_to_dynamo(e: StorageError) -> DynamoDbError {
    match e {
        // A backend's refusal of the request (the Cassandra backend refuses
        // TTL on a table with an asynchronously propagated GSI): a client
        // error, which SDKs do not retry.
        StorageError::Validation(msg) => DynamoDbError::ValidationException(msg),
        StorageError::TableNotFound(_name) => {
            DynamoDbError::ResourceNotFoundException("Requested resource not found".to_string())
        }
        StorageError::TableNotActive(name) => {
            DynamoDbError::ResourceInUseException(format!("Table {name} is not in ACTIVE state"))
        }
        StorageError::Service(e) => crate::create_table::service_err_to_dynamo(e),
        other => {
            log_storage_fault!(other, "storage internal error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_ttl_attribute_names() {
        assert!(validate_ttl_attribute_name("ttl").is_ok());
        assert!(validate_ttl_attribute_name("TTL_field").is_ok());
        assert!(validate_ttl_attribute_name("my.ttl-attr").is_ok());
        assert!(validate_ttl_attribute_name("a").is_ok());
        assert!(validate_ttl_attribute_name("A0_.-z9").is_ok());
    }

    #[test]
    fn empty_name_rejected() {
        assert!(validate_ttl_attribute_name("").is_err());
    }

    #[test]
    fn too_long_name_rejected() {
        let long = "a".repeat(256);
        assert!(validate_ttl_attribute_name(&long).is_err());
    }

    #[test]
    fn max_length_accepted() {
        let max = "a".repeat(255);
        assert!(validate_ttl_attribute_name(&max).is_ok());
    }

    /// DescribeTimeToLive is refused while the table is CREATING or DELETING,
    /// with the service's sentence for each byte for byte, and served while it
    /// is ACTIVE or UPDATING.
    #[test]
    fn describe_is_refused_while_creating_or_deleting() {
        for (status, sentence) in [
            (
                TableStatus::Deleting,
                "Cannot describe time to live while table is in DELETING state: \
                 Current table state is DELETING",
            ),
            (
                TableStatus::Creating,
                "Cannot describe time to live while table is in CREATING state: \
                 Current table state is CREATING",
            ),
        ] {
            match check_describe_status(status).unwrap_err() {
                DynamoDbError::ValidationException(msg) => assert_eq!(msg, sentence),
                other => panic!("expected ValidationException for {status:?}, got {other:?}"),
            }
        }
        for status in [TableStatus::Active, TableStatus::Updating] {
            assert!(
                check_describe_status(status).is_ok(),
                "{status:?} must be served"
            );
        }
    }

    #[test]
    fn transition_gate() {
        use TimeToLiveStatus::{Disabled, Disabling, Enabled, Enabling};
        const BEING_UPDATED: &str = "Time to live is being updated for this table. Retry the \
                                     request once the current change completes.";
        const OTHER_ATTRIBUTE: &str =
            "TimeToLive is active on a different AttributeName: current AttributeName is ttl";
        const ALREADY_ENABLED: &str = "TimeToLive is already enabled";
        const ALREADY_DISABLED: &str = "TimeToLive is already disabled";
        // (stored state, stored name, request Enabled, request name, answer).
        // The ENABLED rows are what DynamoDB answers for a table enabled on
        // `ttl` (measured 2026-11-21 in us-east-1); the comparison is
        // byte-exact, so `TTL` and `ttl ` are other attributes (the handler's
        // charset check refuses the space before this gate sees it). A disable
        // with the stored name is admitted: the service's cooldown is a
        // documented difference. The name check does not apply to
        // mid-transition rows or to rows without a stored name.
        let rows = [
            (Disabled, None, true, "ttl", Ok(())),
            (Disabled, None, false, "other", Err(ALREADY_DISABLED)),
            (Enabled, Some("ttl"), true, "ttl", Err(ALREADY_ENABLED)),
            (Enabled, Some("ttl"), false, "ttl", Ok(())),
            (Enabled, Some("ttl"), true, "expires", Err(OTHER_ATTRIBUTE)),
            (Enabled, Some("ttl"), false, "other", Err(OTHER_ATTRIBUTE)),
            (Enabled, Some("ttl"), true, "TTL", Err(OTHER_ATTRIBUTE)),
            (Enabled, Some("ttl"), false, "TTL", Err(OTHER_ATTRIBUTE)),
            (Enabled, Some("ttl"), true, "ttl ", Err(OTHER_ATTRIBUTE)),
            (Enabled, Some("ttl"), false, "ttl ", Err(OTHER_ATTRIBUTE)),
            (Enabled, None, true, "ttl", Err(ALREADY_ENABLED)),
            (Enabled, None, false, "ttl", Ok(())),
            (Enabling, Some("ttl"), true, "expires", Err(BEING_UPDATED)),
            (Enabling, Some("ttl"), false, "ttl", Err(BEING_UPDATED)),
            (Disabling, None, true, "ttl", Err(BEING_UPDATED)),
            (Disabling, None, false, "other", Err(BEING_UPDATED)),
        ];
        for (status, stored, enabled, name, expected) in rows {
            let current = TimeToLiveDescription {
                time_to_live_status: status,
                attribute_name: stored.map(str::to_owned),
            };
            let requested = TimeToLiveSpecification {
                enabled,
                attribute_name: name.to_owned(),
            };
            let result = check_ttl_transition(&current, &requested);
            let answer: Result<(), &str> = match &result {
                Ok(()) => Ok(()),
                Err(DynamoDbError::ValidationException(message)) => Err(message),
                Err(other) => panic!("{status:?} {stored:?} {enabled} {name:?}: {other:?}"),
            };
            assert_eq!(
                answer, expected,
                "{status:?} stored {stored:?}, request Enabled={enabled} AttributeName={name:?}"
            );
        }
    }

    #[test]
    fn a_backend_validation_refusal_is_a_validation_exception() {
        let msg = "Time to Live cannot be enabled on table t: index g is asynchronous";
        match storage_to_dynamo(StorageError::Validation(msg.to_owned())) {
            DynamoDbError::ValidationException(m) => assert_eq!(m, msg),
            other => panic!("expected ValidationException, got {other:?}"),
        }
        // Liveness: a fault is still an internal error.
        assert!(matches!(
            storage_to_dynamo(StorageError::Internal("boom".to_owned())),
            DynamoDbError::InternalServerError(_)
        ));
    }

    #[test]
    fn special_chars_rejected() {
        assert!(validate_ttl_attribute_name("it's").is_err());
        assert!(validate_ttl_attribute_name("a\"b").is_err());
        assert!(validate_ttl_attribute_name("a\\b").is_err());
        assert!(validate_ttl_attribute_name("a\0b").is_err());
        assert!(validate_ttl_attribute_name("a b").is_err());
        assert!(validate_ttl_attribute_name("a/b").is_err());
        assert!(validate_ttl_attribute_name("a#b").is_err());
        assert!(validate_ttl_attribute_name("a:b").is_err());
        assert!(validate_ttl_attribute_name("café").is_err());
    }
}
