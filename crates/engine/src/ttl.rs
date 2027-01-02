// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeTimeToLive` and `UpdateTimeToLive` operation handlers.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    DescribeTimeToLiveInput, DescribeTimeToLiveOutput, TableDescription, TableStatus,
    TimeToLiveDescription, TimeToLiveSpecification, TimeToLiveSpecificationOutput,
    TimeToLiveStatus, UpdateTimeToLiveInput, UpdateTimeToLiveOutput, epoch_seconds_now,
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
/// `UpdateTimeToLive` has its own refusal, see [`deleting_for`].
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

/// How long a `DELETING` table serves a TTL change: the service served an
/// enable sent 0.1, 0.5 and 1.0 s after `DeleteTable` returned, two tables
/// each (measured 2026-12-31), and refused one from 0.76 to 2.44 s in other
/// windows (measured 2026-12-28 and 2026-12-29). shortcut: the service's
/// cutoff varies from window to window; this is the one value both runs of
/// every measured time agree on.
const DELETING_SERVED_SECONDS: f64 = 1.0;

/// How long `table_name` has been `DELETING`, for
/// [`handle_update_time_to_live`], or `None` when it is not `DELETING`.
///
/// In the window the service runs the TTL state checks first: a second enable
/// answers `TimeToLive is already enabled`, a request naming another attribute
/// of an enabled table answers that check's text, and a disable of a disabled
/// table answers `TimeToLive is already disabled`. A request that would change
/// the TTL is served for the first moments of the window and answers
/// `ResourceInUseException` after (measured 2026-12-28, six windows of 4.3 to
/// 9.9 s; see [`DELETING_SERVED_SECONDS`]). A backend that does not record
/// when the window began (Cassandra, whose only `DELETING` row is a restore
/// target being removed) reports it as begun long ago. A failed status read
/// answers `None`, so the request goes on and the read after the write
/// decides the index work, as before; a missing table is left to the TTL read
/// below, which refuses it.
async fn deleting_for(table_name: &str, ctx: &OperationContext) -> Option<f64> {
    match crate::table_lifecycle::read_table_description(table_name, ctx).await {
        Ok(desc) if desc.table_status == TableStatus::Deleting => Some(
            desc.deleting_since
                .map_or(f64::INFINITY, |at| epoch_seconds_now() - at),
        ),
        Ok(_) | Err(StorageError::TableNotFound(_)) => None,
        Err(e) => {
            tracing::warn!("TTL status read failed for {table_name}, the write goes on: {e}");
            None
        }
    }
}

/// The TTL description the state checks see on a `DELETING` table. The
/// service reports `ENABLED` and `DISABLED` at once after a change (measured
/// 2026-12-28), so it has no `ENABLING` or `DISABLING` state in the window to
/// answer for. ExtendDB can hold one there: an enable served in the window,
/// or one whose write lands after `DeleteTable` marked the row, builds no
/// index, so PostgreSQL reads `ENABLING` until the table is gone (Cassandra
/// too, for a restore target being removed). Such a row is checked as the
/// state it moves to.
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
/// Returns `ResourceInUseException` if the table has been `DELETING` for
/// [`DELETING_SERVED_SECONDS`] or longer and the request passed those checks.
/// Returns `ResourceNotFoundException` if the table does not exist or is
/// `CREATING` and less than 2 s old, and `ResourceInUseException` on an older
/// `CREATING` table or a restore target (see [`refusal_for_status`]).
/// Returns `InternalServerError` on storage failures.
pub async fn handle_update_time_to_live(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: UpdateTimeToLiveInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    validate_table_name(&input.table_name, &ctx.limits)?;
    validate_ttl_attribute_name(&input.time_to_live_specification.attribute_name)?;

    let deleting_for = deleting_for(&input.table_name, ctx).await;
    let mut current = ctx
        .storage
        .describe_ttl(&ctx.account_id, &input.table_name)
        .await
        .map_err(storage_to_dynamo)?;
    if deleting_for.is_some() {
        current = settled(current);
    }

    if let Err(refusal) = check_ttl_transition(&current, &input.time_to_live_specification) {
        return Err(refusal_by_status(&input.table_name, ctx, refusal, false).await);
    }
    if deleting_for.is_some_and(|secs| secs >= DELETING_SERVED_SECONDS) {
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

    match ctx
        .storage
        .update_ttl(
            &ctx.account_id,
            &input.table_name,
            &input.time_to_live_specification.attribute_name,
            input.time_to_live_specification.enabled,
        )
        .await
    {
        Ok(()) => {}
        Err(e @ StorageError::TableNotActive(_)) => {
            return Err(
                refusal_by_status(&input.table_name, ctx, storage_to_dynamo(e), true).await,
            );
        }
        Err(e) => return Err(storage_to_dynamo(e)),
    }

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

/// The answer to an `UpdateTimeToLive` that a TTL state check (`write`
/// false) or the storage write (`write` true) refused: the one
/// [`refusal_for_status`] gives for the table's status, or `refusal`. The
/// status is read only on these paths, so a served request reads it once,
/// after its write, as before.
async fn refusal_by_status(
    table_name: &str,
    ctx: &OperationContext,
    refusal: DynamoDbError,
    write: bool,
) -> DynamoDbError {
    let read = crate::table_lifecycle::read_table_description(table_name, ctx).await;
    if let Err(e) = &read
        && !matches!(e, StorageError::TableNotFound(_))
    {
        tracing::warn!("status read for a refused UpdateTimeToLive on {table_name}: {e}");
    }
    refusal_for_status(table_name, &read, epoch_seconds_now(), write).unwrap_or(refusal)
}

/// The service's answer to a refused `UpdateTimeToLive` on the table `read`
/// describes at `now`, or `None` to keep the refusal. Measured 2026-12-25 and
/// 2026-12-30, two tables each:
///
/// - A table `CreateTable` is creating answers both forms as missing for its
///   first 1.4 to 2.9 s, the window a `CreateTable` of its name gets `Table is
///   being created` ([`crate::table_limits::being_created_at`]). After that an
///   enable gets `ResourceInUseException` `Attempt to change a resource which
///   is still in use: Table <name> is being created` and a disable keeps its
///   TTL state refusal.
/// - A restore target answers both forms `ResourceInUseException` `Attempt to
///   change a resource which is still in use`. shortcut: the service answers
///   it as missing for its first 15 to 35 s; model that with #2157.
/// - A table that is gone answers as missing.
///
/// shortcut: the service serves an enable in the last seconds of `CREATING`,
/// a restore target's too; not modelled, since the end of the window is not
/// known ahead.
fn refusal_for_status(
    table_name: &str,
    read: &Result<TableDescription, StorageError>,
    now: f64,
    write: bool,
) -> Option<DynamoDbError> {
    let missing = || storage_to_dynamo(StorageError::TableNotFound(table_name.to_owned()));
    match read {
        Err(StorageError::TableNotFound(_)) => Some(missing()),
        Ok(desc) if desc.table_status != TableStatus::Creating => None,
        Ok(desc) if desc.restore_summary.is_some() => Some(DynamoDbError::ResourceInUseException(
            "Attempt to change a resource which is still in use".to_owned(),
        )),
        Ok(desc) if crate::table_limits::being_created_at(desc, now) => Some(missing()),
        Ok(_) if write => Some(DynamoDbError::ResourceInUseException(format!(
            "Attempt to change a resource which is still in use: Table {table_name} is being \
             created"
        ))),
        Ok(_) | Err(_) => None,
    }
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

    /// A refused `UpdateTimeToLive` gets the answer of the table's status.
    #[test]
    fn a_refusal_gets_the_answer_of_the_table_status() {
        use extenddb_core::types::RestoreSummary;
        let table = |status, created: f64, restored: bool| -> Result<_, StorageError> {
            Ok(TableDescription {
                table_status: status,
                creation_date_time: Some(created),
                restore_summary: restored.then_some(RestoreSummary {
                    source_backup_arn: None,
                    source_table_arn: None,
                    restore_date_time: created,
                    restore_in_progress: true,
                }),
                ..TableDescription::default()
            })
        };
        let missing = "ResourceNotFoundException";
        let in_use = "ResourceInUseException";
        let created =
            "Attempt to change a resource which is still in use: Table t is being created";
        let restoring = "Attempt to change a resource which is still in use";
        let now = 1000.0;
        // (read, write refused, answer class and text; None keeps the refusal)
        let rows = [
            (
                table(TableStatus::Creating, now - 1.0, false),
                true,
                Some((missing, "Requested resource not found")),
            ),
            (
                table(TableStatus::Creating, now - 1.0, false),
                false,
                Some((missing, "Requested resource not found")),
            ),
            (
                table(TableStatus::Creating, now - 3.0, false),
                true,
                Some((in_use, created)),
            ),
            (table(TableStatus::Creating, now - 3.0, false), false, None),
            (
                table(TableStatus::Creating, now - 1.0, true),
                true,
                Some((in_use, restoring)),
            ),
            (
                table(TableStatus::Creating, now - 1.0, true),
                false,
                Some((in_use, restoring)),
            ),
            (
                table(TableStatus::Creating, now - 60.0, true),
                false,
                Some((in_use, restoring)),
            ),
            (
                Err(StorageError::TableNotFound("t".to_owned())),
                true,
                Some((missing, "Requested resource not found")),
            ),
            (
                Err(StorageError::TableNotFound("t".to_owned())),
                false,
                Some((missing, "Requested resource not found")),
            ),
            (table(TableStatus::Active, now - 1.0, false), true, None),
            (table(TableStatus::Active, now - 1.0, false), false, None),
            (table(TableStatus::Updating, now - 1.0, false), true, None),
            (table(TableStatus::Deleting, now - 1.0, false), false, None),
            (
                Err(StorageError::Internal("read failed".to_owned())),
                true,
                None,
            ),
        ];
        for (read, write, want) in rows {
            let got = refusal_for_status("t", &read, now, write).map(|e| match e {
                DynamoDbError::ResourceNotFoundException(m) => (missing, m),
                DynamoDbError::ResourceInUseException(m) => (in_use, m),
                other => panic!("{other:?}"),
            });
            let want = want.map(|(class, text)| (class, text.to_owned()));
            assert_eq!(got, want, "{read:?} write {write}");
        }
    }

    /// On a `DELETING` table each TTL state is checked as the steady state it
    /// moves to, and the attribute name is kept.
    #[test]
    fn a_deleting_table_checks_the_settled_ttl_state() {
        use TimeToLiveStatus::{Disabled, Disabling, Enabled, Enabling};
        for (status, want) in [
            (Enabling, Enabled),
            (Enabled, Enabled),
            (Disabling, Disabled),
            (Disabled, Disabled),
        ] {
            let got = settled(TimeToLiveDescription {
                time_to_live_status: status,
                attribute_name: Some("ttl".to_owned()),
            });
            assert_eq!(got.time_to_live_status, want, "{status:?}");
            assert_eq!(got.attribute_name.as_deref(), Some("ttl"), "{status:?}");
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
