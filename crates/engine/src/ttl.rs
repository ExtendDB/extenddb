// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeTimeToLive` and `UpdateTimeToLive` operation handlers.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    DescribeTimeToLiveInput, DescribeTimeToLiveOutput, TableStatus, TimeToLiveDescription,
    TimeToLiveSpecificationOutput, TimeToLiveStatus, UpdateTimeToLiveInput, UpdateTimeToLiveOutput,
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
/// `UpdateTimeToLive` has no equivalent refusal, so the gate is on this path
/// only.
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
/// An enable on a table with TTL off and a disable on a table with TTL on
/// pass, a disable only when it names the attribute in force (or the table has
/// no stored name). Every other request is answered by `conflict_answer`, the
/// answer the same request gets when its write loses a race: the
/// different-attribute text for a request naming another attribute than the
/// one in force, `already enabled` for an enable of the same attribute,
/// `already disabled` for a disable on a table with TTL off. A backend that
/// reports ENABLING or DISABLING (PostgreSQL, Cassandra) is read as the steady
/// state it is moving to. Only a request that cannot be answered as a repeat
/// (an enable on a table that is DISABLING, a disable naming the attribute of
/// a table that is ENABLING) keeps the retry text, because the backfill and
/// the queue drain are keyed to the current generation and a toggle now would
/// race them.
fn check_ttl_transition(
    current: &TimeToLiveDescription,
    requested_enabled: bool,
    requested_attribute: &str,
) -> Result<(), DynamoDbError> {
    let passes = match (current.time_to_live_status, requested_enabled) {
        (TimeToLiveStatus::Disabled, true) => true,
        (TimeToLiveStatus::Enabled, false) => current
            .attribute_name
            .as_deref()
            .is_none_or(|stored| stored == requested_attribute),
        _ => false,
    };
    if passes {
        Ok(())
    } else {
        Err(conflict_answer(
            current,
            requested_enabled,
            requested_attribute,
        ))
    }
}

/// The error for a request whose write found the TTL state changed since it
/// was checked: the answer DynamoDB gives a request that arrives second.
///
/// A table that has TTL on for another attribute answers with that
/// attribute. An enable that finds its own attribute on answers "already
/// enabled", and a disable that finds TTL off answers "already disabled". A
/// backend that reports ENABLING or DISABLING (PostgreSQL, Cassandra) is read
/// as the steady state it is moving to. DynamoDB reports ENABLED right after
/// an enable (#1323); what it reports right after a disable is not recorded.
/// On 13 Dec 2026 in us-east-1, twice each on new tables, an enable naming
/// another attribute right after an enable got the different-attribute text,
/// a repeated enable got "already enabled" and a repeated disable got
/// "already disabled". The other requests keep the retry hint.
fn conflict_answer(
    now: &TimeToLiveDescription,
    requested_enabled: bool,
    requested_attribute: &str,
) -> DynamoDbError {
    match (now.time_to_live_status, now.attribute_name.as_deref()) {
        (TimeToLiveStatus::Enabled | TimeToLiveStatus::Enabling, Some(stored))
            if stored != requested_attribute =>
        {
            DynamoDbError::ValidationException(format!(
                "TimeToLive is active on a different AttributeName: current AttributeName is \
                 {stored}"
            ))
        }
        (TimeToLiveStatus::Enabled | TimeToLiveStatus::Enabling, _) if requested_enabled => {
            DynamoDbError::ValidationException("TimeToLive is already enabled".to_owned())
        }
        (TimeToLiveStatus::Disabled | TimeToLiveStatus::Disabling, _) if !requested_enabled => {
            DynamoDbError::ValidationException("TimeToLive is already disabled".to_owned())
        }
        _ => DynamoDbError::ValidationException(
            "Time to live is being updated for this table. Retry the request once the \
             current change completes."
                .to_owned(),
        ),
    }
}

/// The error for a write that was refused, given the TTL state read after
/// the refusal.
///
/// A state that still refuses the request is answered by `conflict_answer`. A
/// state that now lets the request pass means the write was refused for
/// another reason: the table was not ACTIVE at that moment, or, on Cassandra,
/// the TTL generation changed and changed back. The answer is the one a write
/// on a table that is not ACTIVE gets.
fn lost_write_answer(
    now: &TimeToLiveDescription,
    requested_enabled: bool,
    requested_attribute: &str,
    table_name: &str,
) -> DynamoDbError {
    match check_ttl_transition(now, requested_enabled, requested_attribute) {
        Ok(()) => storage_to_dynamo(StorageError::TableNotActive(table_name.to_owned())),
        Err(answer) => answer,
    }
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

    let current = ctx
        .storage
        .describe_ttl(&ctx.account_id, &input.table_name)
        .await
        .map_err(storage_to_dynamo)?;

    check_ttl_transition(
        &current,
        input.time_to_live_specification.enabled,
        &input.time_to_live_specification.attribute_name,
    )?;

    // Resolve the old attribute before committing the disable. If the catalog
    // is inconsistent, fail without leaving a partially applied request.
    let ttl_attribute_to_drop = if !input.time_to_live_specification.enabled {
        Some(current.attribute_name.clone().ok_or_else(|| {
            DynamoDbError::InternalServerError("TTL attribute is missing".to_owned())
        })?)
    } else {
        None
    };

    // A disable names the attribute it read, so the write applies only while
    // TTL is still on for that attribute.
    let write_attribute = ttl_attribute_to_drop
        .as_deref()
        .unwrap_or(&input.time_to_live_specification.attribute_name);
    match ctx
        .storage
        .update_ttl(
            &ctx.account_id,
            &input.table_name,
            write_attribute,
            input.time_to_live_specification.enabled,
        )
        .await
    {
        Ok(()) => {}
        // Another request changed the TTL state after the check above. Answer
        // as if this request had arrived second.
        Err(StorageError::ConditionFailed(_)) => {
            let now = ctx
                .storage
                .describe_ttl(&ctx.account_id, &input.table_name)
                .await
                .map_err(storage_to_dynamo)?;
            return Err(lost_write_answer(
                &now,
                input.time_to_live_specification.enabled,
                &input.time_to_live_specification.attribute_name,
                &input.table_name,
            ));
        }
        Err(e) => return Err(storage_to_dynamo(e)),
    }

    // The status decides whether the index work below runs at all. It is read
    // after the write, so a delete that marked the row at any point before
    // this read is seen here. A mark that lands after this read and before the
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

    fn state(status: TimeToLiveStatus, name: Option<&str>) -> TimeToLiveDescription {
        TimeToLiveDescription {
            time_to_live_status: status,
            attribute_name: name.map(str::to_owned),
        }
    }

    fn message(e: DynamoDbError) -> String {
        match e {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("expected a ValidationException, got {other:?}"),
        }
    }

    const DIFFERENT: &str =
        "TimeToLive is active on a different AttributeName: current AttributeName is ttl";
    const ON: &str = "TimeToLive is already enabled";
    const OFF: &str = "TimeToLive is already disabled";
    const RETRY: &str = "Time to live is being updated for this table. Retry the request once the \
                         current change completes.";

    /// The answer a request gets when it finds the state changed, for every
    /// state a backend reports. PostgreSQL and Cassandra report ENABLING right
    /// after an enable and Cassandra reports DISABLING right after a disable.
    /// DynamoDB did not send the retry text in the measured enable and disable
    /// pairs; the retry text for the last two rows is a choice, not a
    /// measurement.
    #[test]
    fn conflict_answer_follows_the_state_dynamodb_reports() {
        use TimeToLiveStatus::{Disabled, Disabling, Enabled, Enabling};
        let cases = [
            // (state now, attribute now, request enables, request attribute, answer)
            (Enabled, Some("ttl"), true, "expires", DIFFERENT),
            (Enabling, Some("ttl"), true, "expires", DIFFERENT),
            (Enabled, Some("ttl"), true, "ttl", ON),
            (Enabling, Some("ttl"), true, "ttl", ON),
            (Enabled, Some("ttl"), false, "expires", DIFFERENT),
            (Enabling, Some("ttl"), false, "expires", DIFFERENT),
            (Disabled, None, false, "ttl", OFF),
            (Disabling, None, false, "ttl", OFF),
            // Not a repeat of the state it is moving to: the retry text.
            (Enabling, Some("ttl"), false, "ttl", RETRY),
            (Disabling, None, true, "ttl", RETRY),
        ];
        for (status, name, enables, requested, answer) in cases {
            let got = message(conflict_answer(&state(status, name), enables, requested));
            assert_eq!(
                got, answer,
                "state {status:?} {name:?}, enable {enables}, attribute {requested}"
            );
        }
    }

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

    /// The first read answers a request that arrives after another request's
    /// write the way `conflict_answer` does, and lets the two toggles through.
    /// The comparison of the attribute name is byte-exact: `TTL` and `ttl ` are
    /// other attributes than `ttl`, in an enable and in a disable.
    #[test]
    fn transition_gate() {
        use TimeToLiveStatus::{Disabled, Disabling, Enabled, Enabling};
        let gate = |status, name, enables, requested| {
            check_ttl_transition(&state(status, name), enables, requested)
                .err()
                .map(message)
        };
        // The two toggles pass, a disable with the stored name or on a table
        // without a stored name.
        assert_eq!(gate(Disabled, None, true, "ttl"), None);
        assert_eq!(gate(Enabled, Some("ttl"), false, "ttl"), None);
        assert_eq!(gate(Enabled, None, false, "ttl"), None);
        // Repeats, and a request naming another attribute, get the answer a
        // loser of a race gets, whether the backend reports the steady state
        // or the transition toward it.
        for status in [Enabled, Enabling] {
            assert_eq!(gate(status, Some("ttl"), true, "ttl").as_deref(), Some(ON));
        }
        for enables in [true, false] {
            for requested in ["expires", "other", "TTL", "ttl "] {
                assert_eq!(
                    gate(Enabled, Some("ttl"), enables, requested).as_deref(),
                    Some(DIFFERENT),
                    "ENABLED, enable {enables}, attribute {requested:?}"
                );
            }
        }
        assert_eq!(
            gate(Enabling, Some("ttl"), true, "expires").as_deref(),
            Some(DIFFERENT)
        );
        for status in [Disabled, Disabling] {
            assert_eq!(gate(status, None, false, "ttl").as_deref(), Some(OFF));
        }
        // An ENABLED table without a stored name still answers a repeat enable.
        assert_eq!(gate(Enabled, None, true, "ttl").as_deref(), Some(ON));
        // A request that is not a repeat of the state it is moving to keeps
        // the retry text.
        assert_eq!(gate(Disabling, None, true, "ttl").as_deref(), Some(RETRY));
        assert_eq!(
            gate(Enabling, Some("ttl"), false, "ttl").as_deref(),
            Some(RETRY)
        );
    }

    /// A refused write whose state read now lets the request pass was refused
    /// for another reason: the table was not ACTIVE at that moment, or, on
    /// Cassandra, the TTL generation changed and changed back. It answers as a
    /// table that is not ACTIVE. A state that still refuses the request keeps
    /// its answer. `ttl_race_tests.rs` checks the handler.
    #[test]
    fn a_refused_write_on_a_state_that_now_passes_is_a_table_not_active() {
        use TimeToLiveStatus::{Disabled, Enabled};
        for (now, enables, requested) in [
            (state(Disabled, None), true, "ttl"),
            (state(Enabled, Some("ttl")), false, "ttl"),
        ] {
            match lost_write_answer(&now, enables, requested, "t1") {
                DynamoDbError::ResourceInUseException(m) => {
                    assert_eq!(m, "Table t1 is not in ACTIVE state");
                }
                other => panic!("expected ResourceInUseException, got {other:?}"),
            }
        }
        let still_refused = lost_write_answer(&state(Enabled, Some("ttl")), true, "ttl", "t1");
        assert_eq!(message(still_refused), ON);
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
