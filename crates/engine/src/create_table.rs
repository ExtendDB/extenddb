// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use serde::Deserialize;
use serde_json::Value;

use extenddb_core::error::{DynamoDbError, ErrorMessageKey, error_message};
use extenddb_core::types::{CreateTableInput, CreateTableOutput, TableDescription, TableStatus};
use extenddb_core::validation::{
    validate_create_table_constraints, validate_create_table_definition,
    validate_folded_tag_prefix, validate_table_name, validate_tags_member,
};

use crate::OperationContext;
use crate::serialize_output;

/// The error for a `CreateTable` body that does not deserialize. A missing
/// `TableName` has the service's own sentence; every other failure takes the
/// shared mapping.
fn input_error(e: serde_json::Error) -> DynamoDbError {
    let msg = e.to_string();
    if msg.contains("missing field") && msg.contains("TableName") {
        return missing_table_name();
    }
    crate::deserialize_error(e)
}

/// The service's answer to an empty `TableName` on `CreateTable` and
/// `UpdateTable`: the length clause of its bound of 3 and the pattern
/// clause (measured 2026-12-24).
pub(crate) fn empty_table_name() -> DynamoDbError {
    use extenddb_core::validation::table_name_length::{PATTERN_CLAUSE, TOO_SHORT};
    DynamoDbError::ValidationException(extenddb_core::error::validation_errors(&[
        ("", "tableName", TOO_SHORT),
        ("", "tableName", PATTERN_CLAUSE),
    ]))
}

fn missing_table_name() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "The parameter 'TableName' is required but was not present in the request".to_owned(),
    )
}

/// Whether a deserialization message reports a member of the wrong JSON type,
/// serde's `invalid type: <found>, expected <wanted>`. A null member is left
/// out: the service reads it as a missing member, not as the wrong type, and
/// a missing member, an enum value outside its set and a number out of range
/// are reported after the checks that follow.
fn is_type_fault(msg: &str) -> bool {
    msg.contains("invalid type: ") && !msg.contains("invalid type: null")
}

pub async fn handle_create_table(
    mut body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let enum_faults = crate::nested_enums::EnumFaults::create_table(&mut body)?;
    // The service refuses an `Enabled` string that it does not read as a
    // boolean while it reads the body: ahead of the table name, a missing
    // `TableName`, the tags, the enum checks and the stream member
    // (measured 2026-12-14).
    read_sse_enabled(body.get_mut("SSESpecification"))?;
    // The service checks a member of the wrong JSON type before everything
    // else (measured 2026-11-23: TableName `ab` with a Tags string, and an
    // invalid tag with a KeySchema string, both get SerializationException).
    // Then a TableName of bad length or outside the pattern, then a missing
    // TableName, then the Tags, then the rest of the request: an invalid tag
    // beside a definition error (an undefined key attribute, an enum value
    // outside its set, PROVISIONED without throughput, a missing KeySchema) is
    // refused for the tag (measured 2026-11-20). So the body is deserialized
    // here and a type fault returned at once, while every other failure waits
    // behind the checks below, where the deserialization ran before. Tags go
    // through the same rows TagResource writes, so the same grammar applies.
    // Restore and import build their own CreateTableInput further in.
    let parsed = match CreateTableInput::deserialize(&body).map_err(input_error) {
        Err(DynamoDbError::SerializationException(msg)) if is_type_fault(&msg) => {
            return Err(DynamoDbError::SerializationException(msg));
        }
        parsed => parsed,
    };

    // A missing TableName answers ahead of the tags and of every member
    // constraint fault (measured 2026-11-23 and 2026-12-24). A null one is
    // #1108.
    if body.get("TableName").is_none() {
        return Err(missing_table_name());
    }
    if let Some(name) = body.get("TableName").and_then(Value::as_str) {
        if name.is_empty() {
            return Err(empty_table_name());
        }
        validate_table_name(name, &ctx.limits)?;
        validate_tags_member(&body)?;
        // The service answers a TableClass outside its set after the table
        // name and the tags, and ahead of the member constraint faults
        // (measured 2026-11-18, 2026-12-14 and 2026-12-18).
        if let Some(fault) = crate::nested_enums::table_class_fault(&body) {
            return Err(fault);
        }
    }
    // Then every member constraint fault in one message, the key attribute
    // names of a bad length among them, and then a missing KeySchema or
    // AttributeDefinitions of the table (see `crate::table_constraints`).
    enum_faults.check()?;
    for (member, path) in [
        ("KeySchema", "keySchema"),
        ("AttributeDefinitions", "attributeDefinitions"),
    ] {
        if body.get(member).is_none_or(Value::is_null) {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value null at '{path}' failed to satisfy \
                 constraint: Member must not be null"
            )));
        }
    }
    let mut input = parsed?;
    input.resolve_table_throughput_mode();

    // A key that starts with `aws:` once U+017F is read as `s` is refused
    // between the two groups of `validate_create_table`, which runs here
    // without its TableName check, made above. The service reports the enum
    // and missing-member errors, the index names, the table's throughput
    // against its billing mode and a provisioned GSI's throughput minimum
    // before it. It reports the key schema, attribute definition and stream
    // errors and a GSI's throughput on an on-demand table after it (measured
    // 2026-11-20 and 2026-11-24).
    validate_create_table_constraints(&input)?;
    validate_folded_tag_prefix(input.tags.as_deref().unwrap_or_default())?;
    // The service answers the `SSESpecification` sentences after the
    // throughput checks of the table and ahead of the definition checks: the
    // key schema, the attribute definitions, the indexes, a GSI's throughput
    // and the stream (measured 2026-11-18, 2026-12-14 and 2026-12-18).
    check_sse_specification(input.sse_specification.as_ref())?;
    validate_create_table_definition(&input, &ctx.limits, enum_faults.null_projections())?;

    // An empty SearchSchema means the same as an absent one, so it is collapsed
    // here, once, rather than in each backend. Storing the empty list would make
    // DescribeTable echo a state the service never reports, and would leave two
    // backends free to disagree about it.
    for spec in input.vector_indexes.iter_mut().flatten() {
        spec.normalize_search_schema();
    }

    crate::vector_gate::ensure_create_table_supported(
        input.vector_indexes.as_ref(),
        ctx.storage.as_vector_search(),
    )?;

    // After the definition checks, as the service orders it: the table quota
    // and the provisioned-capacity maxima.
    crate::table_limits::enforce_create_table(ctx, &input, false).await?;

    let table_name = input.table_name.clone();
    // Kept for the post-condition check below, since `input` is moved into the
    // backend call.
    let requested_vector_indexes = input.vector_indexes.clone();
    let mut table_desc = match ctx.storage.create_table(&ctx.account_id, input).await {
        Ok(desc) => desc,
        // A name taken after the limits read gets the answer of one taken before it.
        Err(extenddb_storage::error::StorageError::TableAlreadyExists(name)) => {
            return Err(crate::table_limits::taken_name(ctx, &name).await);
        }
        Err(e) => return Err(storage_err_to_dynamo(e)),
    };

    // A declared-capable backend must not silently drop the indexes it was asked
    // to create. The capability gate above proves only that it *can*.
    crate::vector_gate::ensure_vector_indexes_applied(
        requested_vector_indexes.as_ref(),
        &table_desc,
    )?;

    // Same invariant as the describe path: a newly created index must not be
    // reported ready while it is still being populated.
    table_desc.validate_vector_index_readiness()?;

    // Drop any cached TableKeyInfo (typically a negative-cached "not found"
    // from a prior describe attempt) so requests against the new table see
    // it immediately.
    ctx.auth_cache
        .invalidate_table_key_info(&ctx.account_id, &table_name)
        .await;

    // The CreateTable request itself ran through authorize_request, which
    // populates resource_tags for this ARN. At that point the tags row didn't
    // exist yet, so the cache holds an empty TagMap. Drop it so subsequent
    // ABAC evaluations see the tags supplied via CreateTable.Tags.
    let arn = format!(
        "arn:aws:dynamodb:{}:{}:table/{}",
        ctx.region, ctx.account_id, table_name
    );
    ctx.auth_cache.invalidate_resource_tags(&arn).await;

    table_desc.prepare_for_response();
    let output = CreateTableOutput {
        table_description: table_desc,
    };
    serialize_output(&output)
}

/// The service's refusals of an `SSESpecification` whose members do not go
/// together, once [`read_sse_enabled`] has read its `Enabled`. They come
/// after the member faults. An `Enabled` that is not a boolean is not
/// checked.
fn check_sse_specification(spec: Option<&Value>) -> Result<(), DynamoDbError> {
    let Some(spec) = spec else {
        return Ok(());
    };
    let sse_type = spec.get("SSEType").and_then(Value::as_str);
    let key = spec.get("KMSMasterKeyId").is_some_and(|k| !k.is_null());
    let reason = match spec.get("Enabled").and_then(Value::as_bool) {
        Some(false) if sse_type.is_some() => "SSEType can not be specified if Enabled is false",
        Some(false) if key => "KMSMasterKeyId can not be specified if Enabled is false",
        Some(true) if sse_type == Some("AES256") && key => {
            "KMSMasterKeyId is only supported for KMS encryption type"
        }
        Some(true) if sse_type == Some("AES256") => "SSEType AES256 is not supported",
        Some(true) if key && sse_type != Some("KMS") => {
            "SSEType KMS is required if KMSMasterKeyId is specified"
        }
        _ => return Ok(()),
    };
    Err(DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: {reason}"
    )))
}

/// Writes an `Enabled` given as a string back as the boolean the service
/// reads it as, so that the checks and the backends read the same value: a
/// string of [`crate::query_key_values::boolean_text`], in any ASCII case.
/// The service refuses any other string while it reads the body. Measured on
/// UpdateTable on 2026-12-02, each body twice: `"FALSE"`, `"False"`,
/// `"false"`, `"no"`, `"f"`, `"0"` and `"N"` read as false, `"TRUE"`,
/// `"true"`, `"t"` and `"1"` as true, and `""`, `"on"` and `"maybe"` answer
/// `Unexpected token received from parser`.
///
/// An `Enabled` that is absent or null reads as true when the specification
/// names an `SSEType` or a `KMSMasterKeyId`, and as false otherwise. Measured
/// on CreateTable on 2026-12-24, each body twice: `{"SSEType": "KMS"}` and
/// the same with `"Enabled": null` enable KMS, `{"SSEType": "AES256"}` and
/// `{"KMSMasterKeyId": "alias/no-such-key"}` get the refusals that
/// `Enabled` true gets, and `{}` creates a table without encryption.
fn read_sse_enabled(spec: Option<&mut Value>) -> Result<(), DynamoDbError> {
    let Some(spec) = spec.and_then(Value::as_object_mut) else {
        return Ok(());
    };
    match spec.get_mut("Enabled") {
        Some(enabled) if !enabled.is_null() => {
            if let Some(text) = enabled.as_str() {
                *enabled = Value::Bool(crate::query_key_values::boolean_text(text)?);
            }
        }
        _ => {
            let named = |member: &str| spec.get(member).is_some_and(Value::is_string);
            if named("SSEType") || named("KMSMasterKeyId") {
                spec.insert("Enabled".to_owned(), Value::Bool(true));
            }
        }
    }
    Ok(())
}

/// Map a storage-layer error to its `DynamoDB` wire error.
///
/// Exposed so the server's authorization path classifies a key-info lookup
/// fault the same way the engine classifies the identical fault on the data
/// path: a transient or connection error becomes `ServiceUnavailable`, the
/// catalog and backend-internal errors become `InternalServerError`, and a
/// not-active table becomes `ResourceInUseException`. Without a single mapper
/// the same database hiccup returned different wire errors depending on which
/// layer hit it first.
pub fn storage_err_to_dynamo(e: extenddb_storage::error::StorageError) -> DynamoDbError {
    use extenddb_storage::error::StorageError;
    match e {
        StorageError::TableNotFound(name) => DynamoDbError::ResourceNotFoundException(
            error_message(ErrorMessageKey::TableNotFound, &[&name]),
        ),
        StorageError::TableAlreadyExists(name) => DynamoDbError::ResourceInUseException(
            error_message(ErrorMessageKey::TableAlreadyExists, &[&name]),
        ),
        StorageError::TableNotActive(name) => DynamoDbError::ResourceInUseException(error_message(
            ErrorMessageKey::TableInUse,
            &[&name],
        )),
        StorageError::TableBeingDeleted(name) => table_being_deleted(&name),
        StorageError::TableBeingCreated(name) => table_being_created(&name),
        // Only RestoreTableFromBackup raises this; its own mapping makes it
        // TableInUseException. Elsewhere (a plain CreateTable into a name
        // that is a CREATING restore target) the service's text is the one
        // for a taken name, "Table already exists: <name>" (measured on
        // DynamoDB), and the backup ARN is not disclosed to a caller
        // authorized on the table alone.
        StorageError::TableBeingRestored { table_name, .. } => {
            DynamoDbError::ResourceInUseException(error_message(
                ErrorMessageKey::TableAlreadyExists,
                &[&table_name],
            ))
        }
        StorageError::IndexNotFound(name) => DynamoDbError::ValidationException(format!(
            "The table does not have the specified index: {name}"
        )),
        StorageError::IndexBackfilling(name) => DynamoDbError::ValidationException(format!(
            "{}{name}",
            extenddb_core::types::VECTOR_INDEX_BACKFILLING_SCAN_PREFIX
        )),
        // Only UpdateTable raises this error today, and
        // `update_table_err_to_dynamo` maps it. This arm gives the same text,
        // so the error has one text.
        StorageError::IndexAlreadyExists(_) => DynamoDbError::ValidationException(
            extenddb_core::types::VECTOR_INDEX_ALREADY_EXISTS.to_owned(),
        ),
        // Raised by the backup catalog's claim alone, whose caller handles
        // it; here it is a programming error, reported without the row.
        StorageError::AlreadyExists(msg) => {
            log_storage_fault!(msg, "unexpected already-exists storage error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
        // The resource exists and the request is well formed; its current state
        // forbids the change. The backend owns the wording because it owns the
        // state: the documented delete-table sentence and the measured
        // phase-dependent vector refusal both arrive through this one arm.
        StorageError::IndexesInUse(msg) => DynamoDbError::ResourceInUseException(msg),
        StorageError::BackupInUse(msg) => DynamoDbError::BackupInUseException(msg),
        StorageError::LimitExceeded(msg) => DynamoDbError::LimitExceededException(msg), // Retryable by definition, so it maps like Connection: a 503 the SDKs
        // retry, rather than a 500 they surface.
        StorageError::Transient(msg) => {
            log_storage_fault!(warn, transient_error = msg, "transient storage error");
            DynamoDbError::ServiceUnavailable("Service is temporarily unavailable".to_owned())
        }
        // Only backup and export jobs hold snapshots; a request that reaches
        // this arm lost one mid-operation. The job owner restarts it; the
        // client sees the same retryable 503 as a transient fault.
        StorageError::SnapshotExpired(msg) => {
            log_storage_fault!(warn, snapshot_error = msg, "storage snapshot expired");
            DynamoDbError::ServiceUnavailable("Service is temporarily unavailable".to_owned())
        }
        StorageError::DeletionProtected(arn) => DynamoDbError::ValidationException(format!(
            "Resource '{arn}' cannot be deleted as it is currently protected against deletion. Disable deletion protection first then try again."
        )),
        StorageError::Connection(msg) => {
            log_storage_fault!(msg, "storage connection error");
            DynamoDbError::ServiceUnavailable("Service is temporarily unavailable".to_owned())
        }
        // Not a fault, so deliberately not logged at error level: the backend
        // never claimed the feature. ValidationException because DynamoDB has no
        // "unsupported" error class, and the request is invalid against this
        // deployment rather than a server failure.
        StorageError::Unsupported(msg) => DynamoDbError::ValidationException(msg),
        // Generic path: discard the old item (callers that need it use
        // `storage_err_to_dynamo_with_ccf` instead).
        StorageError::ConditionFailed(_) => DynamoDbError::ConditionalCheckFailedException(
            "The conditional request failed".to_owned(),
            None,
            0.0,
        ),
        StorageError::TransactionCanceled(reasons) => {
            let reason_strs: Vec<String> = reasons.iter().map(|r| r.code.clone()).collect();
            DynamoDbError::TransactionCanceledException {
                message: format!(
                    "Transaction cancelled, please refer cancellation reasons for specific reasons [{}]",
                    reason_strs.join(", ")
                ),
                cancellation_reasons: reasons,
            }
        }
        StorageError::Validation(msg) => DynamoDbError::ValidationException(msg),
        StorageError::NoOpUpdate(msg) => DynamoDbError::ValidationException(msg),
        e @ (StorageError::IdempotentReplay { .. } | StorageError::IdempotentMismatch) => {
            // These are handled directly by the transact_write_items caller.
            // If they reach here, it's a programming error.
            log_storage_fault!(e, "Unexpected idempotency error in generic error handler");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
        StorageError::TransactionConflict(msg) => {
            // A single-item write met an in-flight TransactWriteItems on the
            // same item and the backend did not wait it out. The service
            // answers TransactionConflictException to a single-item write only
            // while a TransactWriteItems holds the item. The MongoDB backend
            // reports a write that lost to other single-item writers as
            // Transient (503). Cassandra does so for a PutItem that loses its
            // version check, and reports a lost UpdateItem or DeleteItem, and a
            // PutItem on a TTL table that loses its claim (#2695), as
            // TransactionConflict.
            // Never InternalServerError.
            DynamoDbError::TransactionConflictException(msg)
        }
        StorageError::Internal(msg) => {
            // Log the raw message for debugging but do not expose storage
            // backend details (e.g. PostgreSQL error text) to the client.
            // REQ-ERR: tenet 4 — only DynamoDB-shaped errors cross the wire.
            log_storage_fault!(msg, "storage internal error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
        StorageError::Service(e) => service_err_to_dynamo(e),
    }
}

/// Whether `e` says the table is missing: the engine's own `TableNotFound`, or
/// a backend's `ResourceNotFoundException` inside `Service`. Call it from a
/// read that answers a missing table in its own way, not with the mapping's
/// answer, so that a backend's not-found gets that answer too. The reads that
/// call it are the server's key schema read and the PartiQL catalog snapshot,
/// which both come before the IAM decision, and the table checks of
/// `CreateBackup`, of a restore's target name and of the continuous backups
/// operations.
#[must_use]
pub fn is_missing_table(e: &extenddb_storage::error::StorageError) -> bool {
    use extenddb_storage::error::StorageError;
    matches!(
        e,
        StorageError::TableNotFound(_)
            | StorageError::Service(DynamoDbError::ResourceNotFoundException(_))
    )
}

/// The client error inside a [`StorageError::Service`], as every mapping in
/// the engine returns it. The create-backup mapping changes a backend's
/// `ResourceNotFoundException` to `TableNotFoundException`, its answer for a
/// missing table, and sends every other class here. The backend already
/// classified the failure and chose the message, so the error keeps its
/// variant and message, and it is not logged as a storage fault. The one rule
/// the engine keeps for itself is the item and the write units on a
/// conditional check error: they are dropped here, as the generic path drops
/// the item of the engine's own `ConditionFailed` and counts no units for it,
/// and only [`storage_err_to_dynamo_with_ccf`] counts the units of the item
/// and returns it, to a request that set `ReturnValuesOnConditionCheckFailure`
/// to `ALL_OLD`.
///
/// [`StorageError::Service`]: extenddb_storage::error::StorageError::Service
pub(crate) fn service_err_to_dynamo(e: DynamoDbError) -> DynamoDbError {
    match e {
        DynamoDbError::ConditionalCheckFailedException(msg, ..) => {
            DynamoDbError::ConditionalCheckFailedException(msg, None, 0.0)
        }
        other => other,
    }
}

/// The service's answer to a change of a table that is `DELETING`
/// (`DeleteTable`, `UpdateTable`, `TagResource`, `UntagResource`):
/// `ResourceInUseException` with the `Table is being deleted` sentence.
pub(crate) fn table_being_deleted(name: &str) -> DynamoDbError {
    DynamoDbError::ResourceInUseException(error_message(
        ErrorMessageKey::TableBeingDeleted,
        &[name],
    ))
}

/// The service's answer to a change of a table that `CreateTable` is still
/// creating (`UpdateTable`, a second `CreateTable` of the name):
/// `ResourceInUseException` with the `Table is being created` sentence.
pub(crate) fn table_being_created(name: &str) -> DynamoDbError {
    DynamoDbError::ResourceInUseException(error_message(
        ErrorMessageKey::TableBeingCreated,
        &[name],
    ))
}

/// Whether `CreateTable` is still creating the table `desc` describes: it is
/// `CREATING` and has no restore summary, which a restore target has. The
/// stores make the same test on their row (`refuse_unless_active`).
pub(crate) fn is_being_created(desc: &TableDescription) -> bool {
    desc.table_status == TableStatus::Creating && desc.restore_summary.is_none()
}

/// Like [`storage_err_to_dynamo`], but includes the old item in
/// `ConditionalCheckFailedException` when `ReturnValuesOnConditionCheckFailure`
/// is `ALL_OLD`, and the write units the failed write consumed: those of the
/// stored item its condition was checked on, or 1 for a key with no item,
/// whatever item the write would have stored (measured 2026-12-19 on the
/// `ConsumedWriteCapacityUnits` metric for `DeleteItem`, `PutItem` and
/// `UpdateItem`).
pub(crate) fn storage_err_to_dynamo_with_ccf(
    e: extenddb_storage::error::StorageError,
    ccf: extenddb_core::types::ReturnValuesOnConditionCheckFailure,
) -> DynamoDbError {
    use extenddb_core::types::{Item, ReturnValuesOnConditionCheckFailure};
    use extenddb_storage::error::StorageError;
    let all_old = ccf == ReturnValuesOnConditionCheckFailure::AllOld;
    let units_of = |item: Option<&Item>| {
        crate::capacity_helpers::write_capacity_units(
            item.map_or(0, extenddb_core::types::item_size_bytes),
        )
    };
    match e {
        StorageError::ConditionFailed(item) => {
            let units = units_of(item.as_ref());
            DynamoDbError::ConditionalCheckFailedException(
                "The conditional request failed".to_owned(),
                item.filter(|_| all_old).map(Box::new),
                units,
            )
        }
        // A backend-classified conditional check error keeps its message and
        // takes the write units of its item, as `ConditionFailed` does, in
        // place of any units the backend set. Its item crosses only when the
        // caller asked for ALL_OLD, which only this mapper can see.
        StorageError::Service(DynamoDbError::ConditionalCheckFailedException(msg, item, _)) => {
            let units = units_of(item.as_deref());
            DynamoDbError::ConditionalCheckFailedException(msg, item.filter(|_| all_old), units)
        }
        other => storage_err_to_dynamo(other),
    }
}

#[cfg(test)]
mod input_error_tests {
    use serde::Deserialize;
    use serde_json::{Value, json};

    use extenddb_core::error::DynamoDbError;
    use extenddb_core::types::CreateTableInput;

    use super::{input_error, is_type_fault};

    fn error_of(body: &Value) -> DynamoDbError {
        input_error(CreateTableInput::deserialize(body).expect_err("the body must not parse"))
    }

    fn with(member: &str, value: Value) -> Value {
        let mut body = json!({
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        });
        body[member] = value;
        body
    }

    /// A member of the wrong JSON type, at the top level or nested, is the one
    /// failure reported before the TableName and Tags checks. A null member, a
    /// missing member and an enum value outside its set wait behind them.
    #[test]
    fn only_a_member_of_the_wrong_type_is_a_type_fault() {
        for (body, fault) in [
            (with("Tags", json!("x")), true),
            (with("KeySchema", json!("x")), true),
            (
                with(
                    "KeySchema",
                    json!([{"AttributeName": 5, "KeyType": "HASH"}]),
                ),
                true,
            ),
            (with("KeySchema", Value::Null), false),
            (with("BillingMode", json!("FOO")), false),
            (json!({"TableName": "t", "AttributeDefinitions": []}), false),
        ] {
            match error_of(&body) {
                DynamoDbError::SerializationException(msg) => {
                    assert_eq!(is_type_fault(&msg), fault, "{body}: {msg}");
                }
                other => panic!("{body}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_missing_table_name_has_the_service_sentence() {
        match error_of(&json!({"KeySchema": [], "AttributeDefinitions": []})) {
            DynamoDbError::ValidationException(msg) => assert_eq!(
                msg,
                "The parameter 'TableName' is required but was not present in the request"
            ),
            other => panic!("{other:?}"),
        }
    }
}

#[cfg(test)]
mod sse_enabled_tests {
    use serde_json::{Value, json};

    use super::{check_sse_specification, read_sse_enabled};

    fn read_spec(mut spec: Value) -> (Value, Option<String>) {
        read_sse_enabled(Some(&mut spec)).expect("a boolean or absent Enabled reads");
        let fault = check_sse_specification(Some(&spec))
            .err()
            .map(|e| e.to_string());
        (spec, fault)
    }

    /// Measured on CreateTable on 2026-12-24, each body twice.
    #[test]
    fn an_absent_or_null_enabled_follows_the_other_members() {
        for spec in [
            json!({"SSEType": "KMS"}),
            json!({"SSEType": "KMS", "Enabled": null}),
        ] {
            let (read, fault) = read_spec(spec);
            assert_eq!(read["Enabled"], json!(true));
            assert_eq!(fault, None);
        }
        let (read, fault) = read_spec(json!({"SSEType": "AES256"}));
        assert_eq!(read["Enabled"], json!(true));
        assert!(fault.is_some_and(|m| m.contains("SSEType AES256 is not supported")));
        let (read, fault) = read_spec(json!({"KMSMasterKeyId": "alias/k"}));
        assert_eq!(read["Enabled"], json!(true));
        assert!(fault.is_some_and(|m| m.contains("SSEType KMS is required")));
        let (read, fault) = read_spec(json!({}));
        assert!(read.get("Enabled").is_none());
        assert_eq!(fault, None);
    }

    /// A null member is not named, and neither is a member of another JSON
    /// type, which the service refuses while it reads the body.
    #[test]
    fn a_null_or_mistyped_member_does_not_enable() {
        for spec in [
            json!({"SSEType": null}),
            json!({"Enabled": null, "SSEType": null, "KMSMasterKeyId": null}),
            json!({"Enabled": null}),
            json!({"SSEType": 1}),
            json!({"SSEType": true}),
            json!({"KMSMasterKeyId": ["k"]}),
        ] {
            let (read, fault) = read_spec(spec.clone());
            assert!(read.get("Enabled").is_none_or(Value::is_null), "{spec}");
            assert_eq!(fault, None, "{spec}");
        }
    }

    #[test]
    fn a_key_with_a_type_follows_the_type() {
        let (read, fault) = read_spec(json!({"SSEType": "KMS", "KMSMasterKeyId": null}));
        assert_eq!((read["Enabled"].clone(), fault), (json!(true), None));
        let (_, fault) = read_spec(json!({"SSEType": "AES256", "KMSMasterKeyId": "alias/k"}));
        assert!(fault.is_some_and(|m| m.contains("only supported for KMS")));
        let (read, fault) = read_spec(json!({"SSEType": null, "KMSMasterKeyId": "alias/k"}));
        assert_eq!(read["Enabled"], json!(true));
        assert!(fault.is_some_and(|m| m.contains("SSEType KMS is required")));
    }

    #[test]
    fn a_given_enabled_is_kept() {
        let (read, fault) = read_spec(json!({"Enabled": false}));
        assert_eq!(read["Enabled"], json!(false));
        assert_eq!(fault, None);
        let (read, _) = read_spec(json!({"Enabled": "true", "SSEType": "KMS"}));
        assert_eq!(read["Enabled"], json!(true));
    }
}

#[cfg(test)]
mod storage_error_mapping_tests {
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::types::{AttributeValue, Item, ReturnValuesOnConditionCheckFailure};
    use extenddb_storage::error::StorageError;

    use super::{storage_err_to_dynamo, storage_err_to_dynamo_with_ccf};
    use crate::service_error_log_tests::client_body;

    /// A snapshot the backend discarded is retryable, like a transient error.
    #[test]
    fn snapshot_expired_is_service_unavailable() {
        let err = storage_err_to_dynamo(StorageError::SnapshotExpired("gone".to_owned()));
        assert!(
            matches!(err, DynamoDbError::ServiceUnavailable(_)),
            "{err:?}"
        );
    }

    /// Only this mapper reads `ReturnValuesOnConditionCheckFailure`: a
    /// backend's conditional check error reaches a request that set it to
    /// `ALL_OLD` with its own message and its item. The mappings that drop
    /// the item, this one without `ALL_OLD` among them, are checked in
    /// `service_error_log_tests`.
    #[test]
    fn a_backend_conditional_check_error_keeps_its_item_only_under_all_old() {
        let message = "The stored item does not match the condition.";
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S("stored".to_owned()));
        let error = DynamoDbError::ConditionalCheckFailedException(
            message.to_owned(),
            Some(Box::new(item)),
            0.0,
        );
        let got = storage_err_to_dynamo_with_ccf(
            StorageError::Service(error),
            ReturnValuesOnConditionCheckFailure::AllOld,
        );
        assert_eq!(
            client_body(&got),
            r#"{"__type":"com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException","Item":{"pk":{"S":"stored"}},"message":"The stored item does not match the condition."}"#
        );
    }

    /// A backend's conditional check error takes the write units of its item,
    /// with or without `ALL_OLD`, as the engine's own `ConditionFailed` does,
    /// whatever units the backend set. The generic mapping counts none: it
    /// goes through `service_err_to_dynamo`, as every other mapping of a
    /// backend's error does.
    #[test]
    fn a_backend_conditional_check_error_takes_the_units_of_its_item() {
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S("s".repeat(1_500)));
        let error = || {
            StorageError::Service(DynamoDbError::ConditionalCheckFailedException(
                "failed".to_owned(),
                Some(Box::new(item.clone())),
                5.0,
            ))
        };
        for ccf in [
            ReturnValuesOnConditionCheckFailure::AllOld,
            ReturnValuesOnConditionCheckFailure::None,
        ] {
            let got = storage_err_to_dynamo_with_ccf(error(), ccf);
            assert_eq!(got.condition_check_write_units(), 2.0, "{ccf:?}");
        }
        let generic = storage_err_to_dynamo(error());
        assert_eq!(generic.condition_check_write_units(), 0.0);
    }
}
