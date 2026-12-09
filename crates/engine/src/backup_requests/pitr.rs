// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeContinuousBackups`, `UpdateContinuousBackups` and
//! `RestoreTableToPointInTime`.
//!
//! No storage backend implements point-in-time recovery, so the engine answers
//! the three operations itself and consults storage only to look the table up.
//! The checks run in the service's order (measured on DynamoDB, two samples of
//! each request):
//!
//! - DescribeContinuousBackups: the `TableName` member and its constraints,
//!   then the table.
//! - UpdateContinuousBackups: the type of `RecoveryPeriodInDays`, then the
//!   `TableName` member and its constraints, then
//!   `PointInTimeRecoverySpecification`, then its `RecoveryPeriodInDays`
//!   range and `PointInTimeRecoveryEnabled` (one message when both fail),
//!   then a `RecoveryPeriodInDays` on a disable, then the table, then the
//!   enable request.
//! - RestoreTableToPointInTime: the source member (`SourceTableName` or
//!   `SourceTableArn`) and `TargetTableName`, then the source ARN's kind or
//!   the `SourceTableName` constraints, then the source table, then the time
//!   members, then the recovery check. The target table is never looked up:
//!   the recovery check, which the service makes before any check of the
//!   target, refuses every restore.
//!
//! A table that does not exist is `TableNotFoundException` with the service's
//! text, `Table not found: <name>`, on all three. A table in any status
//! resolves, CREATING and DELETING included.
//!
//! Point-in-time recovery is not in this release, so the server refuses a
//! restore before it authorizes it ([`refuse_before_authorization`]). Every
//! caller gets the same refusal, with or without permissions, and the refusal
//! reads no table, so it tells a caller nothing about which tables exist. The
//! service authorizes a restore first; the restore handler below keeps its
//! order for the time when recovery is implemented. An enable is authorized
//! as a disable is, and is refused only once its table is found: a table that
//! does not exist is `TableNotFoundException` on an enable too (measured on
//! DynamoDB in us-east-1 on 9 Dec 2026, two samples each, by name and by
//! table ARN, with and without `RecoveryPeriodInDays`). The service's order
//! of authorization against these checks was not measured.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    ContinuousBackupsDescription, DescribeTableInput, PointInTimeRecoveryDescription,
};
use extenddb_storage::error::StorageError;
use serde_json::{Value, json};

use super::storage_err_to_dynamo;
use crate::{OperationContext, serialize_output};

/// The service's text for a request without the table name member it routes
/// on: `TableName` on the two continuous-backups operations, and
/// `SourceTableName` (or `SourceTableArn`) or `TargetTableName` on the
/// restores.
const TABLE_NAME_REQUIRED: &str =
    "The parameter 'TableName' is required but was not present in the request";

/// The one message every point-in-time recovery refusal carries.
const PITR_UNSUPPORTED_MESSAGE: &str =
    "Point-in-time recovery is not supported by this storage backend";

/// The service's text for a disable that gives `RecoveryPeriodInDays`.
const PERIOD_ON_DISABLE: &str =
    "Invalid Request: Cannot specify RecoveryPeriodInDays when disabling point-in-time recovery.";

/// The model's bounds on `RecoveryPeriodInDays`.
const RECOVERY_PERIOD_DAYS: (i64, i64) = (1, 35);

/// The service's text for a restore that names its source both ways.
const SOURCE_NAMED_TWICE: &str =
    "Invalid Request: Must provide exactly one of: sourceTableArn, sourceTableName";

/// The service's text for a restore that gives neither time member, or
/// `UseLatestRestorableTime` false without a `RestoreDateTime`.
const NO_RESTORE_TIME: &str = "Invalid Request: Either one of RestoreDateTime or \
     UseLatestRestorableTime must be specified, but not both";

/// The service's text for a restore that gives `RestoreDateTime` and
/// `UseLatestRestorableTime` true.
const TWO_RESTORE_TIMES: &str = "Invalid Request: Both RestoreDateTime and \
     UseLatestRestorableTime cannot be set for point-in-time restore request. Please \
     specify either RestoreDateTime time or UseLatestRestorableTime";

/// The member's string value, or the service's missing-table-name refusal.
pub(crate) fn table_name_member<'a>(
    body: &'a Value,
    member: &str,
) -> Result<&'a str, DynamoDbError> {
    body.get(member)
        .and_then(Value::as_str)
        .ok_or_else(|| DynamoDbError::ValidationException(TABLE_NAME_REQUIRED.to_owned()))
}

/// `TableName` on the two continuous-backups operations, checked against the
/// model's constraints with the deployment's length bounds, as `CreateBackup`
/// checks its member ([`super::validate_name_member`]). A name that starts
/// with `arn:` is left to the lookup unchecked, so a table ARN keeps the
/// answer it had before this check (`TableNotFoundException` naming the ARN).
fn check_table_name(name: &str, bounds: (usize, usize)) -> Result<(), DynamoDbError> {
    if name.starts_with("arn:") {
        return Ok(());
    }
    super::validate_name_member(name, "tableName", bounds)
}

/// A restore's `SourceTableName` or `TargetTableName`, at the member path
/// `path`, checked before any table is looked up. A length outside the
/// bounds is the service's "TableName must be at least <min> characters
/// long and at most <max> characters long" (the model's 3 and 255 on the
/// service, the deployment's bounds here). That length counts UTF-16 code
/// units. A name within the bounds is then checked against the model's
/// constraints at `path`, which count characters (measured on DynamoDB in
/// us-east-1 on 20 Nov 2026 for both members).
///
/// # Errors
///
/// `ValidationException` for a name of a bad length or outside the pattern.
pub fn check_restore_table_name(
    name: &str,
    path: &str,
    (min, max): (usize, usize),
) -> Result<(), DynamoDbError> {
    let length = name.encode_utf16().count();
    if length < min || length > max {
        return Err(DynamoDbError::ValidationException(format!(
            "TableName must be at least {min} characters long and at most {max} characters long"
        )));
    }
    super::validate_name_member(name, path, (min, max))
}

/// The service's refusal for a missing member, by its model path.
fn member_null(path: &str) -> DynamoDbError {
    DynamoDbError::ValidationException(format!(
        "1 validation error detected: Value null at '{path}' \
         failed to satisfy constraint: Member must not be null"
    ))
}

/// The typed refusal for enabling point-in-time recovery.
///
/// `ContinuousBackupsUnavailableException` is the exception the service models
/// on `UpdateContinuousBackups`, so every SDK surfaces it as a typed error a
/// caller can match on, unlike a generic `ValidationException` whose meaning
/// lives only in the message text.
fn pitr_unsupported_error() -> DynamoDbError {
    DynamoDbError::ContinuousBackupsUnavailableException(PITR_UNSUPPORTED_MESSAGE.to_owned())
}

/// The typed refusal for `RestoreTableToPointInTime`.
///
/// `PointInTimeRecoveryUnavailableException` is the exception the service
/// models on this operation, with the message of every point-in-time recovery
/// refusal.
fn pitr_restore_unavailable_error() -> DynamoDbError {
    DynamoDbError::PointInTimeRecoveryUnavailableException(PITR_UNSUPPORTED_MESSAGE.to_owned())
}

/// The refusal of a point-in-time recovery request, given before the request
/// is authorized: every `RestoreTableToPointInTime`. `None` for every other
/// request, which is then authorized and handled as before;
/// `UpdateContinuousBackups` included, whose enable is refused by its handler
/// once the table is found. It reads only the operation name; the body
/// parameter keeps the signature of the public
/// [`crate::refuse_point_in_time_recovery`].
#[must_use]
pub fn refuse_before_authorization(operation: &str, _body: &Value) -> Option<DynamoDbError> {
    match operation {
        "RestoreTableToPointInTime" => Some(pitr_restore_unavailable_error()),
        _ => None,
    }
}

/// The continuous-backups description every table reports.
///
/// `ContinuousBackupsStatus` is always `ENABLED`, matching the service, which
/// reports `ENABLED` unconditionally. `PointInTimeRecoveryStatus` is always
/// `DISABLED` because no storage backend implements point-in-time recovery,
/// and the restorable-time fields are omitted, as the service omits them for
/// a table whose recovery is disabled. Owned by the engine rather than the
/// backends: the answer does not depend on stored state, so no backend is
/// consulted and all of them report identically.
fn default_continuous_backups_description() -> ContinuousBackupsDescription {
    ContinuousBackupsDescription {
        continuous_backups_status: "ENABLED".to_owned(),
        point_in_time_recovery_description: Some(PointInTimeRecoveryDescription {
            point_in_time_recovery_status: "DISABLED".to_owned(),
            earliest_restorable_date_time: None,
            latest_restorable_date_time: None,
        }),
    }
}

/// Verify a table exists in the caller's account, in any lifecycle status.
///
/// Through `describe_table` rather than `table_key_info`, which only
/// resolves ACTIVE tables. A missing table is `TableNotFoundException` with
/// the service's text, built from the request's name rather than the
/// backend's payload, which differs by backend.
async fn require_table_exists(
    ctx: &OperationContext,
    table_name: &str,
) -> Result<(), DynamoDbError> {
    match ctx
        .storage
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: table_name.to_owned(),
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(StorageError::TableNotFound(_)) => Err(DynamoDbError::TableNotFoundException(format!(
            "Table not found: {table_name}"
        ))),
        Err(other) => Err(storage_err_to_dynamo(other)),
    }
}

/// `PointInTimeRecoverySpecification.RecoveryPeriodInDays` that is neither
/// absent, null nor a number: the service fails to read it as an integer and
/// answers `SerializationException`. Here the check runs in the handler, after
/// authorization and the `TableName` name and ARN checks, and before the
/// handler's other checks (the service's answer measured on DynamoDB in us-east-1 on 9 Dec 2026, two samples each, on a
/// missing table, on one that exists, and with a bad or missing `TableName`
/// or flag). A list gets no message.
fn check_recovery_period_type(body: &Value) -> Result<(), DynamoDbError> {
    let period = body
        .get("PointInTimeRecoverySpecification")
        .and_then(|spec| spec.get("RecoveryPeriodInDays"));
    let message = match period {
        None | Some(Value::Null | Value::Number(_)) => return Ok(()),
        Some(Value::String(_)) => "STRING_VALUE cannot be converted to Integer",
        Some(Value::Bool(true)) => "TRUE_VALUE cannot be converted to Integer",
        Some(Value::Bool(false)) => "FALSE_VALUE cannot be converted to Integer",
        Some(Value::Array(_)) => "",
        Some(Value::Object(_)) => "Start of structure or map found where not expected",
    };
    Err(DynamoDbError::SerializationException(message.to_owned()))
}

/// A numeric `RecoveryPeriodInDays` as the service reads it into an integer:
/// a fraction truncated toward zero, then a value outside the 32-bit signed
/// range saturated to its end (measured: 0.5, -0 and -0.5 read as 0, 36.5
/// as 36, 1e20 and 2147483648 as 2147483647, -2147483649 as -2147483648).
// The float is clamped to the 32-bit range before the cast, so the cast is
// exact.
#[allow(clippy::cast_possible_truncation)]
fn recovery_period_days(days: &serde_json::Number) -> i64 {
    let (low, high) = (i64::from(i32::MIN), i64::from(i32::MAX));
    if let Some(days) = days.as_i64() {
        return days.clamp(low, high);
    }
    if days.as_u64().is_some() {
        return high;
    }
    let days = days.as_f64().unwrap_or_default().trunc();
    days.clamp(f64::from(i32::MIN), f64::from(i32::MAX)) as i64
}

/// `PointInTimeRecoverySpecification.PointInTimeRecoveryEnabled`, which the
/// model requires, checked with the specification's `RecoveryPeriodInDays`.
///
/// A request without the specification is refused with the service's text
/// for the missing member. Within it, a `RecoveryPeriodInDays` outside the
/// model's 1 to 35, read as [`recovery_period_days`] reads it and named by
/// that value, and a missing flag are each a constraint failure, the period's
/// first, reported together when both fail (measured). The JSON
/// strings `"true"` and `"false"` are taken as the booleans (the service
/// answers 200 for `"false"`, measured); any other value that is not a
/// boolean is refused as a missing flag. A null `RecoveryPeriodInDays` is
/// absent (measured). Then a disable that gives a numeric
/// `RecoveryPeriodInDays` is refused with the service's text, before the
/// table is looked up (measured on a table that does not exist).
fn point_in_time_recovery_enabled(body: &Value) -> Result<bool, DynamoDbError> {
    let spec = body
        .get("PointInTimeRecoverySpecification")
        .filter(|v| !v.is_null())
        .ok_or_else(|| member_null("pointInTimeRecoverySpecification"))?;
    let period = match spec.get("RecoveryPeriodInDays") {
        Some(Value::Number(days)) => Some(recovery_period_days(days)),
        _ => None,
    };
    let mut faults = Vec::new();
    if let Some(days) = period {
        let (min, max) = RECOVERY_PERIOD_DAYS;
        let bound = if days < min {
            Some(format!("greater than or equal to {min}"))
        } else if days > max {
            Some(format!("less than or equal to {max}"))
        } else {
            None
        };
        if let Some(bound) = bound {
            faults.push(format!(
                "Value '{days}' at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' \
                 failed to satisfy constraint: Member must have value {bound}"
            ));
        }
    }
    let flag = match spec.get("PointInTimeRecoveryEnabled") {
        Some(Value::Bool(flag)) => Some(*flag),
        Some(Value::String(s)) if s == "true" => Some(true),
        Some(Value::String(s)) if s == "false" => Some(false),
        _ => {
            faults.push(
                "Value null at 'pointInTimeRecoverySpecification.pointInTimeRecoveryEnabled' \
                 failed to satisfy constraint: Member must not be null"
                    .to_owned(),
            );
            None
        }
    };
    match (flag, faults.as_slice()) {
        (Some(false), []) if period.is_some() => Err(DynamoDbError::ValidationException(
            PERIOD_ON_DISABLE.to_owned(),
        )),
        (Some(flag), []) => Ok(flag),
        (_, [one]) => Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: {one}"
        ))),
        (_, all) => Err(DynamoDbError::ValidationException(format!(
            "{} validation errors detected: {}",
            all.len(),
            all.join("; ")
        ))),
    }
}

/// The restore's source table name, from `SourceTableName`, checked against
/// `bounds` ([`check_restore_table_name`]), or from `SourceTableArn`, which
/// must name a table: an index, stream or backup ARN is refused with the
/// service's text. Exactly one of the two members may be given.
fn restore_source_table_name(
    body: &Value,
    bounds: (usize, usize),
) -> Result<String, DynamoDbError> {
    let name = body.get("SourceTableName").and_then(Value::as_str);
    let arn = body.get("SourceTableArn").and_then(Value::as_str);
    match (name, arn) {
        (Some(name), None) => {
            check_restore_table_name(name, "sourceTableName", bounds)?;
            Ok(name.to_owned())
        }
        (None, Some(arn)) => crate::import_export::extract_table_name_from_arn(arn),
        (Some(_), Some(_)) => Err(DynamoDbError::ValidationException(
            SOURCE_NAMED_TWICE.to_owned(),
        )),
        (None, None) => Err(DynamoDbError::ValidationException(
            TABLE_NAME_REQUIRED.to_owned(),
        )),
    }
}

/// Exactly one of `RestoreDateTime` and `UseLatestRestorableTime` true.
fn check_restore_time_members(body: &Value) -> Result<(), DynamoDbError> {
    let has_date = body.get("RestoreDateTime").is_some_and(|v| !v.is_null());
    let use_latest = body
        .get("UseLatestRestorableTime")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    match (has_date, use_latest) {
        (true, true) => Err(DynamoDbError::ValidationException(
            TWO_RESTORE_TIMES.to_owned(),
        )),
        (false, false) => Err(DynamoDbError::ValidationException(
            NO_RESTORE_TIME.to_owned(),
        )),
        _ => Ok(()),
    }
}

/// Handle `DescribeContinuousBackups`.
///
/// Continuous backups report `ENABLED` (the service reports this
/// unconditionally) with `PointInTimeRecoveryStatus: DISABLED` and no
/// restorable-time window.
pub(crate) async fn handle_describe_continuous_backups(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let table_name = table_name_member(&body, "TableName")?;
    check_table_name(table_name, super::table_name_bounds(&ctx.limits))?;
    require_table_exists(ctx, table_name).await?;
    serialize_output(
        &json!({ "ContinuousBackupsDescription": default_continuous_backups_description() }),
    )
}

/// Handle `UpdateContinuousBackups`.
///
/// Enabling point-in-time recovery on a table that exists is refused with
/// `ContinuousBackupsUnavailableException`, because no storage backend
/// implements it and reporting it as enabled would promise a restore that can
/// never happen. Disabling it returns the description
/// `DescribeContinuousBackups` reports. The specification is checked before
/// the table, and the table before the refusal, as measured on the service for
/// an authorized caller.
pub(crate) async fn handle_update_continuous_backups(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    check_recovery_period_type(&body)?;
    let table_name = table_name_member(&body, "TableName")?;
    check_table_name(table_name, super::table_name_bounds(&ctx.limits))?;
    let pitr_enabled = point_in_time_recovery_enabled(&body)?;
    require_table_exists(ctx, table_name).await?;
    if pitr_enabled {
        return Err(pitr_unsupported_error());
    }
    serialize_output(
        &json!({ "ContinuousBackupsDescription": default_continuous_backups_description() }),
    )
}

/// Handle `RestoreTableToPointInTime`.
///
/// The server refuses every restore before this runs
/// ([`refuse_before_authorization`]). An existing source table is refused
/// with `PointInTimeRecoveryUnavailableException`, the exception the service
/// models on this operation (`ContinuousBackupsUnavailableException` belongs to
/// `UpdateContinuousBackups`). A previous implementation faked a restore by
/// snapshotting the current table state and ignoring `RestoreDateTime`, which
/// violates tenet 1 (fidelity over features): a restore that silently returns
/// the wrong data is worse than a refusal the caller can act on.
pub(crate) async fn handle_restore_table_to_point_in_time(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    // A missing target is reported before the source lookup (measured with a
    // missing source table and no TargetTableName).
    table_name_member(&body, "TargetTableName")?;
    let source_table_name =
        restore_source_table_name(&body, super::table_name_bounds(&ctx.limits))?;
    require_table_exists(ctx, &source_table_name).await?;
    check_restore_time_members(&body)?;
    Err(pitr_restore_unavailable_error())
}

#[cfg(test)]
mod tests;
