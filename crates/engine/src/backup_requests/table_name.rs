// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `TableName` member of `CreateBackup` and `ListBackups`.

use extenddb_core::arn::ArnFields;
use extenddb_core::error::{DynamoDbError, validation_error};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::validation::table_name_length::{ARN_PATTERN_CLAUSE, arn_length_clause};
use extenddb_core::validation::{validate_name_member, validate_table_name_chars};
use serde_json::Value;

use super::{required_str, table_name_bounds};

/// The `TableName` of `CreateBackup` and `ListBackups`, which the service
/// accepts as the table's name or its ARN (measured on DynamoDB; the model
/// gives the member the `TableName` shape, max 255, so an SDK built from it
/// refuses the ARN form client-side and only a hand-built request sends it).
/// An ARN is `arn:aws:dynamodb:<region>:<account>:table/<name>`: another
/// account's is `AccessDeniedException`, as a backup ARN of another account
/// is, checked first (an ARN of another account in another region is
/// `AccessDeniedException` on the service, measured on DynamoDB for
/// CreateBackup and ListBackups); one whose region is not this server's
/// (`region`, compared as written, so `US-EAST-1` differs from `us-east-1`)
/// is `ValidationException` with the service's text (`1 validation error
/// detected: Invalid AWS region in '<arn>'`, measured the same way). The
/// name part, which may hold a `:`, then gets the ARN clauses the server's
/// ARN gate gives, with the whole ARN as the value: its length in UTF-16
/// code units, then its pattern (measured on DynamoDB in us-east-1 on 25 Dec
/// 2026, twice each, for an empty name, `a`, `ab`, `a!`, `abc!`, `a:b`,
/// three U+00E9, one and 128 U+1F600 and 256 characters).
pub(crate) fn create_backup_table_name<'a>(
    body: &'a Value,
    account_id: &str,
    region: &str,
    limits: &LimitsConfig,
) -> Result<&'a str, DynamoDbError> {
    let value = required_str(body, "TableName", "tableName")?;
    if !value.starts_with("arn:") {
        validate_name_member(value, "tableName", table_name_bounds(limits))?;
        return Ok(value);
    }
    let not_valid = || {
        DynamoDbError::ValidationException(
            "Invalid Request: TableName is not a valid table name or table ARN".to_owned(),
        )
    };
    let Some(ArnFields {
        partition,
        service: "dynamodb",
        region: arn_region,
        account: arn_account,
        resource,
    }) = extenddb_core::arn::fields(value)
    else {
        return Err(not_valid());
    };
    if partition != extenddb_storage::util::ARN_PARTITION
        || arn_region.is_empty()
        || arn_account.is_empty()
        || !arn_account.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(not_valid());
    }
    let Some(name) = resource.strip_prefix("table/") else {
        return Err(not_valid());
    };
    if name.contains('/') {
        return Err(not_valid());
    }
    // The account before the region: another account's ARN in another
    // region is AccessDeniedException on the service (measured on DynamoDB
    // for CreateBackup and ListBackups, twice each).
    if arn_account != account_id {
        return Err(DynamoDbError::AccessDeniedException(
            "Access is denied".to_owned(),
        ));
    }
    if arn_region != region {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Invalid AWS region in '{value}'"
        )));
    }
    let clause = arn_length_clause(name, true).or_else(|| {
        validate_table_name_chars(name)
            .is_err()
            .then_some(ARN_PATTERN_CLAUSE)
    });
    match clause {
        Some(clause) => Err(DynamoDbError::ValidationException(validation_error(
            value,
            "tableName",
            clause,
        ))),
        None => Ok(name),
    }
}
