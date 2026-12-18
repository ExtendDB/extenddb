// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The denial of a new table name that the service reads as a sub-resource
//! path (issue #797).
//!
//! `ImportTable` and `RestoreTableFromBackup` create a table under a name the
//! caller gives. The service builds the resource `table/<name>` from it. After
//! the length check (3 to 255 UTF-16 units), it splits the name on `/`,
//! drops the trailing empty pieces and counts the rest. With 0 pieces (slashes
//! only), 2 pieces, or 4 or more, it answers `AccessDeniedException` with no reason clause, to an admin
//! and to a caller with no policy alike, before the IAM decision (measured
//! 2026-12-18 on 36 names, two samples each). A table ARN, an index ARN and a
//! stream ARN as the name have 2 or 4 pieces, so each is denied. A name with
//! 1 or 3 pieces gets the ordinary answers: the pattern error for an admin.
//!
//! `ImportTable` is denied at once. `RestoreTableFromBackup` is denied after
//! its backup ARN is authorized, on `dynamodb:Scan`, the first of the target
//! table actions. `CreateTable` is not subject to the rule: the service
//! answers it with the pattern error for every slash name.

use extenddb_core::error::DynamoDbError;
use serde_json::Value;

use super::{PARTITION, RESTORE_TARGET_ACTIONS, SERVICE};

/// The service's table name bounds in UTF-16 units. The deployment's bounds
/// do not move this rule: the length check answers first.
const BOUNDS: std::ops::RangeInclusive<usize> = 3..=255;

/// True when the service denies `name` as the new table name of an
/// `ImportTable` or a `RestoreTableFromBackup`: it is within the length bounds
/// and splits on `/` into any count of pieces but 1 or 3, once the trailing
/// empty pieces are dropped (0 pieces for a name of slashes only).
pub(crate) fn is_sub_resource_name(name: &str) -> bool {
    if !BOUNDS.contains(&name.encode_utf16().count()) {
        return false;
    }
    let trimmed = name.trim_end_matches('/');
    let pieces = if trimmed.is_empty() {
        0
    } else {
        trimmed.split('/').count()
    };
    // An all-slash name has 0 pieces and is denied too (measured 2026-12-18).
    pieces != 1 && pieces != 3
}

/// The new table name field of `operation` and the action its denial names.
fn new_table_name<'a>(operation: &str, input: &'a Value) -> Option<(&'a str, &'static str)> {
    let (name, action) = match operation {
        "ImportTable" => (
            input.get("TableCreationParameters")?.get("TableName")?,
            "ImportTable",
        ),
        "RestoreTableFromBackup" => (input.get("TargetTableName")?, RESTORE_TARGET_ACTIONS[0]),
        _ => return None,
    };
    Some((name.as_str()?, action))
}

/// Whether `operation` carries a new table name that this module denies. The
/// request gate uses it to leave the answer to [`deny`].
pub(crate) fn is_denied_name(operation: &str, input: &Value) -> bool {
    new_table_name(operation, input).is_some_and(|(name, _)| is_sub_resource_name(name))
}

/// The service's denial for a new table name that [`is_sub_resource_name`]
/// holds for; `Ok` for every other request. `principal` is the caller as a
/// denial writes it.
///
/// # Errors
///
/// `AccessDeniedException` with the service's text and no reason clause.
pub(crate) fn deny(
    operation: &str,
    input: &Value,
    principal: &str,
    region: &str,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    match new_table_name(operation, input) {
        Some((name, action)) if is_sub_resource_name(name) => {
            Err(DynamoDbError::AccessDeniedException(format!(
                "User: {principal} is not authorized to perform: dynamodb:{action} on resource: \
                 arn:{PARTITION}:{SERVICE}:{region}:{account_id}:table/{name}"
            )))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;
