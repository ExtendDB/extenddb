// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `BackupArn` whose region is not the server's (`server.region`, compared
//! as written).
//!
//! The service does not look a backup up under another region's spelling of
//! its ARN (measured on DynamoDB in us-east-1, each request twice, on
//! 2026-12-11): `DescribeBackup`, `DeleteBackup`, and a
//! `RestoreTableFromBackup` with an `SSESpecificationOverride` answer
//! `BackupNotFoundException` "Backup not found: <the ARN as sent>" for an
//! `AVAILABLE` backup named with its region rewritten (`us-west-2` and
//! `eu-west-3`), the text keeping a trailing newline or CRLF the lookup
//! trimmed, and `DeleteBackup` leaves the backup in place. The account is
//! checked first, so another account's ARN in another region is still
//! `AccessDeniedException`.
//!
//! So a `BackupArn` in another region is looked up under the ARN as written
//! (trimmed) and nowhere else. A backup ExtendDB created under an earlier
//! `server.region` is stored under that region's ARN, which `ListBackups`
//! reports, so that ARN still describes, deletes and restores the backup,
//! with main's answers in every state of its row; the ARN rewritten in
//! another region names nothing.
//!
//! A `server.region` outside `[a-z0-9-]` (such as `LOCAL`) has no other
//! region: a request cannot name it (`check_backup_arn` refuses that region
//! in a `BackupArn`), so the backups an earlier release created under it are
//! stored under an ARN no request can send. On such a server every
//! `BackupArn` keeps main's lookup, rebuilt in `server.region` and then as
//! written ([`BackupArnSpellings::new`]), and none of this module's other
//! answers apply.
//!
//! A restore by an ARN in another region that names no stored backup, with
//! an `SSESpecificationOverride`, answers for the target name as the service
//! does (measured on DynamoDB on 2026-12-11, each twice): an `ACTIVE` table
//! of that name is `TableAlreadyExistsException`, a `CREATING` restore target
//! whose source backup has the request's table and backup id is
//! `TableInUseException` naming the ARN as written (trimmed: the service's
//! text drops a trailing newline here), and any other target
//! (none, or another backup's `CREATING` restore target) leaves
//! `BackupNotFoundException` ([`missing_backup`]).

use extenddb_core::backup_format::{BackupArn, is_region};
use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{DescribeTableInput, TableStatus};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::BackupArnParts;
use extenddb_storage::{RestoreTableOverrides, TableEngine};
use serde_json::Value;

use super::{BackupArnSpellings, backup_not_found, restore_storage_err_to_dynamo};
use crate::backup_requests::check_backup_arn;

impl BackupArnSpellings {
    /// The spellings a request's `BackupArn` is looked up under: the ARN
    /// this deployment issues for the backup named when the ARN's region is
    /// the server's or the server's region is outside `[a-z0-9-]`, and only
    /// the ARN as written (trimmed) when it is another region.
    pub(super) fn requested(parts: &BackupArnParts<'_>, region: &str) -> Self {
        if !is_other_region(parts.region, region) {
            return Self::new(parts, region);
        }
        Self {
            canonical: parts.arn.to_owned(),
            as_written: None,
            canonical_arn: BackupArn::parse(parts.arn).ok(),
            as_written_arn: None,
        }
    }
}

/// Whether `arn_region`, the region of a `BackupArn` a request sent, is
/// another region than `server_region`. A `server_region` outside
/// `[a-z0-9-]` has none, as the module documentation says.
fn is_other_region(arn_region: &str, server_region: &str) -> bool {
    is_region(server_region) && arn_region != server_region
}

/// The request's `BackupArn` as sent (untrimmed) when it is a backup ARN
/// in another region than `region` ([`is_other_region`]).
pub(super) fn in_other_region<'a>(body: &'a Value, region: &str) -> Option<&'a str> {
    let sent = body.get("BackupArn")?.as_str()?;
    let parts = check_backup_arn(sent).ok()?;
    is_other_region(parts.region, region).then_some(sent)
}

/// A `BackupNotFoundException` for a `BackupArn` in another region names the
/// ARN as sent, surrounding whitespace included, as the service's does;
/// every other error is returned as it is.
pub(super) fn not_found_as_sent(body: &Value, region: &str, e: DynamoDbError) -> DynamoDbError {
    match (e, in_other_region(body, region)) {
        (DynamoDbError::BackupNotFoundException(_), Some(sent)) => backup_not_found(sent),
        (e, _) => e,
    }
}

/// The answer of a restore whose lookup found nothing (`missing`, a
/// `BackupNotFoundException`). For a `BackupArn` in another region with an
/// `SSESpecificationOverride`, the target name decides it, as the module
/// documentation says; every other request keeps `missing`. A failure to
/// read the target keeps `missing` too, the answer the request had before
/// the target was read.
pub(super) async fn missing_backup<S: TableEngine + ?Sized>(
    storage: &S,
    account_id: &str,
    target_table_name: &str,
    body: &Value,
    region: &str,
    overrides: &RestoreTableOverrides,
    missing: DynamoDbError,
) -> DynamoDbError {
    let Some(sent) = in_other_region(body, region) else {
        return missing;
    };
    if overrides.sse_specification.is_none() {
        return missing;
    }
    let probe = storage
        .describe_table(
            account_id,
            DescribeTableInput {
                table_name: target_table_name.to_owned(),
            },
        )
        .await;
    let desc = match probe {
        Ok(desc) => desc,
        Err(StorageError::TableNotFound(_)) => return missing,
        Err(e) => {
            tracing::warn!(
                "RestoreTableFromBackup {sent:?}: target {target_table_name} not read: {e}"
            );
            return missing;
        }
    };
    match desc.table_status {
        TableStatus::Active => restore_storage_err_to_dynamo(StorageError::TableAlreadyExists(
            target_table_name.to_owned(),
        )),
        TableStatus::Creating if restores_from_the_backup_named(&desc, sent) => {
            restore_storage_err_to_dynamo(StorageError::TableBeingRestored {
                table_name: target_table_name.to_owned(),
                backup_arn: extenddb_core::backup_format::trim_backup_arn(sent).to_owned(),
            })
        }
        _ => missing,
    }
}

/// Whether `desc`, a `CREATING` table, is the restore target of the backup
/// `sent` names: the same account, table and backup id, whatever the region.
fn restores_from_the_backup_named(
    desc: &extenddb_core::types::TableDescription,
    sent: &str,
) -> bool {
    let source = desc
        .restore_summary
        .as_ref()
        .and_then(|s| s.source_backup_arn.as_deref());
    let (Some(source), Ok(sent)) = (source, check_backup_arn(sent)) else {
        return false;
    };
    check_backup_arn(source).is_ok_and(|source| {
        source.account_id == sent.account_id
            && source.table_name == sent.table_name
            && source.backup_id == sent.backup_id
    })
}
