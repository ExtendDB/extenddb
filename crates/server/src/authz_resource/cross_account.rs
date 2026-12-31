// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of a request that names a resource in another account.
//!
//! ExtendDB has no resource-based policies, so a resource ARN in another
//! account is always refused, before the IAM decision. DynamoDB gives a caller
//! allowed `dynamodb:*` on `*` and a caller with no policy the same answer,
//! and the answer depends on the operation and on whether the account exists
//! (measured 2026-11-03 in us-east-1, with an account that exists and with
//! `999999999999`, which does not):
//!
//! | Operations | Account exists | Account does not exist |
//! |---|---|---|
//! | the tag operations, `DescribeTable`, `UpdateTable`, `BatchWriteItem`, `TransactGetItems`, `TransactWriteItems`, `DescribeStream`, `GetShardIterator` | [`resource_policy_denial`] | "Access is denied" |
//! | `GetItem`, `PutItem`, `UpdateItem`, `Query`, `Scan`, `BatchGetItem` | [`resource_policy_denial`] | "The caller is not authorized to access the specified resource." |
//! | `CreateTable`, `DescribeTimeToLive`, `UpdateTimeToLive`, `DescribeContinuousBackups`, `UpdateContinuousBackups`, `CreateBackup`, `ListBackups`, `DescribeBackup`, `RestoreTableFromBackup`, `ExportTableToPointInTime` | ValidationException [`OWNER_ONLY`] | "Access is denied" |
//! | `RestoreTableToPointInTime` | ValidationException [`OWNER_ONLY`] | the same |
//!
//! The server refuses every `RestoreTableToPointInTime` before this code
//! runs. An `UpdateContinuousBackups` that enables point-in-time recovery
//! gets these answers, as a disable does.
//!
//! `GetRecords` names its stream in the first `|` segment of its shard
//! iterator, and takes the answers of `GetShardIterator` for a well-formed
//! stream ARN of another account there
//! ([`super::stream_scope::stream_arn_well_formed`]). The service answers
//! "Access is denied" to such an iterator for an account that does not
//! exist, before it checks the rest of the iterator or its length, and
//! `Invalid ShardIterator` when the first segment is not a well-formed stream
//! ARN (measured 2026-12-16 and 2026-12-17). For an account that exists, a
//! stream ARN outside this deployment's partition, service and region is
//! `Invalid ShardIterator` here, as `GetShardIterator` answers
//! `Invalid StreamArn`; the service's answer there is not measured.
//!
//! `DeleteTable`, `DeleteItem` and `DeleteBackup` were not sent to the
//! service; they take the answers of `UpdateTable`, `UpdateItem` and
//! `DescribeBackup`. `SearchVectors` has no service counterpart and takes the
//! answers of `DescribeTable`, naming the vector index ARN as `Query` and
//! `Scan` name theirs.
//!
//! On the service a `StreamArn` that is not a stream ARN (a table, index or
//! backup ARN included), or has an empty partition, service or account field,
//! is ValidationException "Invalid StreamArn" before any of these answers, in
//! every account (measured 2026-11-05); `authorize_request` checks it before
//! this refusal ([`super::validate_stream_arn_kind`]). The other ARN shape
//! checks sit between the two answers: an index or backup ARN in
//! `ResourceArn`, or a `StreamArn` with another partition, service or region,
//! an empty region included, is "Access is denied" in an account that does
//! not exist and gets the shape ValidationException in one that does
//! (measured 2026-11-03 and 2026-11-05). ExtendDB runs its own shape checks at
//! that point ([`answer`]). A table ARN in `TableName` with another partition,
//! service or region, or naming an index or backup, gets the answers above,
//! where the service answers a ValidationException (#794). A stream ARN with
//! an empty region in a tag operation's `ResourceArn`, in an account that
//! exists, gets [`resource_policy_denial`], where the service's denial ends
//! after the resource ARN, with no reason clause (measured 2026-11-05). A
//! batch or transaction whose tables are in more than one account, the
//! caller's included, is refused with [`MIXED_ACCOUNTS`] whichever accounts
//! they are.
//!
//! An account segment that is not 12 ASCII digits gets the answers for an
//! account that does not exist, without a catalog lookup (measured
//! 2026-11-06; see [`account_in_catalog`]).
//!
//! An account exists here when this deployment's catalog holds it. Fields the
//! service reads as a name rather than an ARN (`ListStreams` `TableName`,
//! `RestoreTableToPointInTime` `SourceTableName`, the `ImportTable` table name,
//! a restore's `TargetTableName`) are not checked, and neither is a
//! `TableName` that the service ignores
//! ([`crate::table_name_gate::has_no_table_member`]).

use std::collections::{BTreeSet, HashMap};

use extenddb_auth::AuthIdentity;
use extenddb_core::error::DynamoDbError;
use serde_json::Value;

use crate::AppState;

/// The ValidationException message for an operation only the resource owner's
/// account may call, as the service writes it (with U+2019 in "owner's").
pub(crate) const OWNER_ONLY: &str =
    "This action is only supported by accounts that match the resource owner\u{2019}s account.";

/// The ValidationException message for a batch or transaction whose tables
/// are in more than one account.
pub(crate) const MIXED_ACCOUNTS: &str =
    "Invalid request! All tables in the request must be from a single account.";

const ACCESS_IS_DENIED: &str = "Access is denied";
const CALLER_NOT_AUTHORIZED: &str =
    "The caller is not authorized to access the specified resource.";

/// Another account's resource named by a request.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum OtherAccount {
    /// The first such resource, with the action and resource a denial names.
    Resource {
        action: String,
        resource: String,
        account: String,
    },
    /// A batch or transaction whose tables are in more than one account.
    Mixed,
}

/// The account of a `DynamoDB` resource ARN (`table/...`), or `None` for a
/// bare name or any other value.
fn arn_account(value: &str) -> Option<String> {
    extenddb_core::arn::parse(value).map(|r| r.account)
}

/// The first resource `input` names by an ARN whose account is not
/// `account_id`, or `Mixed` for a batch or transaction across accounts.
pub(crate) fn find(operation: &str, input: &Value, account_id: &str) -> Option<OtherAccount> {
    let field = |key: &str| input.get(key).and_then(Value::as_str);
    let other = |value: &str, resource: String| {
        let account = arn_account(value)?;
        (account != account_id).then(|| OtherAccount::Resource {
            action: operation.to_owned(),
            resource,
            account,
        })
    };
    let named = |key: &str| field(key).and_then(|v| other(v, v.to_owned()));
    match operation {
        // The service reads the account of a tag operation's ARN first, whatever
        // the service and resource parts hold (measured 2026-12-28, #1243).
        "TagResource" | "UntagResource" | "ListTagsOfResource" => {
            let arn = field("ResourceArn")?;
            let account = extenddb_core::arn::fields(arn)?.account;
            (account != account_id).then(|| OtherAccount::Resource {
                action: operation.to_owned(),
                resource: arn.to_owned(),
                account: account.to_owned(),
            })
        }
        "DescribeStream" | "GetShardIterator" => named("StreamArn"),
        // A shard iterator names its stream in its first `|` segment. The
        // service refuses a well-formed stream ARN of another account there
        // before it checks the rest of the iterator; any other first segment
        // does not decode (#1936).
        "GetRecords" => field("ShardIterator")
            .and_then(|token| token.split_once('|'))
            .filter(|(arn, _)| super::stream_scope::stream_arn_well_formed(arn))
            .and_then(|(arn, _)| other(arn, arn.to_owned())),
        // The engine trims a BackupArn before it resolves it, so the account
        // is read from the trimmed value too.
        "DescribeBackup" | "DeleteBackup" | "RestoreTableFromBackup" => field("BackupArn")
            .map(extenddb_core::backup_format::trim_backup_arn)
            .and_then(|v| other(v, v.to_owned())),
        "ExportTableToPointInTime" => named("TableArn"),
        // The server refuses every RestoreTableToPointInTime before this
        // code runs.
        "RestoreTableToPointInTime" => named("SourceTableArn"),
        "BatchGetItem" | "BatchWriteItem" | "TransactGetItems" | "TransactWriteItems" => {
            batch_or_transaction(operation, input, account_id)
        }
        "ListStreams" | "ImportTable" | "ListTables" => None,
        _ if crate::table_name_gate::has_no_table_member(operation) => None,
        // An index query names the index ARN, built from the table ARN as
        // written (measured: `.../table/<T>/index/<I>`). SearchVectors names
        // its index the same way, as `authz_targets` does.
        "Query" | "Scan" | "SearchVectors" => {
            let table = field("TableName")?;
            let resource = match field("IndexName") {
                Some(index)
                    if !index.is_empty()
                        && extenddb_core::arn::parse(table).is_some_and(|r| r.sub.is_none()) =>
                {
                    format!("{table}/index/{index}")
                }
                _ => table.to_owned(),
            };
            other(table, resource)
        }
        _ => named("TableName"),
    }
}

/// The tables of a batch or transaction, in request order, with the action
/// each is authorized for: `Mixed` when they are in more than one account
/// (a bare name is in the caller's), else the first in another account.
fn batch_or_transaction(operation: &str, input: &Value, account_id: &str) -> Option<OtherAccount> {
    // Only each target's table and action are read here. The limits govern
    // how the expressions are read for Attributes, which this check ignores,
    // so the defaults serve.
    let targets = crate::leading_keys::batch_transact_targets(
        operation,
        input,
        &HashMap::new(),
        &extenddb_core::limits::LimitsConfig::default(),
    )?;
    let mut accounts = BTreeSet::new();
    let mut first = None;
    for target in targets {
        let account = arn_account(&target.table).unwrap_or_else(|| account_id.to_owned());
        if first.is_none() && account != account_id {
            first = Some(OtherAccount::Resource {
                action: target.action,
                resource: target.table,
                account: account.clone(),
            });
        }
        accounts.insert(account);
    }
    if accounts.len() > 1 {
        return Some(OtherAccount::Mixed);
    }
    first
}

/// The denial for a resource in an account that exists, which has no
/// resource-based policy granting the caller anything. `action` is the bare
/// operation; `resource` is the ARN as the caller wrote it.
pub(crate) fn resource_policy_denial(principal: &str, action: &str, resource: &str) -> String {
    format!(
        "User: {principal} is not authorized to perform: dynamodb:{action} on resource: \
         {resource} because no resource-based policy allows the dynamodb:{action} action"
    )
}

/// The error for `operation` naming `resource` in another account, by whether
/// the catalog holds that account (`known`). See the module docs.
pub(crate) fn refusal(
    operation: &str,
    action: &str,
    resource: &str,
    known: bool,
    principal: &str,
) -> DynamoDbError {
    let access_denied = |m: &str| DynamoDbError::AccessDeniedException(m.to_owned());
    match (operation, known) {
        ("RestoreTableToPointInTime", _)
        | (
            "CreateTable"
            | "DescribeTimeToLive"
            | "UpdateTimeToLive"
            | "DescribeContinuousBackups"
            | "UpdateContinuousBackups"
            | "CreateBackup"
            | "ListBackups"
            | "DescribeBackup"
            | "DeleteBackup"
            | "RestoreTableFromBackup"
            | "ExportTableToPointInTime",
            true,
        ) => DynamoDbError::ValidationException(OWNER_ONLY.to_owned()),
        (_, true) => access_denied(&resource_policy_denial(principal, action, resource)),
        (
            "GetItem" | "PutItem" | "UpdateItem" | "DeleteItem" | "Query" | "Scan" | "BatchGetItem",
            false,
        ) => access_denied(CALLER_NOT_AUTHORIZED),
        (_, false) => access_denied(ACCESS_IS_DENIED),
    }
}

/// True when this deployment's catalog holds `account`. A deployment without
/// a catalog store knows no other account. A lookup failure fails the request
/// (it is refused either way) with the authorization layer's internal error.
///
/// An account segment that is not 12 ASCII digits is not looked up: the
/// management API creates no such account, on PostgreSQL one that carries
/// U+0000 cannot be bound, and Cassandra refuses the empty one as a partition
/// key, so the lookup would fail the request with an internal error. The
/// service answers it as an account that does not exist (measured 2026-11-06
/// with `1234` and U+0000, `12345678901x`, 11 and 13 digits, in `TableArn`,
/// `SourceTableArn`, `ResourceArn`, `StreamArn`, `BackupArn` and the
/// control-plane `TableName`).
async fn account_in_catalog(state: &AppState, account: &str) -> Result<bool, DynamoDbError> {
    if !extenddb_core::arn::is_account_id(account) {
        return Ok(false);
    }
    let Some(store) = state.catalog_store.as_ref() else {
        return Ok(false);
    };
    match store.list_accounts_for(account).await {
        Ok(rows) => Ok(rows.iter().any(|(id, _)| id == account)),
        Err(e) => {
            tracing::error!("Authorization: account lookup failed: {e:?}");
            Err(DynamoDbError::InternalServerError(
                "Internal error during authorization".to_owned(),
            ))
        }
    }
}

/// The principal a denial names, in the form the service writes it.
pub(crate) fn principal_arn(identity: &AuthIdentity) -> String {
    match identity {
        AuthIdentity::User {
            account_id,
            user_name,
        } => format!("arn:aws:iam::{account_id}:user/{user_name}"),
        AuthIdentity::RoleSession {
            account_id,
            role_name,
            session_name,
            ..
        } => format!("arn:aws:sts::{account_id}:assumed-role/{role_name}/{session_name}"),
    }
}

/// The error for `operation` naming `resource` in another account. For an
/// account that exists ExtendDB's ARN shape checks run first (for the tag
/// operations the request's tags are checked after the shape), and one that
/// does not is refused before them, as on the service (measured 2026-11-03
/// with an index or backup ARN in `ResourceArn`, and 2026-11-05 with a
/// `StreamArn` in another partition, service or region, an empty region
/// included). For a `StreamArn` the shape check compares the partition,
/// service and region with this deployment's (`region` is the server's), so
/// such a `StreamArn` in an account that exists is "Invalid StreamArn". A
/// `StreamArn` that is not a stream ARN, or has an empty partition, service or
/// account field, does not reach this point: `authorize_request` refuses it
/// first, in every account (measured 2026-11-05). The stream ARN of a
/// `GetRecords` iterator takes the shape check of a `StreamArn`, and an
/// iterator whose stream ARN fails it is `Invalid ShardIterator`. The
/// service's answer to such an iterator in an account that exists is not
/// measured (it needs a second account).
fn answer(
    operation: &str,
    input: &Value,
    action: &str,
    resource: &str,
    known: bool,
    principal: &str,
    region: &str,
) -> DynamoDbError {
    if known {
        let shape = match operation {
            "TagResource" | "UntagResource" | "ListTagsOfResource" => {
                super::validate_tag_resource_arn_shape(resource)
                    .and_then(|()| crate::request_tags::validate_request_tags(operation, input))
            }
            "GetRecords" => {
                super::stream_scope::check_stream_arn_scope(resource, region).map_err(|_| {
                    DynamoDbError::ValidationException("Invalid ShardIterator".to_owned())
                })
            }
            _ => super::validate_operation_arns(operation, input, region),
        };
        if let Err(e) = shape {
            return e;
        }
    }
    refusal(operation, action, resource, known, principal)
}

/// Refuse a request that names a resource in another account, before the IAM
/// decision, with the answer in the module docs. `Ok` when every resource the
/// request names by ARN is in `account_id`.
///
/// A batch or transaction outside its count limits gets the refusal of
/// `check_request_item_counts` first: the count, the `SerializationException`
/// of a batch that `check_batch_counts` refuses (an empty `RequestItems`, too
/// many tables, or a table with no request or key or too many) and that holds
/// a value of another JSON type or a `B` text that DynamoDB does not decode,
/// or for a batch over its total the first fault
/// of its body. The ARN shape checks run as [`answer`] describes.
pub(crate) async fn refuse(
    state: &AppState,
    identity: &AuthIdentity,
    operation: &str,
    input: &Value,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    let Some(other) = find(operation, input, account_id) else {
        return Ok(());
    };
    extenddb_engine::check_request_item_counts(operation, input, &state.limits)?;
    let OtherAccount::Resource {
        action,
        resource,
        account,
    } = other
    else {
        return Err(DynamoDbError::ValidationException(
            MIXED_ACCOUNTS.to_owned(),
        ));
    };
    let known = account_in_catalog(state, &account).await?;
    Err(answer(
        operation,
        input,
        &action,
        &resource,
        known,
        &principal_arn(identity),
        &state.region,
    ))
}

#[cfg(test)]
mod tests;
