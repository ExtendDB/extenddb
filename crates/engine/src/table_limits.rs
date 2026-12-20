// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The account limits `CreateTable`, `ImportTable` and `UpdateTable` enforce
//! before the backend is called: the table quota and the provisioned-capacity
//! maxima.
//! The checks and their sentences are in
//! [`extenddb_core::validation::provisioned_limits`]; this module reads what
//! the account holds.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    CreateTableInput, DescribeTableInput, ListTablesInput, TableDescription, UpdateTableInput,
    epoch_seconds_now,
};
use extenddb_core::validation::provisioned_limits::{self as limits, CapacityUnits};
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;

/// The page size the account's tables are listed in.
const LIST_PAGE: i32 = 100;

/// How long after a table's `CreationDateTime` a `CreateTable` of its name
/// gets `Table is being created` while `CreateTable` is still creating it, in
/// seconds. After that the service answers `Table already exists`, the table
/// still `CREATING`: on eight tables the answer changed between about 1.3 and
/// 3 s after the first `CreateTable` answered, at a different time on each
/// (measured on 2026-12-19). An `UpdateTable` gets `Table is being created`
/// for the whole window. `CreationDateTime` is in whole seconds on SQLite and
/// on the database clock on PostgreSQL. On Cassandra it is taken before
/// `CreateTable` creates the tables, so a `CreateTable` that takes 2 s or
/// more leaves no `Table is being created` answer after its own answer
/// (#NNNN).
const BEING_CREATED_SECONDS: f64 = 2.0;

/// The request that [`enforce_create_table`] checks the table of.
#[derive(Clone, Copy)]
pub(crate) enum CreatedBy {
    CreateTable,
    ImportTable,
}

/// Refuse a `CreateTable`, or the table of an `ImportTable`, that the
/// account's limits do not admit.
///
/// The service reports a taken name ahead of any limit (measured), so a name
/// the account already holds gets `ResourceInUseException` here: from
/// `taken_name` for a `CreateTable`, and `Table already exists` for an
/// `ImportTable`. The service gives an `ImportTable` of a `CREATING` table's
/// name that text from 1.25 to 3.5 s after the `CreateTable` on, and accepted
/// it before that (measured on 2026-12-19). A `DeleteTable` of that name
/// between this read and the create then cannot let the create through
/// unchecked. After that, the capacity a
/// provisioned table asks for, then the table quota. Nothing holds the
/// account between this read and the create, so concurrent requests can each
/// pass a check: the account can end over a capacity maximum, or over the
/// quota by one table fewer than the number of those requests.
///
/// # Errors
///
/// `ResourceInUseException` for a taken name, `LimitExceededException` when
/// a limit refuses the table, or the storage error that stopped the
/// account's tables from being read.
pub(crate) async fn enforce_create_table(
    ctx: &OperationContext,
    input: &CreateTableInput,
    created_by: CreatedBy,
) -> Result<(), DynamoDbError> {
    let names = table_names(ctx).await?;
    if names.contains(&input.table_name) {
        return Err(match created_by {
            CreatedBy::CreateTable => taken_name(ctx, &input.table_name).await,
            CreatedBy::ImportTable => {
                storage_err_to_dynamo(StorageError::TableAlreadyExists(input.table_name.clone()))
            }
        });
    }
    if limits::create_table_capacity(input).is_some() {
        let reserved = reserved_capacity(ctx, &names).await?;
        limits::check_create_table_capacity(input, reserved, &ctx.limits, &ctx.region)?;
    }
    limits::check_table_count(names.len(), &ctx.limits)
}

/// Refuse an `UpdateTable` that would raise `existing`, or the account, above
/// a provisioned-capacity maximum.
///
/// # Errors
///
/// `LimitExceededException` when a maximum refuses the change, or the storage
/// error that stopped the account's tables from being read.
pub(crate) async fn enforce_update_table(
    ctx: &OperationContext,
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Result<(), DynamoDbError> {
    let Some(after) = limits::update_table_capacity(existing, input) else {
        return Ok(());
    };
    let names = table_names(ctx).await?;
    let reserved = reserved_capacity(ctx, &names).await?;
    limits::check_update_table_capacity(
        input.provisioned_throughput.as_ref(),
        existing,
        reserved,
        after,
        &ctx.limits,
        &ctx.region,
    )
}

/// Every table name in the caller's account.
async fn table_names(ctx: &OperationContext) -> Result<Vec<String>, DynamoDbError> {
    let mut names = Vec::new();
    let mut start = None;
    loop {
        let page = ctx
            .storage
            .list_tables(
                &ctx.account_id,
                ListTablesInput {
                    limit: Some(LIST_PAGE),
                    exclusive_start_table_name: start,
                },
            )
            .await
            .map_err(storage_err_to_dynamo)?;
        let empty = page.table_names.is_empty();
        names.extend(page.table_names);
        match page.last_evaluated_table_name {
            Some(last) if !empty => start = Some(last),
            _ => return Ok(names),
        }
    }
}

/// The refusal of a `CreateTable` of the name `name`, which the account
/// holds: `Table is being created` when [`being_created_at`] the time of the
/// read, and `Table already exists` in every other case, a `CREATING` restore
/// target included. The service answered a `CreateTable` of a restore
/// target's name `Table is being used: <name>` up to 20 s after the restore,
/// and `Table already exists` after 20 to 30 s.
pub(crate) async fn taken_name(ctx: &OperationContext, name: &str) -> DynamoDbError {
    let input = DescribeTableInput {
        table_name: name.to_owned(),
    };
    let described = ctx.storage.describe_table(&ctx.account_id, input).await;
    if described.is_ok_and(|desc| being_created_at(&desc, epoch_seconds_now())) {
        return crate::create_table::table_being_created(name);
    }
    storage_err_to_dynamo(StorageError::TableAlreadyExists(name.to_owned()))
}

/// Whether a `CreateTable` of the name of the table `desc` describes, at
/// `now` (seconds since the epoch), gets `Table is being created`: the table
/// is being created and less than [`BEING_CREATED_SECONDS`] old.
fn being_created_at(desc: &TableDescription, now: f64) -> bool {
    crate::create_table::is_being_created(desc)
        && desc
            .creation_date_time
            .is_some_and(|at| now - at < BEING_CREATED_SECONDS)
}

/// What the tables `names` and their global secondary indexes hold.
async fn reserved_capacity(
    ctx: &OperationContext,
    names: &[String],
) -> Result<CapacityUnits, DynamoDbError> {
    let mut reserved = CapacityUnits::default();
    for name in names {
        let described = ctx
            .storage
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: name.clone(),
                },
            )
            .await;
        match described {
            Ok(desc) => reserved = reserved.saturating_add(limits::table_capacity(&desc)),
            // Deleted since it was listed, so it holds nothing.
            Err(StorageError::TableNotFound(_)) => {}
            Err(e) => return Err(storage_err_to_dynamo(e)),
        }
    }
    Ok(reserved)
}

#[cfg(test)]
#[path = "table_limits_tests.rs"]
mod tests;
