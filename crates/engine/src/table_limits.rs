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
};
use extenddb_core::validation::provisioned_limits::{self as limits, CapacityUnits};
use extenddb_storage::error::StorageError;

use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;

/// The page size the account's tables are listed in.
const LIST_PAGE: i32 = 100;

/// Refuse a `CreateTable`, or the table of an `ImportTable`, that the
/// account's limits do not admit.
///
/// The service reports a taken name ahead of any limit (measured), so a name
/// the account already holds gets `ResourceInUseException` (`taken_name`)
/// here. A `DeleteTable` of that name between this read and the create then
/// cannot let the create through unchecked. After that, the capacity a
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
) -> Result<(), DynamoDbError> {
    let names = table_names(ctx).await?;
    if names.contains(&input.table_name) {
        return Err(taken_name(ctx, &input.table_name).await);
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

/// The refusal of the name `name`, which the account holds. The service
/// answers a `CreateTable` of the name with `Table is being created` while
/// `CreateTable` is still creating that table (measured on 2026-12-18), and
/// with `Table already exists` for an `ACTIVE` table and for a `CREATING`
/// restore target (measured on `DynamoDB`).
pub(crate) async fn taken_name(ctx: &OperationContext, name: &str) -> DynamoDbError {
    if crate::create_table::being_created(ctx, name).await {
        return crate::create_table::table_being_created(name);
    }
    storage_err_to_dynamo(StorageError::TableAlreadyExists(name.to_owned()))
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
