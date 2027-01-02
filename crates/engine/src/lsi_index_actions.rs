// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of an `UpdateTable` `GlobalSecondaryIndexUpdates` `Delete` or
//! `Update` that names one of the table's local secondary indexes.
//!
//! Measured in us-east-1 on 2026-12-28, each request twice, on tables keyed on
//! `pk` and `sk` with the LSI `LsiOne` on `lsiSk` and the GSI `GsiOne`.
//! `DescribeTable` was unchanged after each refusal.
//!
//! - On a PAY_PER_REQUEST table, a `Delete` of `LsiOne`, alone, beside
//!   `OnDemandThroughput` and beside `BillingMode` `PAY_PER_REQUEST` (the
//!   table's own mode): `ValidationException` "Cannot delete an index that is
//!   not a GlobalSecondaryIndex: LsiOne".
//! - On a PAY_PER_REQUEST table, an `Update` of `LsiOne` carrying
//!   `OnDemandThroughput`, a `ProvisionedThroughput` of 1 and 1, or nothing:
//!   `ValidationException` "Cannot update an index that is not a
//!   GlobalSecondaryIndex: LsiOne", ahead of the sentence the service gives an
//!   `Update` without `WarmThroughput` on a PAY_PER_REQUEST table.
//! - Answered ahead of both texts: the element rules checked before the table
//!   is read (a repeated index name), the billing mode rules, the stream
//!   rules, a missing table, the `WarmThroughput` value rules of another
//!   element (an `Update` of `GsiOne` below its current warm throughput, in
//!   either order), and `TableClass` beside the action ("TableClass
//!   modification must be the only operation in the request").
//! - Answered ahead of both texts, and checked here by
//!   [`refuse_by_table_state`] because the stores do not all make the check:
//!   a table that is CREATING ("Table is being created", with its GSI also
//!   CREATING) or DELETING ("Table is being deleted"), and, for a `Delete`,
//!   the one online index limit while a GSI of the table is CREATING or
//!   DELETING, and "Can't create or delete indexes while table IOPS are being
//!   updated" while the table is UPDATING from a capacity change.
//! - The engine keeps no cause for an UPDATING window, so a `Delete` in a
//!   window that a stream change opened answers the capacity window text
//!   too. The service answers "Can't create or delete an index when stream
//!   status is being updated" there, and refuses an LSI `Update` with
//!   `OnDemandThroughput` in that window with its stream sentence, which this
//!   server answers with the update text. Both are known differences.
//! - The order of [`refuse_by_table_state`] against the `WarmThroughput` value
//!   rules and against the vector online index limit is the engine's, not
//!   measured beside an LSI action. A CREATING table refused an LSI `Update`
//!   carrying `WarmThroughput` with "Table is being created".
//! - The service also answers the one online index limit first for two index
//!   actions in one request. This server does not apply that limit to two GSI
//!   actions (#1742), so such a request answers the text here when one of its
//!   actions names an LSI.
//!
//! On a PROVISIONED table, and beside some other members, the service applies
//! its own rule to an LSI `Update` first, and this server answers the update
//! text there. Those differences are listed where the change is described.
//!
//! A `Create` of a GSI named like an LSI answers "Attempting to create an
//! index which already exists" (measured the same day). The stores refuse
//! it with that text already, so this leaves it to them.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{TableDescription, TableStatus, UpdateTableInput};
use extenddb_storage::error::StorageError;

/// The text the service refuses a `Delete` of a local secondary index with.
pub fn delete_of_a_local_index(name: &str) -> String {
    format!("Cannot delete an index that is not a GlobalSecondaryIndex: {name}")
}

/// The text the service refuses an `Update` of a local secondary index with.
pub fn update_of_a_local_index(name: &str) -> String {
    format!("Cannot update an index that is not a GlobalSecondaryIndex: {name}")
}

/// The refusal for the first GSI `Delete` or `Update` of `input` that names a
/// local secondary index of `existing`, and whether any such element is a
/// `Delete`. The name is matched exactly, as the service does: a name that
/// differs in case is an index the table does not have.
fn first_local_action(
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Option<(String, bool)> {
    let is_local = |name: &str| {
        existing
            .local_secondary_indexes
            .iter()
            .flatten()
            .any(|l| l.index_name == name)
    };
    let updates = input.global_secondary_index_updates.iter().flatten();
    let deletes = updates
        .clone()
        .any(|u| u.delete.as_ref().is_some_and(|d| is_local(&d.index_name)));
    updates
        .filter_map(|u| {
            if let Some(delete) = u.delete.as_ref().filter(|d| is_local(&d.index_name)) {
                return Some(delete_of_a_local_index(&delete.index_name));
            }
            u.update
                .as_ref()
                .filter(|u| is_local(&u.index_name))
                .map(|u| update_of_a_local_index(&u.index_name))
        })
        .next()
        .map(|refusal| (refusal, deletes))
}

/// When `input` names a local secondary index of `existing`, the table as it
/// is before the request, refuse it for the table's state: a table that is
/// CREATING or DELETING with the engine's status refusal; for a `Delete`, the
/// one online index limit while a GSI is not ACTIVE, and the capacity window
/// refusal while the table is UPDATING. These run where the engine's own
/// status checks run, ahead of the `WarmThroughput` rules, so that no store is
/// reached; [`refuse_actions_on_local_indexes`] gives the text otherwise.
pub(crate) fn refuse_by_table_state(
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Result<(), DynamoDbError> {
    let Some((_, deletes)) = first_local_action(input, existing) else {
        return Ok(());
    };
    let table = &input.table_name;
    let status = match existing.table_status {
        TableStatus::Deleting => Some(StorageError::TableBeingDeleted(table.clone())),
        TableStatus::Creating if crate::create_table::is_being_created(existing) => {
            Some(StorageError::TableBeingCreated(table.clone()))
        }
        // A restore target: the engine's answer for it elsewhere, not
        // measured beside an LSI action.
        TableStatus::Creating => Some(StorageError::TableNotActive(table.clone())),
        TableStatus::Active | TableStatus::Updating => None,
    };
    if let Some(status) = status {
        return Err(crate::update_table::update_table_err_to_dynamo(
            status, table,
        ));
    }
    let building: Vec<String> = existing
        .global_secondary_indexes
        .iter()
        .flatten()
        .filter(|g| g.index_status != "ACTIVE")
        .map(|g| g.index_name.clone())
        .collect();
    let updates = input
        .global_secondary_index_updates
        .as_deref()
        .unwrap_or_default();
    if extenddb_storage::util::building_refuses(&building, updates) {
        return Err(DynamoDbError::LimitExceededException(
            extenddb_core::types::ONLINE_INDEX_LIMIT.to_owned(),
        ));
    }
    // Any UPDATING window: the engine cannot tell a capacity change's window
    // from a stream change's, and the text is the capacity one's.
    if deletes && existing.table_status == TableStatus::Updating {
        return Err(DynamoDbError::ResourceInUseException(format!(
            "Attempt to change a resource which is still in use: Can't create or delete \
             indexes while table IOPS are being updated. Table: {table}"
        )));
    }
    Ok(())
}

/// Refuse a GSI `Delete` or `Update` that names a local secondary index of
/// `existing`, so that no store removes or changes the LSI. The first such
/// element answers. A `TableClass` beside it answers its only-operation
/// sentence first. The caller reads the table for every request with a GSI
/// `Delete` or `Update`, and calls this after the `WarmThroughput` value
/// rules.
pub(crate) fn refuse_actions_on_local_indexes(
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Result<(), DynamoDbError> {
    let Some((refusal, _)) = first_local_action(input, existing) else {
        return Ok(());
    };
    if input.table_class.is_some() {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::validation::TABLE_CLASS_MUST_BE_ONLY_OPERATION.to_owned(),
        ));
    }
    Err(DynamoDbError::ValidationException(refusal))
}

#[cfg(test)]
#[path = "lsi_index_actions_tests.rs"]
mod tests;
