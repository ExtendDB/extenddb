// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `delete_table` implementation for `CassandraEngine`.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{DeleteTableInput, TableDescription};
use extenddb_storage::error::StorageError;

use crate::CassandraEngine;

/// Who is deleting a table, which decides what the delete refuses.
#[derive(Clone, Copy)]
pub(crate) enum DeleteTableCaller<'a> {
    /// DeleteTable: refuses a deletion-protected table and a restore target
    /// still being restored.
    Client,
    /// The restore copy or the reconciler removing a restore target. Deletes only the incarnation with this `table_id`, so a target
    /// that was already removed and whose name was reused is left alone.
    RestoreCleanup { table_id: &'a str },
}

/// The refusal for DeleteTable on a table being restored. Same text as the
/// MongoDB backend's.
pub(crate) fn table_being_restored(table_name: &str) -> StorageError {
    StorageError::IndexesInUse(format!(
        "Attempt to change a resource which is still in use: Table is being restored: {table_name}"
    ))
}

impl CassandraEngine {
    pub(crate) async fn delete_table_impl(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> Result<TableDescription, StorageError> {
        self.delete_table_as(account_id, input, DeleteTableCaller::Client)
            .await
    }

    pub(crate) async fn delete_table_as(
        &self,
        account_id: &str,
        input: DeleteTableInput,
        caller: DeleteTableCaller<'_>,
    ) -> Result<TableDescription, StorageError> {
        let catalog_keyspace = self.catalog_keyspace();

        // Fetch table metadata before deletion
        let table_query = format!(
            "SELECT * FROM {catalog_keyspace}.tables WHERE account_id = ? AND table_name = ?"
        );

        let table_result = self
            .session
            .run(
                Stmt::Read,
                &table_query,
                cdrs_tokio::query_values!(account_id, input.table_name.as_str()),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Query table: {e}")))?;

        let table_body = table_result
            .response_body()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let table_rows = table_body
            .into_rows()
            .ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;

        let table_row = table_rows
            .first()
            .ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;

        let table_id: Option<String> = table_row.get_by_name("table_id").ok().flatten();
        let Some(table_id) = table_id else {
            // A row with no `table_id` is no table: `drop_ttl_index` wrote it
            // for a deleted table before the fix for #912. Remove it, so that
            // the name can be created again.
            let delete_row_query = format!(
                "DELETE FROM {catalog_keyspace}.tables WHERE account_id = ? AND table_name = ? IF table_id = null"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &delete_row_query,
                cdrs_tokio::query_values!(account_id, input.table_name.as_str()),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Delete table: {e}")))?;
            return Err(StorageError::TableNotFound(input.table_name));
        };

        match caller {
            DeleteTableCaller::Client => {
                // A DELETING row belongs to the deletion already under way
                // (the removal of a restore target sets it on this backend). The
                // service refuses a second DeleteTable in that window as a
                // table still in use (measured 2026-10-24); checked before
                // deletion protection, as the SQL backends order it.
                let status: String =
                    crate::cassandra_util::get_column(table_row, "table_status", "delete_table")?;
                if status == "DELETING" {
                    return Err(StorageError::TableBeingDeleted(input.table_name.clone()));
                }

                // Inside the window of an UpdateTable change, ahead of
                // deletion protection (measured 2026-12-24).
                if let Some(change) = self.window_change(table_row).await? {
                    return Err(extenddb_storage::util::refuse_delete_in_window(
                        &input.table_name,
                        &change,
                    ));
                }
                // Check deletion protection
                let deletion_protection: bool = table_row
                    .get_r_by_name("deletion_protection_enabled")
                    .unwrap_or(false);

                if deletion_protection {
                    let table_arn: String = table_row
                        .get_r_by_name("table_arn")
                        .map_err(|e| StorageError::Internal(format!("Parse table_arn: {e}")))?;
                    return Err(StorageError::DeletionProtected(table_arn));
                }

                // A restore target is owned by its copy until the copy
                // activates it (or the reconciler removes it). Deleting it mid-copy
                // would race the copy's writes into dropped tables.
                let restoring_from: Option<String> = table_row
                    .get_by_name("restore_source_backup_arn")
                    .ok()
                    .flatten();
                if status == "CREATING" && restoring_from.is_some() {
                    return Err(table_being_restored(&input.table_name));
                }
            }
            DeleteTableCaller::RestoreCleanup { table_id: expected } => {
                if table_id != expected {
                    return Err(StorageError::TableNotFound(input.table_name.clone()));
                }
            }
        }

        // Fetch indexes for response
        let index_query = format!("SELECT * FROM {catalog_keyspace}.indexes WHERE table_id = ?");

        let index_result = self
            .session
            .run(
                Stmt::Read,
                &index_query,
                cdrs_tokio::query_values!(table_id.as_str()),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Query indexes: {e}")))?;

        let index_body = index_result
            .response_body()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let index_rows = index_body.into_rows().unwrap_or_default();

        // Build description for response (before deletion)
        let description =
            self.build_table_description_from_row(account_id, table_row, index_rows.clone())?;

        // Delete physical tables from the owning account keyspace. Catalog
        // metadata and user data intentionally live in different keyspaces.
        //
        // The base table is dropped *before* the TTL queue is cleared. Clearing
        // first would leave a still-live, still-TTL-enabled table whose items
        // have no expiration entries and nothing to rebuild them if the drop
        // below fails.
        let account_keyspace = self.account_keyspace(account_id);
        self.drop_data_table(&account_keyspace, &table_id)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        // After the drop, so a read that fails answers 500.
        self.clear_ttl_entries_for_table_id(account_id, &table_id)
            .await
            .map_err(crate::cassandra_util::written)?;

        // Delete index data tables
        for idx_row in &index_rows {
            let index_id: String = idx_row
                .get_r_by_name("index_id")
                .map_err(|e| StorageError::Internal(format!("Parse index_id: {e}")))?;
            self.drop_index_data_table(&account_keyspace, &index_id)
                .await
                .map_err(|e| StorageError::Internal(format!("Drop index table: {e}")))?;
        }

        // A request that holds the key info can reach any node, and a node
        // that still lists the tables serves it. Every live node drops them
        // before the catalog rows go, so none is served once this answers.
        if let Err(e) = crate::migrations::wait_for_agreement(
            &self.session,
            crate::migrations::AGREEMENT_TIMEOUT,
        )
        .await
        {
            tracing::warn!("DeleteTable {}: {e}", input.table_name);
        }

        // Delete catalog entries (indexes first due to FK)
        let delete_indexes_query =
            format!("DELETE FROM {catalog_keyspace}.indexes WHERE table_id = ?");
        self.session
            .run(
                Stmt::Write,
                &delete_indexes_query,
                cdrs_tokio::query_values!(table_id.as_str()),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Delete indexes: {e}")))?;

        // Delete tags for this table so they don't survive recreation under the same name.
        let delete_tags_query =
            format!("DELETE FROM {catalog_keyspace}.tags WHERE resource_arn = ?");
        self.session
            .run(
                Stmt::Write,
                &delete_tags_query,
                cdrs_tokio::query_values!(description.table_arn.as_str()),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Delete tags: {e}")))?;

        // Delete table catalog entry — LWT to avoid mixing plain/LWT writes on
        // a row created with IF NOT EXISTS. See ADR-0021.
        let delete_table_query = format!(
            "DELETE FROM {catalog_keyspace}.tables WHERE account_id = ? AND table_name = ? IF table_id = ?"
        );
        crate::cassandra_util::query_lwt(
            &self.session,
            &delete_table_query,
            cdrs_tokio::query_values!(account_id, input.table_name.as_str(), table_id.as_str()),
        )
        .await
        .map_err(|e| StorageError::Internal(format!("Delete table: {e}")))?;

        Ok(description)
    }
}
