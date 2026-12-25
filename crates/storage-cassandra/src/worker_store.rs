// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `WorkerStore` trait implementation and control plane transition processing.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use cdrs_tokio::types::IntoRustByName;
use futures::future::BoxFuture;

use extenddb_storage::WorkerStore;
use extenddb_storage::error::StorageError;

use crate::CassandraEngine;

impl WorkerStore for CassandraEngine {
    fn process_control_plane_transitions(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, StorageError>> {
        Box::pin(async move {
            // Delegate to the inherent method.
            Self::process_control_plane_transitions(self).await
        })
    }
}

impl CassandraEngine {
    /// Process pending control plane transitions (H-5).
    ///
    /// Tables in CREATING state whose `status_transition_at` has passed are
    /// moved to ACTIVE when their tables exist. A row that still lacks one of
    /// its tables past its bound moves to DELETING. Tables in DELETING state
    /// whose transition time has passed are removed (along with their indexes
    /// and tags).
    ///
    /// Called by the background poller in `cmd_serve`. Also called at startup
    /// to recover in-flight operations from a previous server instance.
    ///
    /// Returns a list of `(table_name, transition)` pairs describing what
    /// changed, so the caller can log meaningful state-change messages (D-4).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database is unreachable or a query fails.
    pub async fn process_control_plane_transitions(
        &self,
    ) -> Result<Vec<(String, &'static str)>, StorageError> {
        let mut transitions = Vec::new();
        let catalog_keyspace = self.catalog_keyspace();

        // CREATING → ACTIVE
        // Note: Cassandra requires ALLOW FILTERING for non-key columns in WHERE clause
        let query = format!(
            "SELECT account_id, table_name, table_id, toUnixTimestamp(created_at) AS created_ms \
             FROM {catalog_keyspace}.tables \
             WHERE table_status = 'CREATING' AND status_transition_at <= toTimestamp(now()) \
             ALLOW FILTERING"
        );

        let mut rows: Vec<cdrs_tokio::types::rows::Row> = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            "Failed to query CREATING tables",
        )
        .await?;

        // CreateTable waits for schema agreement before it makes its row
        // due. This wait covers a row whose CreateTable did not get
        // agreement, and a row whose server stopped before it made the row
        // due (#1606). While the live nodes disagree, this round moves no
        // CREATING table; the DELETING removals below still run.
        if !rows.is_empty()
            && let Err(e) = crate::test_hooks::control_plane_agreement(
                &self.keyspace_prefix,
                crate::migrations::wait_for_agreement(
                    &self.session,
                    crate::migrations::AGREEMENT_TIMEOUT,
                ),
            )
            .await
        {
            tracing::warn!("Control plane: no CREATING table moves in this round: {e}");
            rows.clear();
        }

        for row in rows {
            let account_id: String = row
                .get_r_by_name("account_id")
                .map_err(|e| StorageError::Internal(format!("Failed to parse account_id: {e}")))?;
            let table_name: String = row
                .get_r_by_name("table_name")
                .map_err(|e| StorageError::Internal(format!("Failed to parse table_name: {e}")))?;
            let table_id: String = row
                .get_r_by_name("table_id")
                .map_err(|e| StorageError::Internal(format!("Failed to parse table_id: {e}")))?;

            let created_ms: Option<i64> = row.get_by_name("created_ms").ok().flatten();
            let age = created_ms.map(|created_ms| {
                std::time::Duration::from_millis(
                    u64::try_from(chrono::Utc::now().timestamp_millis() - created_ms).unwrap_or(0),
                )
            });

            // A row without all its tables (#650) goes to DELETING, and the
            // pass below removes it, once it is UNLOCKED_DDL_TIMEOUT old per
            // CREATE TABLE of its CreateTable plus one, as it may run that long.
            // A row whose created_at cannot be read has no age and stays CREATING.
            let (created, indexes) = self.tables_created(&account_id, &table_id).await?;
            let bound = crate::migrations::UNLOCKED_DDL_TIMEOUT
                .saturating_mul(u32::try_from(indexes + 2).unwrap_or(u32::MAX));
            let (set, transition) = if created {
                (ACTIVATE, "CREATING → active")
            } else if age.is_none_or(|age| age < bound) {
                continue;
            } else {
                (
                    "table_status = 'DELETING', status_transition_at = toTimestamp(now())",
                    "CREATING → deleting (tables not created)",
                )
            };
            if self
                .update_creating_row(&account_id, &table_name, &table_id, set, Vec::new())
                .await?
            {
                transitions.push((table_name, transition));
            }
        }

        // DELETING → remove row (with tags and data table cleanup)
        let query = format!(
            "SELECT account_id, table_name, table_arn, table_id FROM {catalog_keyspace}.tables \
             WHERE table_status = 'DELETING' AND status_transition_at <= toTimestamp(now()) \
             ALLOW FILTERING"
        );

        let rows: Vec<cdrs_tokio::types::rows::Row> = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
            "Failed to query DELETING tables",
        )
        .await?;

        for row in rows {
            let account_id: String = row
                .get_r_by_name("account_id")
                .map_err(|e| StorageError::Internal(format!("Failed to parse account_id: {e}")))?;
            let table_name: String = row
                .get_r_by_name("table_name")
                .map_err(|e| StorageError::Internal(format!("Failed to parse table_name: {e}")))?;
            let table_arn: String = row
                .get_r_by_name("table_arn")
                .map_err(|e| StorageError::Internal(format!("Failed to parse table_arn: {e}")))?;
            let table_id: String = row
                .get_r_by_name("table_id")
                .map_err(|e| StorageError::Internal(format!("Failed to parse table_id: {e}")))?;

            // Delete tags
            let tag_delete = format!("DELETE FROM {catalog_keyspace}.tags WHERE resource_arn = ?");
            self.session
                .run(
                    Stmt::Write,
                    &tag_delete,
                    cdrs_tokio::query_values!(table_arn.as_str()),
                )
                .await
                .map_err(|e| StorageError::Internal(format!("Failed to delete tags: {e}")))?;

            // Delete indexes (catalog + data tables)
            let account_keyspace = self.account_keyspace(&account_id);
            self.clear_ttl_entries_for_table_id(&account_id, &table_id)
                .await?;
            crate::data::index::delete_indexes_for_table(
                &self.session_arc(),
                &catalog_keyspace,
                &account_keyspace,
                &table_id,
                self,
            )
            .await?;

            // Delete table row — LWT to avoid mixing plain/LWT writes on a row
            // created with IF NOT EXISTS. See ADR-0021.
            let table_delete = format!(
                "DELETE FROM {catalog_keyspace}.tables WHERE account_id = ? AND table_name = ? IF EXISTS"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &table_delete,
                cdrs_tokio::query_values!(account_id.as_str(), table_name.as_str()),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Failed to delete table: {e}")))?;

            // Drop base table in account keyspace
            self.drop_data_table(&account_keyspace, &table_id).await?;

            transitions.push((table_name, "DELETING → deleted"));
        }

        Ok(transitions)
    }

    /// Write `set`, with `values` bound to its placeholders, to the row of
    /// the CREATING table `table_name` of `account_id` whose id is
    /// `table_id`. An LWT, so plain and LWT writes do not mix on a row
    /// created with IF NOT EXISTS (ADR-0021). Returns whether it applied: it
    /// does not when the row is no longer CREATING, is gone, or belongs to
    /// another table of that name.
    pub(crate) async fn update_creating_row(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        set: &str,
        mut values: Vec<cdrs_tokio::types::value::Value>,
    ) -> Result<bool, StorageError> {
        if crate::test_hooks::creating_row_write_failed(account_id) {
            return Err(StorageError::Internal(format!(
                "test hook: the write to table {table_name} failed"
            )));
        }
        let update = format!(
            "UPDATE {}.tables SET {set} WHERE account_id = ? AND table_name = ? \
             IF table_status = 'CREATING' AND table_id = ?",
            self.catalog_keyspace()
        );
        values
            .extend([account_id, table_name, table_id].map(cdrs_tokio::types::value::Value::from));
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &update,
            cdrs_tokio::query::QueryValues::SimpleValues(values),
        )
        .await
        .map_err(|e| StorageError::Internal(format!("Failed to update table {table_name}: {e}")))?;
        crate::cassandra_util::lwt_applied(&result)
    }
}

/// The `SET` clause of [`CassandraEngine::update_creating_row`] that moves
/// a table to ACTIVE. Its caller has created the table's data and index
/// tables, or read that they exist, and has waited for schema agreement
/// (#1606). CreateTable creates them before its wait, so every live node
/// has them. The control-plane round reads them after its wait, so an
/// index table whose DDL completes between the two can still be missing
/// on a live node (#1755).
pub(crate) const ACTIVATE: &str = "table_status = 'ACTIVE', status_transition_at = null";
