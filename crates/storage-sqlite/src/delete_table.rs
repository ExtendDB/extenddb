// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `delete_table` implementation for `SqliteEngine`.
//!
//! With `control_plane_delay_seconds < 1` the table and its data tables are
//! dropped immediately; otherwise the table is marked DELETING with a scheduled
//! transition that the control-plane worker completes.

use extenddb_core::error::{ErrorMessageKey, error_message};
use extenddb_core::types::{DeleteTableInput, TableDescription, TableStatus};
use extenddb_storage::error::StorageError;

use crate::sqlite_util::format_timestamp;
use crate::store::SqliteEngine;
use crate::table_helpers::{INDEX_COLUMNS, IndexRow, TABLE_COLUMNS, TableRow};

impl SqliteEngine {
    pub(crate) async fn delete_table_impl(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;

        // A DELETING row is fetched too, so DeleteTable of a table that is
        // already being deleted is refused as the service refuses it, not
        // answered as a table that does not exist.
        let row: Option<TableRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TABLE_COLUMNS} FROM tables WHERE account_id = ? AND table_name = ? \
             AND table_status IN ('ACTIVE', 'CREATING', 'DELETING')"
        )))
        .bind(account_id)
        .bind(&input.table_name)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row = row.ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;
        if row.table_status == "DELETING" {
            // Already scheduled for removal by the control-plane worker:
            // nothing to change. The service's refusal and message (measured
            // 2026-11-30).
            return Err(deleting_refusal(&row.table_name));
        }
        if row.deletion_protection_enabled {
            return Err(StorageError::DeletionProtected(row.table_arn.clone()));
        }

        // A restore target (CREATING with no scheduled transition) is being
        // filled by RestoreTableFromBackup. The service refuses to delete a
        // table it is still creating, and deleting this one would make the
        // restore fail part-way; refuse until the restore finishes. An
        // abandoned target is removed by the restore sweep, not here.
        if row.table_status == "CREATING" {
            let restoring: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM tables WHERE table_id = ? \
                 AND table_status = 'CREATING' AND status_transition_at IS NULL)",
            )
            .bind(&row.table_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            if restoring {
                return Err(StorageError::IndexesInUse(format!(
                    "Attempt to change a resource which is still in use: Table is being \
                     restored: {}",
                    row.table_name
                )));
            }
        }

        let index_rows: Vec<IndexRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {INDEX_COLUMNS} FROM indexes WHERE table_id = ?"
        )))
        .bind(&row.table_id)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let delay_secs: f64 = sqlx::query_scalar::<_, String>(
            "SELECT value FROM settings WHERE key = 'control_plane_delay_seconds'",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS);

        let index_ids: Vec<String> = index_rows.iter().map(|r| r.index_id.clone()).collect();
        let table_id = row.table_id.clone();
        let table_arn = row.table_arn.clone();

        if delay_secs < 1.0 {
            let _writer = self.write_lock.lock().await;
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            // A vector index with `backfilling` set is an UpdateTable build in
            // flight (the with-table path never sets the column), and the
            // service refuses to delete the table underneath one; the refusal
            // clears when the index flips ACTIVE or its create is cancelled.
            // Checked INSIDE the immediate transaction rather than before it,
            // so a build whose catalog row commits while this call is waiting
            // on the write lock is still caught: the check and the cascade
            // delete are atomic against a concurrent UpdateTable.
            Self::refuse_if_index_build_in_flight(&mut tx, &row.table_id).await?;
            Self::refuse_if_deleting_or_gone(&mut tx, &row.table_id, &row.table_name).await?;
            sqlx::query("DELETE FROM tags WHERE resource_arn = ?")
                .bind(&table_arn)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            // CASCADE removes indexes, stream shards/records.
            sqlx::query("DELETE FROM tables WHERE table_id = ?")
                .bind(&table_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            for idx_id in &index_ids {
                Self::drop_index_data_table(&mut tx, idx_id).await?;
            }
            Self::drop_data_table(&mut tx, &table_id).await?;
            // Drop any still-pending GSI propagation rows for this table in the
            // same transaction that drops the tables, so the worker doesn't
            // waste a claim→deserialize→skip cycle on now-orphaned rows.
            sqlx::query("DELETE FROM gsi_pending WHERE table_id = ?")
                .bind(&table_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        } else {
            let transition = format_timestamp(
                time::OffsetDateTime::now_utc() + time::Duration::seconds_f64(delay_secs),
            );
            let _writer = self.write_lock.lock().await;
            let mut tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            // Same in-flight-build refusal as the immediate branch, and inside
            // the transaction that flips the table to DELETING for the same
            // reason: without it, a build committing between an earlier check
            // and this flip would have its table deleted underneath it.
            Self::refuse_if_index_build_in_flight(&mut tx, &row.table_id).await?;
            Self::refuse_if_deleting_or_gone(&mut tx, &row.table_id, &row.table_name).await?;
            sqlx::query(
                "UPDATE tables SET table_status = 'DELETING', status_transition_at = ? \
                 WHERE account_id = ? AND table_name = ?",
            )
            .bind(&transition)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            self.control_plane_notify.notify_one();
        }

        // The answer for a DELETING table lists no index (see
        // `TableDescription::prepare_for_response`), so the backfill set is
        // not read.
        let started = std::collections::HashSet::new();
        let desc = self.build_table_description_from_row(account_id, row, index_rows, &started)?;
        Ok(TableDescription {
            table_status: TableStatus::Deleting,
            ..desc
        })
    }

    /// Re-read the table's status under the write lock. The status read before
    /// the lock is stale once another DeleteTable has run in between, so
    /// without this every concurrent DeleteTable would pass the DELETING
    /// refusal and answer 200, where the service and PostgreSQL (`FOR UPDATE`)
    /// let exactly one through. A row another call already removed is gone, not
    /// in use. Must be called inside a `BEGIN IMMEDIATE` transaction.
    async fn refuse_if_deleting_or_gone(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        table_id: &str,
        table_name: &str,
    ) -> Result<(), StorageError> {
        let status: Option<String> =
            sqlx::query_scalar("SELECT table_status FROM tables WHERE table_id = ?")
                .bind(table_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        match status.as_deref() {
            None => Err(StorageError::TableNotFound(table_name.to_owned())),
            Some("DELETING") => Err(deleting_refusal(table_name)),
            Some(_) => Ok(()),
        }
    }

    /// Refuse the operation while any UpdateTable-created vector index build is
    /// in flight on the table (`backfilling IS NOT NULL`; the with-table path
    /// never sets the column). Must be called inside a `BEGIN IMMEDIATE`
    /// transaction so the answer is atomic with the caller's own writes.
    async fn refuse_if_index_build_in_flight(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        table_id: &str,
    ) -> Result<(), StorageError> {
        let in_flight: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM vector_indexes WHERE table_id = ? AND backfilling IS NOT NULL LIMIT 1",
        )
        .bind(table_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        if in_flight.is_some() {
            // The sentence AWS documents for this refusal, quoted in the vector
            // search tutorial's readiness callout and pinned by the ground-truth
            // runs of 2026-08-24 (us-east-1 and eu-west-2). Composed here rather
            // than in the engine map because the variant carries the whole
            // client-facing message: only the backend knows which in-use state
            // it refused for.
            return Err(StorageError::IndexesInUse(
                "Cannot delete table while indexes are being created, updated, or deleted."
                    .to_owned(),
            ));
        }
        Ok(())
    }
}

/// The service's refusal of DeleteTable on a DELETING table (measured
/// 2026-11-30).
fn deleting_refusal(table_name: &str) -> StorageError {
    StorageError::IndexesInUse(error_message(
        ErrorMessageKey::TableBeingDeleted,
        &[table_name],
    ))
}

#[cfg(test)]
mod tests {
    use extenddb_core::types::DeleteTableInput;
    use extenddb_storage::TableEngine;
    use serde_json::json;

    use crate::SqliteEngine;

    const ACCOUNT: &str = "000000000000";
    const CONCURRENT: usize = 10;

    /// An engine holding one ACTIVE table `t` and the given control-plane delay.
    async fn engine_with_table(delay: &str) -> SqliteEngine {
        let engine = SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
            .bind(ACCOUNT)
            .execute(&engine.pool)
            .await
            .expect("account");
        // Created ACTIVE at once; the delay under test is set afterwards.
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')",
        )
        .execute(&engine.pool)
        .await
        .expect("delay");
        let input = serde_json::from_value(json!({
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");
        engine
            .create_table_impl(ACCOUNT, input, false)
            .await
            .expect("create");
        sqlx::query("UPDATE settings SET value = ? WHERE key = 'control_plane_delay_seconds'")
            .bind(delay)
            .execute(&engine.pool)
            .await
            .expect("delay");
        engine
    }

    /// `CONCURRENT` DeleteTables on `t` at once; every one reads the table
    /// before the first takes the write lock.
    async fn delete_concurrently(
        engine: &SqliteEngine,
    ) -> Vec<Result<extenddb_core::types::TableDescription, extenddb_storage::error::StorageError>>
    {
        futures::future::join_all((0..CONCURRENT).map(|_| {
            engine.delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: "t".to_owned(),
                },
            )
        }))
        .await
    }

    /// With a control-plane delay the table goes to DELETING: exactly one
    /// concurrent DeleteTable succeeds and the rest are refused as in use,
    /// the split the service and PostgreSQL give.
    #[tokio::test]
    async fn concurrent_deletes_of_one_table_let_exactly_one_through() {
        let engine = engine_with_table("5").await;
        let results = delete_concurrently(&engine).await;
        let ok = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(ok, 1, "{} of {CONCURRENT} succeeded", ok);
        for r in results.iter().filter_map(|r| r.as_ref().err()) {
            assert!(
                matches!(r, extenddb_storage::error::StorageError::IndexesInUse(m)
                    if m.contains("Table is being deleted")),
                "{r:?}"
            );
        }
    }

    /// With no delay the first DeleteTable removes the table; the rest find
    /// it gone rather than answering 200 for a delete they did not perform.
    #[tokio::test]
    async fn concurrent_immediate_deletes_let_exactly_one_through() {
        let engine = engine_with_table("0").await;
        let results = delete_concurrently(&engine).await;
        let ok = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(ok, 1, "{} of {CONCURRENT} succeeded", ok);
        for r in results.iter().filter_map(|r| r.as_ref().err()) {
            assert!(
                matches!(r, extenddb_storage::error::StorageError::TableNotFound(_)),
                "{r:?}"
            );
        }
    }
}
