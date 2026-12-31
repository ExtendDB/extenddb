// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The stream of a deleted table. The service keeps it describable, listed
//! and readable after DeleteTable, `DISABLED` with every shard closed
//! (measured 2026-12-04). DeleteTable copies the table row's stream columns
//! to `deleted_table_streams` in the catalog transaction that removes the row,
//! and closes the shards in the data database once that transaction has
//! committed. The retention sweep removes the row once the window has passed,
//! and then the shards with the orphan sweep (`stream_engine.rs`).
//!
//! A close that fails, or that a stopped server never ran, leaves the stream
//! described `DISABLED` with open shards. Every control-plane pass closes
//! them: the pass at startup, the one a failed close wakes, and otherwise the
//! poller's idle pass, so the window lasts until the next pass, at most the
//! 60 s idle interval while the data database answers.

use extenddb_core::types::StreamRecord;
use extenddb_storage::error::StorageError;
use extenddb_storage::stream_lineage::{self, ShardRow, TableStreamRow, deleted_table_row};

use crate::PostgresEngine;
use crate::catalog_json::from_catalog_json;
use crate::stream_records_sql::{STREAM_RECORDS_AFTER, STREAM_RECORDS_FROM_START};

fn internal(e: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(e.to_string())
}

/// Copy the stream columns of table `table_id` to `deleted_table_streams`, in
/// the caller's catalog transaction before it deletes the table row. A table
/// that never had a stream keeps nothing.
pub(crate) async fn keep_deleted_table_stream(
    conn: &mut sqlx::PgConnection,
    table_id: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO deleted_table_streams \
           (table_id, account_id, table_name, stream_label, stream_specification, key_schema) \
         SELECT table_id, account_id, table_name, stream_label, stream_specification, key_schema \
         FROM tables WHERE table_id = $1 AND stream_label IS NOT NULL \
         ON CONFLICT (table_id) DO NOTHING",
    )
    .bind(table_id)
    .execute(conn)
    .await?;
    Ok(())
}

impl PostgresEngine {
    /// Close every open shard of the deleted table `table_id`, after the
    /// catalog transaction that removed its row has committed. A failure is
    /// logged and wakes the control plane, whose pass closes the shards
    /// (`close_open_deleted_table_shards`): the table is gone either way.
    pub(crate) async fn close_deleted_table_shards_or_log(&self, table_id: &str) {
        if let Err(e) = self.close_all_stream_shards(table_id).await {
            tracing::warn!(
                "closing the stream shards of deleted table {table_id} failed; the next \
                 control-plane pass closes them: {e}"
            );
            self.control_plane_notify.notify_one();
        }
    }

    /// The retention sweep's part: remove the deleted tables' rows older than
    /// the window, and close the shards a DeleteTable left open.
    pub(crate) async fn sweep_deleted_table_streams(
        &self,
        retention_hours: i64,
    ) -> Result<(), StorageError> {
        sqlx::query(
            "DELETE FROM deleted_table_streams \
             WHERE deleted_at < NOW() - make_interval(hours => $1::integer)",
        )
        .bind(retention_hours)
        .execute(&self.pool)
        .await
        .map_err(internal)?;
        self.close_open_deleted_table_shards().await
    }

    /// Close the open shards of every deleted table that kept a stream.
    pub(crate) async fn close_open_deleted_table_shards(&self) -> Result<(), StorageError> {
        let ids: Vec<String> = sqlx::query_scalar("SELECT table_id FROM deleted_table_streams")
            .fetch_all(&self.pool)
            .await
            .map_err(internal)?;
        if ids.is_empty() {
            return Ok(());
        }
        let open: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT table_id FROM stream_shards \
             WHERE table_id = ANY($1) AND ending_sequence_number IS NULL",
        )
        .bind(&ids)
        .fetch_all(&self.data_pool)
        .await
        .map_err(internal)?;
        // One table's failed close must not leave the others open.
        for table_id in &open {
            if let Err(e) = self.close_all_stream_shards(table_id).await {
                tracing::warn!(table_id, error = %e, "closing a deleted table's stream shards failed");
            }
        }
        Ok(())
    }

    /// The deleted tables of the account that had a stream, named
    /// `table_name` or all of them, with each one's stored key schema.
    pub(crate) async fn deleted_stream_rows(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> Result<Vec<(TableStreamRow, serde_json::Value)>, StorageError> {
        type Row = (
            String,
            String,
            String,
            Option<serde_json::Value>,
            serde_json::Value,
        );
        let rows: Vec<Row> = sqlx::query_as(
            "SELECT table_name, table_id, stream_label, stream_specification, key_schema \
             FROM deleted_table_streams \
             WHERE account_id = $1 AND ($2::text IS NULL OR table_name = $2)",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_all(&self.pool)
        .await
        .map_err(internal)?;
        rows.into_iter()
            .map(|(table_name, table_id, label, spec, key_schema)| {
                let spec: Option<extenddb_core::types::StreamSpecification> = spec
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(internal)?;
                Ok((
                    deleted_table_row(
                        table_name,
                        table_id,
                        label,
                        spec.and_then(|s| s.stream_view_type),
                    ),
                    key_schema,
                ))
            })
            .collect()
    }

    /// The rows a stream ARN's table name can name and their shard rows: the
    /// live table, and only when it does not have the stream `label`, the
    /// deleted tables of the name after it.
    pub(crate) async fn stream_candidates(
        &self,
        account_id: &str,
        table_name: &str,
        label: &str,
    ) -> Result<(Vec<(TableStreamRow, serde_json::Value)>, Vec<ShardRow>), StorageError> {
        let mut candidates: Vec<_> = self
            .stream_table_row(account_id, table_name)
            .await?
            .into_iter()
            .collect();
        let ids: Vec<String> = candidates.iter().map(|(t, _)| t.table_id.clone()).collect();
        let mut shards = self.stream_shard_rows(&ids).await?;
        if stream_lineage::table_with_stream(&candidates, &shards, label).is_some() {
            return Ok((candidates, shards));
        }
        let live = candidates.len();
        candidates.extend(
            self.deleted_stream_rows(account_id, Some(table_name))
                .await?,
        );
        stream_lineage::without_shadowed_deleted(&mut candidates, |(t, _)| t);
        let ids: Vec<String> = candidates[live..]
            .iter()
            .map(|(t, _)| t.table_id.clone())
            .collect();
        shards.extend(self.stream_shard_rows(&ids).await?);
        Ok((candidates, shards))
    }

    /// `GetRecords` on a stream of a deleted table: the shard must be one of
    /// the stream `label`'s shards, among the deleted tables named
    /// `table_name`.
    pub(crate) async fn deleted_stream_records(
        &self,
        account_id: &str,
        table_name: &str,
        label: &str,
        shard_id: &str,
        after: Option<&str>,
        limit: i64,
    ) -> Result<(Vec<StreamRecord>, Option<String>), StorageError> {
        let candidates = self
            .deleted_stream_rows(account_id, Some(table_name))
            .await?;
        let ids: Vec<String> = candidates.iter().map(|(t, _)| t.table_id.clone()).collect();
        let shards = self.stream_shard_rows(&ids).await?;
        let (table, _) = stream_lineage::table_with_stream(&candidates, &shards, label)
            .ok_or_else(extenddb_storage::util::stream_does_not_exist)?;
        stream_lineage::validate_shard(Some(table), label, &shards, shard_id)
            .map_err(|_| extenddb_storage::util::stream_does_not_exist())?;
        let table_id = table.table_id.as_str();
        let rows: Vec<(String, Option<serde_json::Value>)> = if let Some(after) = after {
            sqlx::query_as(STREAM_RECORDS_AFTER)
                .bind(shard_id)
                .bind(table_id)
                .bind(after)
                .bind(limit)
                .fetch_all(&self.data_pool)
                .await
        } else {
            sqlx::query_as(STREAM_RECORDS_FROM_START)
                .bind(shard_id)
                .bind(table_id)
                .bind(limit)
                .fetch_all(&self.data_pool)
                .await
        }
        .map_err(internal)?;
        let records: Vec<StreamRecord> = rows
            .into_iter()
            .filter_map(|(_, data)| data)
            .map(from_catalog_json)
            .collect::<Result<_, _>>()?;
        let last = records.last().map(|r| r.dynamodb.sequence_number.clone());
        Ok((records, last))
    }
}
