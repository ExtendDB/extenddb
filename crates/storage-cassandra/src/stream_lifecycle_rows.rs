// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The table rows and shard rows of the Cassandra stream lifecycle, read for
//! the shared rules in `extenddb_storage::stream_lineage` to group into
//! streams.

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::StreamSpecification;
use extenddb_storage::error::StorageError;
use extenddb_storage::stream_lineage::{ShardRow, TableStreamRow, deleted_table_row};

use super::internal;
use crate::CassandraEngine;
use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use crate::cassandra_util::query_rows;
use crate::stream_util::ZERO_SEQUENCE;

impl CassandraEngine {
    /// DeleteTable's part in the table's stream, before the table row goes:
    /// close the open shards and keep the stream's columns in
    /// `deleted_table_streams`, so the stream stays describable and readable.
    /// The row expires with the stream records' TTL. A table that never had
    /// a stream keeps nothing.
    pub(crate) async fn keep_deleted_table_stream(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
    ) -> Result<(), StorageError> {
        let Some((table, key_schema)) = self.stream_table_row(account_id, table_name).await? else {
            return Ok(());
        };
        let Some(label) = table.stream_label.as_deref() else {
            return Ok(());
        };
        if table.table_id != table_id {
            return Ok(());
        }
        let account_ks = self.account_keyspace(account_id);
        self.close_streams_before(&account_ks, table_id, label)
            .await?;
        self.close_stream_shards(&account_ks, table_id, label)
            .await?;
        let spec = table
            .stream_specification
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(internal)?;
        let catalog_ks = self.catalog_keyspace();
        let ttl = self.stream_retention_seconds;
        self.session
            .run(
                Stmt::Write,
                &format!(
                    "INSERT INTO {catalog_ks}.deleted_table_streams \
                     (account_id, table_name, table_id, stream_label, stream_specification, \
                      key_schema, deleted_at) VALUES (?, ?, ?, ?, ?, ?, ?) USING TTL {ttl}"
                ),
                cdrs_tokio::query_values!(
                    account_id,
                    table_name,
                    table_id,
                    label,
                    spec,
                    key_schema,
                    chrono::Utc::now().timestamp_millis()
                ),
            )
            .await
            .map_err(internal)?;
        Ok(())
    }

    /// The deleted tables of the account that had a stream, named
    /// `table_name` or all of them, with each one's key schema JSON.
    pub(crate) async fn deleted_stream_rows(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> Result<Vec<(TableStreamRow, String)>, StorageError> {
        let catalog_ks = self.catalog_keyspace();
        let columns = "table_name, table_id, stream_label, stream_specification, key_schema";
        let rows = match table_name {
            Some(name) => {
                query_rows::<StorageError>(
                    &self.session,
                    &format!(
                        "SELECT {columns} FROM {catalog_ks}.deleted_table_streams \
                         WHERE account_id = ? AND table_name = ?"
                    ),
                    cdrs_tokio::query_values!(account_id, name),
                    "deleted_stream_rows",
                )
                .await?
            }
            None => {
                query_rows::<StorageError>(
                    &self.session,
                    &format!(
                        "SELECT {columns} FROM {catalog_ks}.deleted_table_streams \
                         WHERE account_id = ?"
                    ),
                    cdrs_tokio::query_values!(account_id),
                    "deleted_stream_rows",
                )
                .await?
            }
        };
        rows.into_iter()
            .map(|r| {
                let spec: Option<String> = r.get_by_name("stream_specification").ok().flatten();
                let spec = spec
                    .as_deref()
                    .map(serde_json::from_str::<StreamSpecification>)
                    .transpose()
                    .map_err(internal)?;
                Ok((
                    deleted_table_row(
                        r.get_r_by_name("table_name").map_err(internal)?,
                        r.get_r_by_name("table_id").map_err(internal)?,
                        r.get_r_by_name("stream_label").map_err(internal)?,
                        spec.and_then(|s| s.stream_view_type),
                    ),
                    r.get_r_by_name("key_schema").map_err(internal)?,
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
    ) -> Result<(Vec<(TableStreamRow, String)>, Vec<ShardRow>), StorageError> {
        use extenddb_storage::stream_lineage::{table_with_stream, without_shadowed_deleted};
        let mut candidates: Vec<(TableStreamRow, String)> = self
            .stream_table_row(account_id, table_name)
            .await?
            .into_iter()
            .collect();
        let account_ks = self.account_keyspace(account_id);
        let mut shards = Vec::new();
        for (t, _) in &candidates {
            shards.extend(
                self.stream_shard_rows(&account_ks, Some(&t.table_id))
                    .await?,
            );
        }
        if table_with_stream(&candidates, &shards, label).is_some() {
            return Ok((candidates, shards));
        }
        let live = candidates.len();
        candidates.extend(
            self.deleted_stream_rows(account_id, Some(table_name))
                .await?,
        );
        without_shadowed_deleted(&mut candidates, |(t, _)| t);
        for (t, _) in &candidates[live..] {
            shards.extend(
                self.stream_shard_rows(&account_ks, Some(&t.table_id))
                    .await?,
            );
        }
        Ok((candidates, shards))
    }

    /// The table a shard id of a stream ARN's table name belongs to: the live
    /// table when the shard is its, else the deleted table with the shard's
    /// table id.
    pub(crate) async fn stream_table_for_shard(
        &self,
        account_id: &str,
        table_name: &str,
        shard_id: &str,
    ) -> Result<Option<TableStreamRow>, StorageError> {
        let shard_table = super::shard_table_id(shard_id);
        if let Some((table, _)) = self.stream_table_row(account_id, table_name).await?
            && shard_table == Some(table.table_id.as_str())
        {
            return Ok(Some(table));
        }
        let Some(shard_table) = shard_table else {
            return Ok(None);
        };
        Ok(self
            .deleted_stream_rows(account_id, Some(table_name))
            .await?
            .into_iter()
            .map(|(t, _)| t)
            .find(|t| t.table_id == shard_table))
    }

    fn table_stream_row(
        table_name: String,
        row: &cdrs_tokio::types::rows::Row,
    ) -> Result<TableStreamRow, StorageError> {
        let spec: Option<String> = row.get_by_name("stream_specification").ok().flatten();
        Ok(TableStreamRow {
            table_name,
            table_id: row.get_r_by_name("table_id").map_err(internal)?,
            table_status: row.get_r_by_name("table_status").map_err(internal)?,
            stream_label: row.get_by_name("stream_label").ok().flatten(),
            stream_specification: spec
                .as_deref()
                .map(serde_json::from_str::<StreamSpecification>)
                .transpose()
                .map_err(internal)?,
        })
    }

    /// The table's stream columns and its key schema JSON, by name.
    pub(crate) async fn stream_table_row(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<(TableStreamRow, String)>, StorageError> {
        let catalog_ks = self.catalog_keyspace();
        let row = query_rows::<StorageError>(
            &self.session,
            &format!(
                "SELECT table_id, table_status, stream_label, stream_specification, key_schema \
                 FROM {catalog_ks}.tables WHERE account_id = ? AND table_name = ?"
            ),
            cdrs_tokio::query_values!(account_id, table_name),
            "stream_table_row",
        )
        .await?
        .into_iter()
        .next();
        row.map(|r| {
            Ok((
                Self::table_stream_row(table_name.to_owned(), &r)?,
                r.get_r_by_name("key_schema").map_err(internal)?,
            ))
        })
        .transpose()
    }

    /// Every table of the account that has had a stream.
    pub(crate) async fn stream_table_rows(
        &self,
        account_id: &str,
    ) -> Result<Vec<TableStreamRow>, StorageError> {
        let catalog_ks = self.catalog_keyspace();
        let rows = query_rows::<StorageError>(
            &self.session,
            &format!(
                "SELECT table_name, table_id, table_status, stream_label, stream_specification \
                 FROM {catalog_ks}.tables WHERE account_id = ? ALLOW FILTERING"
            ),
            cdrs_tokio::query_values!(account_id),
            "stream_table_rows",
        )
        .await?;
        let mut tables = Vec::new();
        for r in rows {
            let label: Option<String> = r.get_by_name("stream_label").ok().flatten();
            if label.is_none() {
                continue;
            }
            let name: String = r.get_r_by_name("table_name").map_err(internal)?;
            tables.push(Self::table_stream_row(name, &r)?);
        }
        Ok(tables)
    }

    /// The shard rows of one table, or of every table in the account's
    /// keyspace when `table_id` is `None`.
    pub(crate) async fn stream_shard_rows(
        &self,
        account_ks: &str,
        table_id: Option<&str>,
    ) -> Result<Vec<ShardRow>, StorageError> {
        let columns = "table_id, shard_id, parent_shard_id, starting_sequence_number, \
                       ending_sequence_number";
        let rows = match table_id {
            Some(id) => {
                query_rows::<StorageError>(
                    &self.session,
                    &format!("SELECT {columns} FROM {account_ks}.stream_shards WHERE table_id = ?"),
                    cdrs_tokio::query_values!(id),
                    "stream_shard_rows",
                )
                .await?
            }
            None => {
                query_rows::<StorageError>(
                    &self.session,
                    &format!("SELECT {columns} FROM {account_ks}.stream_shards"),
                    cdrs_tokio::query::QueryValues::SimpleValues(Vec::new()),
                    "stream_shard_rows",
                )
                .await?
            }
        };
        rows.into_iter()
            .map(|r| {
                Ok(ShardRow {
                    table_id: r.get_r_by_name("table_id").map_err(internal)?,
                    shard_id: r.get_r_by_name("shard_id").map_err(internal)?,
                    parent_shard_id: r.get_by_name("parent_shard_id").ok().flatten(),
                    starting_sequence_number: r
                        .get_by_name("starting_sequence_number")
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| ZERO_SEQUENCE.to_owned()),
                    ending_sequence_number: r.get_by_name("ending_sequence_number").ok().flatten(),
                })
            })
            .collect()
    }
}
