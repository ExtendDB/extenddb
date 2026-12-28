// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DDL helpers for creating and dropping per-DynamoDB-table data tables in Cassandra.

use crate::cassandra_util::PolicySession as _;
use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{
    AttributeDefinition, IndexInfo, IndexType, KeySchemaElement, ScalarAttributeType,
    StreamSpecification, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{sk_column, sk_column_n};

use crate::CassandraEngine;
use crate::cassandra_util::batch;

/// CQL table name for a DynamoDB table in an account keyspace.
pub(crate) fn data_table_name(table_id: &str) -> String {
    format!("items_{}", table_id.replace('-', "_"))
}

/// CQL table name for a GSI/LSI data table.
#[must_use]
pub fn index_table_name(index_id: &str) -> String {
    format!("index_{}", index_id.replace('-', "_"))
}

/// Look up all RANGE key attribute definitions from the key schema (preserving order).
pub(crate) fn all_sort_key_info<'a>(
    key_schema: &'a [KeySchemaElement],
    attr_defs: &'a [AttributeDefinition],
) -> Vec<(&'a str, ScalarAttributeType)> {
    key_schema
        .iter()
        .filter(|ks| ks.key_type == extenddb_core::types::KeyType::Range)
        .filter_map(|ks| {
            attr_defs
                .iter()
                .find(|ad| ad.attribute_name == ks.attribute_name)
                .map(|ad| (ks.attribute_name.as_str(), ad.attribute_type))
        })
        .collect()
}

impl CassandraEngine {
    /// Fetch lightweight table metadata required for data operations.
    ///
    /// Returns `TableKeyInfo` containing key schema, attribute definitions,
    /// table ID, and stream specification. Used by all `DataEngine` operations.
    ///
    /// # Errors
    ///
    /// Returns `StorageError::TableNotFound` if the table doesn't exist.
    /// Returns `StorageError::TableNotActive` if the table status is not ACTIVE.
    pub(crate) async fn fetch_table_key_info(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableKeyInfo, StorageError> {
        let catalog_keyspace = format!("{}_catalog", self.keyspace_prefix);

        let query = format!(
            "SELECT key_schema, attribute_definitions, table_status, table_id, stream_specification, \
             created_at \
             FROM {catalog_keyspace}.tables WHERE account_id = ? AND table_name = ?"
        );
        let values = cdrs_tokio::query_values!(account_id, table_name);
        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            values,
            "fetch_table_key_info",
        )
        .await?;

        let row = rows
            .into_iter()
            .next()
            .ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;

        let ks_text: String = row
            .get_r_by_name("key_schema")
            .map_err(|e| StorageError::Internal(format!("Parse key_schema: {e}")))?;
        let ad_text: String = row
            .get_r_by_name("attribute_definitions")
            .map_err(|e| StorageError::Internal(format!("Parse attribute_definitions: {e}")))?;
        let status: String = row
            .get_r_by_name("table_status")
            .map_err(|e| StorageError::Internal(format!("Parse table_status: {e}")))?;
        let table_id: String = row
            .get_r_by_name("table_id")
            .map_err(|e| StorageError::Internal(format!("Parse table_id: {e}")))?;
        let stream_spec_text: Option<String> =
            row.get_by_name("stream_specification").ok().flatten();
        let created_at: i64 = row
            .get_r_by_name("created_at")
            .map_err(|e| StorageError::Internal(format!("Parse created_at: {e}")))?;

        if status == "CREATING" || status == "DELETING" {
            return Err(StorageError::TableNotFound(table_name.to_owned()));
        }
        if status != "ACTIVE" {
            return Err(StorageError::TableNotActive(table_name.to_owned()));
        }

        let key_schema: Vec<KeySchemaElement> =
            serde_json::from_str(&ks_text).map_err(|e| StorageError::Internal(e.to_string()))?;
        let attribute_definitions: Vec<AttributeDefinition> =
            serde_json::from_str(&ad_text).map_err(|e| StorageError::Internal(e.to_string()))?;

        let stream_specification: Option<StreamSpecification> = stream_spec_text
            .as_ref()
            .map(|s| serde_json::from_str(s))
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Fetch all secondary indexes and split into GSI/LSI.
        let all_indexes = crate::data::index::fetch_indexes_for_table(
            &table_id,
            &self.session_arc(),
            &catalog_keyspace,
        )
        .await
        .unwrap_or_default();

        let mut global_secondary_indexes: Vec<IndexInfo> = Vec::new();
        let mut local_secondary_indexes: Vec<IndexInfo> = Vec::new();
        for meta in all_indexes {
            let index_type = match meta.index_type.as_str() {
                "GSI" => IndexType::Gsi,
                "LSI" => IndexType::Lsi,
                other => {
                    tracing::warn!("fetch_table_key_info: unknown index type '{other}', skipping");
                    continue;
                }
            };
            let info = IndexInfo {
                index_name: meta.index_name,
                index_id: meta.index_id,
                index_type,
                key_schema: meta.key_schema,
                projection: meta.projection,
            };
            match info.index_type {
                IndexType::Gsi => global_secondary_indexes.push(info),
                IndexType::Lsi => local_secondary_indexes.push(info),
                IndexType::Vector => {} // Vector indexes not yet supported in Cassandra backend
            }
        }
        let has_lsi = !local_secondary_indexes.is_empty();

        Ok(TableKeyInfo {
            table_name: table_name.to_owned(),
            account_id: account_id.to_owned(),
            table_id,
            key_schema: key_schema.clone(),
            base_key_schema: key_schema,
            attribute_definitions,
            has_lsi,
            global_secondary_indexes,
            local_secondary_indexes,
            stream_specification,
            vector_indexes: Vec::new(),
            creation_date_time: crate::cassandra_util::millis_to_seconds_f64(created_at),
        })
    }

    /// Create the per-DynamoDB-table data table in Cassandra.
    ///
    /// Called after catalog metadata is inserted. The DDL is dynamically
    /// generated based on the key schema.
    pub(crate) async fn create_data_table(
        &self,
        account_keyspace: &str,
        table_id: &str,
        key_schema: &[KeySchemaElement],
        attr_defs: &[AttributeDefinition],
    ) -> Result<(), StorageError> {
        let ddb_table = data_table_name(table_id);
        let sk_infos = all_sort_key_info(key_schema, attr_defs);

        let ddl = if sk_infos.is_empty() {
            // Hash-only table (no clustering columns)
            // partition_max_delete_timestamp is a regular column (not STATIC) since there's only one row per partition
            format!(
                "CREATE TABLE {account_keyspace}.{ddb_table} (\
                    pk text PRIMARY KEY, \
                    partition_max_delete_timestamp bigint, \
                    item_data text, \
                    version bigint, \
                    prepared_txn_id uuid, \
                    prepared_txn_timestamp bigint, \
                    last_committed_txn_timestamp bigint, \
                    created_to_prepare boolean\
                )"
            )
        } else if sk_infos.len() == 1 {
            // Single sort key - use typed columns
            let sk_col = sk_column(sk_infos[0].1);
            format!(
                "CREATE TABLE {account_keyspace}.{ddb_table} (\
                    pk text, \
                    partition_max_delete_timestamp bigint STATIC, \
                    sk_s text, \
                    sk_n decimal, \
                    sk_b blob, \
                    item_data text, \
                    version bigint, \
                    prepared_txn_id uuid, \
                    prepared_txn_timestamp bigint, \
                    last_committed_txn_timestamp bigint, \
                    created_to_prepare boolean, \
                    PRIMARY KEY (pk, {sk_col})\
                )"
            )
        } else {
            // Multi-part RANGE key
            let mut col_defs = vec!["pk text".to_owned()];
            let mut pk_cols = vec!["pk".to_owned()];

            for (i, &(_, sk_type)) in sk_infos.iter().enumerate() {
                let col = sk_column_n(i, sk_type);
                // Add all three type columns for this SK position
                if i == 0 {
                    col_defs.push("sk_s text".to_owned());
                    col_defs.push("sk_n decimal".to_owned());
                    col_defs.push("sk_b blob".to_owned());
                } else {
                    let n = i + 1;
                    col_defs.push(format!("sk{n}_s text"));
                    col_defs.push(format!("sk{n}_n decimal"));
                    col_defs.push(format!("sk{n}_b blob"));
                }
                pk_cols.push(col);
            }
            col_defs.push("partition_max_delete_timestamp bigint STATIC".to_owned());
            col_defs.push("item_data text".to_owned());
            col_defs.push("version bigint".to_owned());
            col_defs.push("prepared_txn_id uuid".to_owned());
            col_defs.push("prepared_txn_timestamp bigint".to_owned());
            col_defs.push("last_committed_txn_timestamp bigint".to_owned());
            col_defs.push("created_to_prepare boolean".to_owned());

            format!(
                "CREATE TABLE {}.{} ({}, PRIMARY KEY ({}))",
                account_keyspace,
                ddb_table,
                col_defs.join(", "),
                pk_cols.join(", ")
            )
        };

        crate::cassandra_util::ddl::<StorageError>(
            &self.session,
            &ddl,
            "Failed to create data table",
        )
        .await?;

        Ok(())
    }

    /// Drop the per-DynamoDB-table data table.
    pub(crate) async fn drop_data_table(
        &self,
        account_keyspace: &str,
        table_id: &str,
    ) -> Result<(), StorageError> {
        let ddb_table = data_table_name(table_id);
        let ddl = format!("DROP TABLE IF EXISTS {account_keyspace}.{ddb_table}");

        crate::cassandra_util::ddl::<StorageError>(
            &self.session,
            &ddl,
            "Failed to drop data table",
        )
        .await?;

        Ok(())
    }

    /// Drop a GSI/LSI data table.
    pub async fn drop_index_data_table(
        &self,
        account_keyspace: &str,
        index_id: &str,
    ) -> Result<(), StorageError> {
        let idx_table = index_table_name(index_id);
        let ddl = format!("DROP TABLE IF EXISTS {account_keyspace}.{idx_table}");

        crate::cassandra_util::ddl::<StorageError>(
            &self.session,
            &ddl,
            "Failed to drop index data table",
        )
        .await?;

        Ok(())
    }

    /// Create a GSI/LSI data table in Cassandra.
    ///
    /// GSI tables use (`pk`, `sk_*`, `base_pk`, `base_sk_*`) structure where:
    /// - `pk` is the partition key (index PK)
    /// - `sk_*` are clustering keys for ordering (index SK)
    /// - `base_pk`, `base_sk`_* are clustering keys for uniqueness
    ///
    /// This differs from PostgreSQL where base keys come before index SK
    /// in the PRIMARY KEY constraint. Cassandra needs index SK as clustering
    /// keys to enable efficient range queries.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_index_data_table(
        &self,
        account_keyspace: &str,
        index_id: &str,
        index_key_schema: &[KeySchemaElement],
        attr_defs: &[AttributeDefinition],
        base_key_schema: &[KeySchemaElement],
        base_attr_defs: &[AttributeDefinition],
    ) -> Result<(), StorageError> {
        let idx_table = index_table_name(index_id);

        // Determine base table sort key columns for uniqueness
        let base_sks = all_sort_key_info(base_key_schema, base_attr_defs);
        // Determine index sort keys
        let idx_sks = all_sort_key_info(index_key_schema, attr_defs);

        // Build column definitions
        let mut col_defs = vec!["pk text".to_owned()];

        // Index SK columns
        for (i, &(_, _)) in idx_sks.iter().enumerate() {
            if i == 0 {
                col_defs.push("sk_s text".to_owned());
                col_defs.push("sk_n decimal".to_owned());
                col_defs.push("sk_b blob".to_owned());
            } else {
                let n = i + 1;
                col_defs.push(format!("sk{n}_s text"));
                col_defs.push(format!("sk{n}_n decimal"));
                col_defs.push(format!("sk{n}_b blob"));
            }
        }

        // Base table key columns for uniqueness
        col_defs.push("base_pk text".to_owned());
        for (i, &(_, _)) in base_sks.iter().enumerate() {
            if i == 0 {
                col_defs.push("base_sk_s text".to_owned());
                col_defs.push("base_sk_n decimal".to_owned());
                col_defs.push("base_sk_b blob".to_owned());
            } else {
                let n = i + 1;
                col_defs.push(format!("base_sk{n}_s text"));
                col_defs.push(format!("base_sk{n}_n decimal"));
                col_defs.push(format!("base_sk{n}_b blob"));
            }
        }

        col_defs.push("item_data text".to_owned());

        // Build PRIMARY KEY: ((pk), sk_*, base_pk, base_sk_*)
        // Partition key is (pk), clustering keys are index SK + base keys
        let mut clustering_cols = Vec::new();

        // Add index sort keys as clustering keys (for ordering)
        for (i, &(_, sk_type)) in idx_sks.iter().enumerate() {
            clustering_cols.push(sk_column_n(i, sk_type));
        }

        // Add base keys as clustering keys (for uniqueness)
        clustering_cols.push("base_pk".to_owned());
        for (i, &(_, sk_type)) in base_sks.iter().enumerate() {
            let col = if i == 0 {
                format!("base_{}", sk_column(sk_type))
            } else {
                format!("base_{}", sk_column_n(i, sk_type))
            };
            clustering_cols.push(col);
        }

        let primary_key = if clustering_cols.is_empty() {
            // Hash-only index with no base keys - just partition key
            "((pk))".to_owned()
        } else {
            // Partition key + clustering keys
            format!("((pk), {})", clustering_cols.join(", "))
        };

        let ddl = format!(
            "CREATE TABLE {}.{} ({}, PRIMARY KEY {})",
            account_keyspace,
            idx_table,
            col_defs.join(", "),
            primary_key
        );

        crate::cassandra_util::ddl::<StorageError>(
            &self.session,
            &ddl,
            "Failed to create index table",
        )
        .await?;

        Ok(())
    }
}

/// Backfill a newly created GSI data table from the base table.
///
/// Free function so the spawned backfill task can call it with only an
/// `Arc<CassandraSession>` rather than requiring the whole engine.
///
/// Scans the base table in token order in batches, projecting and inserting
/// each qualifying item into the index table. Updates `backfill_heartbeat`
/// after each batch so a recovery worker can distinguish a live (slow) build
/// from a crashed one. Called while a propagation hold is active, so workers
/// will not apply queued writes to this index until the hold is released.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn backfill_gsi(
    session: &std::sync::Arc<crate::engine::CassandraSession>,
    account_keyspace: &str,
    catalog_keyspace: &str,
    table_id: &str,
    index_id: &str,
    index_name: &str,
    index_key_schema: &[extenddb_core::types::KeySchemaElement],
    attr_defs: &[extenddb_core::types::AttributeDefinition],
    base_key_schema: &[extenddb_core::types::KeySchemaElement],
    base_attr_defs: &[extenddb_core::types::AttributeDefinition],
    projection: &extenddb_core::types::Projection,
) -> Result<(), StorageError> {
    use crate::data::index::{insert_index_row_multi, item_has_index_keys, project_item_for_index};
    use cdrs_tokio::error::Error as CdrsError;
    use cdrs_tokio::frame::message_error::ErrorType;
    use cdrs_tokio::types::IntoRustByName as _;

    const PAGE_SIZE: i64 = 500;

    let base_table = data_table_name(table_id);
    let idx_table = index_table_name(index_id);
    let idx_sks = all_sort_key_info(index_key_schema, attr_defs);
    let base_sks = all_sort_key_info(base_key_schema, base_attr_defs);
    let base_sk_type = base_sks.first().map(|(_, sk_type)| *sk_type);

    // Token-based full-table scan matching the pattern used by scan_impl.
    // First page: no lower bound. Subsequent pages: token(pk) > last_token.
    // A page that ends inside a partition is followed by the rest of that
    // partition, after the last row's sort key, before the cursor moves on:
    // rows that hold no item count toward the page, and a partition can
    // hold more rows than a page. A row PREPARE planted is not indexed; its
    // commit writes the index rows.
    let select = format!(
        "SELECT pk, item_data, version, {}{} FROM {account_keyspace}.{base_table}",
        super::rows::PLANTED_COLUMNS,
        base_sk_type
            .map(|sk_type| format!(", {}", sk_column(sk_type)))
            .unwrap_or_default()
    );
    let first_page_query = format!("{select} LIMIT {PAGE_SIZE} ALLOW FILTERING");
    let next_page_query = format!("{select} WHERE token(pk) > ? LIMIT {PAGE_SIZE} ALLOW FILTERING");
    let partition_page_query = base_sk_type.map(|sk_type| {
        let col = sk_column(sk_type);
        format!("{select} WHERE pk = ? AND {col} > ? LIMIT {PAGE_SIZE}")
    });

    let mut last_token: Option<i64> = None;
    // The partition key and the sort key to read on after, inside a partition.
    let mut in_partition: Option<(String, cdrs_tokio::types::value::Value)> = None;

    loop {
        let rows = if let (Some((pk, after)), Some(query)) = (&in_partition, &partition_page_query)
        {
            let values = vec![pk.as_str().into(), after.clone()];
            match super::rows::rows_of(session, query, values, "backfill_gsi").await {
                Ok(rows) => rows,
                // Cassandra refuses a read that passes more deleted rows than
                // its `tombstone_failure_threshold` (#1642). The backfill then
                // takes the read as the end of the partition, and the items
                // in the rest of it are not indexed. Under protocol V4 the
                // error carries no reason code. Cassandra 4.1 names each
                // replica's reason in the message
                // (`READ_TOO_MANY_TOMBSTONES from <replica>`).
                Err((context, CdrsError::Server { body, .. }))
                    if matches!(body.ty, ErrorType::ReadFailure(_))
                        && body.message.contains("READ_TOO_MANY_TOMBSTONES") =>
                {
                    tracing::warn!(
                        "{context}: index {index_name} of table {account_keyspace}.{base_table}: \
                         Cassandra refused the read of the rest of a partition ({}); the items \
                         in the rest of it are not indexed",
                        body.message
                    );
                    Vec::new()
                }
                Err((context, error)) => return Err(super::rows::read_failed(context, &error)),
            }
        } else if let Some(tok) = last_token {
            crate::cassandra_util::query_rows::<StorageError>(
                session,
                &next_page_query,
                cdrs_tokio::query_values!(tok),
                "backfill_gsi",
            )
            .await?
        } else {
            crate::cassandra_util::query_rows::<StorageError>(
                session,
                &first_page_query,
                cdrs_tokio::query_values!(),
                "backfill_gsi",
            )
            .await?
        };

        if rows.is_empty() && in_partition.is_none() {
            break;
        }

        let mut batch = batch();
        let mut batch_has_rows = false;

        for row in &rows {
            if super::rows::planted_by_prepare(row)? {
                continue;
            }
            // A row without `item_data` holds no item: the static-only row of
            // an emptied partition, the row a TTL claim on an absent key
            // writes, or the row a prepare leaves on an item deleted after
            // its transaction read it.
            let Some(item) = super::rows::row_item(row, "backfill_gsi")? else {
                continue;
            };

            if !item_has_index_keys(&item, index_key_schema) {
                continue;
            }

            let projected =
                project_item_for_index(&item, index_key_schema, base_key_schema, projection);

            // A row this scheme versioned gets the stamp its own writes give
            // its index rows: its version (`data::version`). A delete then
            // removes the backfilled row with its version + 1 tombstone, and a
            // write that commits a later version while the backfill runs wins
            // over it in either arrival order. A row with a null or counter
            // version keeps coordinator time, as its delete takes the clock.
            let version: Option<i64> = row.get_by_name("version").ok().flatten();
            let stamp = version.filter(|v| *v >= super::version::CLOCK_VERSION_FLOOR);

            insert_index_row_multi(
                &mut batch,
                account_keyspace,
                &idx_table,
                &item,
                &projected,
                index_key_schema,
                base_key_schema,
                &idx_sks,
                &base_sks,
                stamp,
            )?;
            batch_has_rows = true;
        }

        if batch_has_rows {
            session
                .run_batch(
                    batch
                        .build()
                        .map_err(|e| StorageError::Internal(e.to_string()))?,
                )
                .await
                .map_err(|e| StorageError::Internal(format!("backfill_gsi batch: {e}")))?;
        }

        // Update heartbeat after each page so a recovery worker can
        // distinguish a live (slow) backfill from a crashed one. The build
        // stops once its index row is gone. A heartbeat that failed leaves
        // the decision to the next page's heartbeat or to the conditional
        // switch to ACTIVE.
        match write_backfill_heartbeat(session, catalog_keyspace, table_id, index_name).await {
            Ok(false) => return Err(StorageError::IndexNotFound(index_name.to_owned())),
            Ok(true) => {}
            Err(e) => {
                tracing::warn!("backfill_gsi: failed to update heartbeat for {index_name}: {e}");
            }
        }

        // Advance the cursor. A full page whose last row has a sort key goes
        // on inside that row's partition. Otherwise the token cursor moves
        // past the last row's partition, or the scan ends after a short page.
        #[allow(clippy::cast_possible_truncation)]
        let full = rows.len() as i64 >= PAGE_SIZE;
        if full
            && let (Some(sk_type), Some(last_row)) = (base_sk_type, rows.last())
            && let Some(after) = super::rows::row_sort_key(last_row, sk_type)?
        {
            let pk: String = crate::cassandra_util::get_column(last_row, "pk", "backfill_gsi")?;
            in_partition = Some((pk, after));
            continue;
        }
        let pk = match in_partition.take() {
            Some((pk, _)) => pk,
            None if !full => break,
            None => match rows.last() {
                Some(last_row) => {
                    crate::cassandra_util::get_column(last_row, "pk", "backfill_gsi")?
                }
                None => break,
            },
        };

        // Get the token of the partition to use as the next page cursor. The
        // partitioner is evaluated on the key text, as `scan_key_in_segment_impl`
        // does: a read of the partition (`SELECT token(pk) ... WHERE pk = ?`)
        // scans every row of it, deleted rows included, and fails past
        // `tombstone_failure_threshold` (issue #1496). `token(?)` reads the one
        // row of `system.local` and no row of the data table, so it also gives
        // the token of a partition deleted after the backfill read the page.
        crate::test_hooks::before_backfill_token(table_id).await;
        let tok_rows = crate::cassandra_util::system_read::<StorageError>(
            session,
            "SELECT token(?) AS tok FROM system.local",
            cdrs_tokio::query_values!(pk.as_str()),
            "backfill_gsi_token",
        )
        .await?;
        if let Some(tok_row) = tok_rows.first() {
            let tok: i64 = crate::cassandra_util::get_column(tok_row, "tok", "backfill_gsi_token")?;
            // Guard against token collisions: if the token hasn't
            // advanced, there are no more distinct partitions to scan.
            if Some(tok) == last_token {
                break;
            }
            last_token = Some(tok);
        } else {
            break;
        }
    }

    Ok(())
}

/// Write the backfill heartbeat of the index `index_name` of `table_id`. A
/// recovery scan skips a CREATING index whose heartbeat is younger than its
/// stale threshold.
///
/// Conditional on the row being CREATING, so a heartbeat does not write the
/// row again after a DeleteTable or a GSI Delete removed it. `Ok(false)` when
/// the row is gone or no longer CREATING.
///
/// # Errors
///
/// The error of a write whose outcome is unknown.
pub(crate) async fn write_backfill_heartbeat(
    session: &std::sync::Arc<crate::engine::CassandraSession>,
    catalog_keyspace: &str,
    table_id: &str,
    index_name: &str,
) -> Result<bool, StorageError> {
    crate::cassandra_util::apply_lwt::<StorageError>(
        session,
        &format!(
            "UPDATE {catalog_keyspace}.indexes SET backfill_heartbeat = toTimestamp(now()) \
             WHERE table_id = ? AND index_name = ? IF index_status = 'CREATING'"
        ),
        cdrs_tokio::query_values!(table_id, index_name),
        "backfill_gsi_heartbeat",
    )
    .await
}

impl CassandraEngine {
    /// Remove a GSI that an UpdateTable created on a table removed since:
    /// its index row, its data table and its propagation hold. Each step's
    /// failure is logged and the next runs.
    pub(crate) async fn remove_created_index(
        &self,
        account_keyspace: &str,
        table_id: &str,
        index_id: &str,
        index_name: &str,
    ) {
        if let Err(e) = crate::cassandra_util::execute::<StorageError>(
            &self.session,
            &format!(
                "DELETE FROM {}.indexes WHERE table_id = ? AND index_name = ?",
                self.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(table_id, index_name),
            "remove_created_index",
        )
        .await
        {
            tracing::warn!("remove index row {index_name} of table {table_id}: {e}");
        }
        if let Err(e) = self.drop_index_data_table(account_keyspace, index_id).await {
            tracing::warn!("remove index table {index_name} of table {table_id}: {e}");
        }
        if let Err(e) = crate::propagation_hold::release_propagation_hold(
            &self.session_arc(),
            account_keyspace,
            table_id,
            index_id,
        )
        .await
        {
            tracing::warn!("release hold {index_name} of table {table_id}: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{KeyType, ScalarAttributeType};

    #[test]
    fn test_data_table_name() {
        assert_eq!(data_table_name("abc123"), "items_abc123");
        // Test UUID normalization (hyphens replaced with underscores)
        assert_eq!(
            data_table_name("914da501-3f2e-4b1c-a5d6-1234567890ab"),
            "items_914da501_3f2e_4b1c_a5d6_1234567890ab"
        );
    }

    #[test]
    fn test_index_table_name() {
        assert_eq!(index_table_name("idx456"), "index_idx456");
        // Test UUID normalization (hyphens replaced with underscores)
        assert_eq!(
            index_table_name("a1b2c3d4-e5f6-7890-abcd-ef1234567890"),
            "index_a1b2c3d4_e5f6_7890_abcd_ef1234567890"
        );
    }

    #[test]
    fn test_all_sort_key_info_no_range() {
        let key_schema = vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }];
        let attr_defs = vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }];

        let result = all_sort_key_info(&key_schema, &attr_defs);
        assert!(result.is_empty());
    }

    #[test]
    fn test_all_sort_key_info_single_range() {
        let key_schema = vec![
            KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".to_string(),
                key_type: KeyType::Range,
            },
        ];
        let attr_defs = vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sk".to_string(),
                attribute_type: ScalarAttributeType::N,
            },
        ];

        let result = all_sort_key_info(&key_schema, &attr_defs);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0, "sk");
        assert_eq!(result[0].1, ScalarAttributeType::N);
    }

    #[test]
    fn test_all_sort_key_info_multi_range() {
        let key_schema = vec![
            KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk1".to_string(),
                key_type: KeyType::Range,
            },
            KeySchemaElement {
                attribute_name: "sk2".to_string(),
                key_type: KeyType::Range,
            },
        ];
        let attr_defs = vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sk1".to_string(),
                attribute_type: ScalarAttributeType::S,
            },
            AttributeDefinition {
                attribute_name: "sk2".to_string(),
                attribute_type: ScalarAttributeType::B,
            },
        ];

        let result = all_sort_key_info(&key_schema, &attr_defs);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, "sk1");
        assert_eq!(result[0].1, ScalarAttributeType::S);
        assert_eq!(result[1].0, "sk2");
        assert_eq!(result[1].1, ScalarAttributeType::B);
    }
}
