// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Helper types and methods for `TableEngine` operations.

use extenddb_core::types::{
    BillingMode, BillingModeSummary, GsiDescription, LsiDescription,
    ProvisionedThroughputDescription, SseDescription, SseType, TableDescription, TableStatus,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    index_arn, parse_warm_throughput_record, reported_status, stream_arn,
    table_throughput_description,
};
use extenddb_storage::vector_catalog::{VectorIndexCatalogRow, vector_index_descriptions};

use crate::PostgresEngine;
use crate::catalog_json::{from_catalog_json, unescape_json};
use crate::data;

/// Row type for table metadata queries.
#[derive(sqlx::FromRow)]
pub(crate) struct TableRow {
    pub table_name: String,
    pub key_schema: serde_json::Value,
    pub attribute_definitions: serde_json::Value,
    pub billing_mode: String,
    pub provisioned_throughput: Option<serde_json::Value>,
    pub stream_specification: Option<serde_json::Value>,
    pub table_status: String,
    /// The column keeps microseconds, and DynamoDB sends `CreationDateTime`
    /// with at most three decimal places.
    pub creation_epoch: Option<f64>,
    pub table_size_bytes: i64,
    pub item_count: i64,
    pub table_arn: String,
    pub table_id: String,
    pub deletion_protection_enabled: bool,
    pub stream_label: Option<String>,
    pub table_class: Option<String>,
    pub sse_specification: Option<serde_json::Value>,
    pub on_demand_throughput: Option<serde_json::Value>,
    pub warm_throughput: Option<serde_json::Value>,
    /// Seconds from `NOW()` to `status_transition_at`.
    #[sqlx(default)]
    pub transition_in_secs: Option<f64>,
}

/// Row type for index metadata queries.
#[derive(sqlx::FromRow)]
pub(crate) struct IndexRow {
    pub index_name: String,
    pub index_id: String,
    pub index_type: String,
    pub key_schema: serde_json::Value,
    pub projection: serde_json::Value,
    pub index_status: String,
    pub provisioned_throughput: Option<serde_json::Value>,
    pub warm_throughput: Option<serde_json::Value>,
}

/// A `vector_indexes` catalog row, in `FromRow` field order.
///
/// Separate from [`IndexRow`] because a vector index has no key schema and no
/// throughput, and carries a dimension count, a distance function and a
/// backfill state that no secondary index has. Decoding stops at this struct:
/// the rules that turn it into a wire shape are shared with the other backends
/// in `extenddb_storage::vector_catalog`.
#[derive(sqlx::FromRow)]
pub(crate) struct VectorIndexRow {
    pub index_name: String,
    pub dimensions: i32,
    pub distance_function: String,
    pub vector_attribute: serde_json::Value,
    pub search_schema: Option<serde_json::Value>,
    pub projection: serde_json::Value,
    pub index_status: String,
    pub backfilling: Option<bool>,
}

impl From<VectorIndexRow> for VectorIndexCatalogRow {
    /// The three documents carry attribute names, stored through the
    /// escape of `catalog_json`; they are handed on decoded.
    fn from(row: VectorIndexRow) -> Self {
        Self {
            index_name: row.index_name,
            dimensions: i64::from(row.dimensions),
            distance_function: row.distance_function,
            vector_attribute: unescape_json(row.vector_attribute),
            search_schema: row.search_schema.map(unescape_json),
            projection: unescape_json(row.projection),
            index_status: row.index_status,
            backfilling: row.backfilling,
        }
    }
}

/// Columns of [`VectorIndexRow`], in its field order.
///
/// Named once so the reads that want a whole row select the same set. sqlx
/// decodes a named-field struct by column name, so the order here is for reading
/// rather than for correctness, and a column left out is a `ColumnNotFound`
/// error rather than a silent mis-mapping.
pub(crate) const VECTOR_INDEX_COLUMNS: &str = "index_name, dimensions, distance_function, vector_attribute, search_schema, \
     projection, index_status, backfilling";

impl PostgresEngine {
    /// SQL table name for a GSI data table (static version for use outside `data` module).
    pub(crate) fn index_table_name_static(index_id: &str) -> String {
        data::index_table_name(index_id)
    }

    /// `DescribeTable`'s read of the definition, in one `REPEATABLE READ READ
    /// ONLY` transaction, so the table row and its index rows come from one
    /// snapshot. The control-plane pass activates a table and the vector
    /// indexes created with it in one statement; read in separate statements,
    /// the table row could come from before it and the vector index rows from
    /// after it, reporting the index `ACTIVE` on a `CREATING` table, which the
    /// service never reports. The snapshot engine (`snapshot_engine.rs`)
    /// calls [`Self::build_table_description_on`] instead, on
    /// the connection that holds the `tables` row `FOR SHARE` (separate data
    /// database) or inside its `REPEATABLE READ` transaction (one shared
    /// database). The end of `update_table` calls this one, after its own
    /// transaction has committed.
    pub(crate) async fn build_table_description(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableDescription, StorageError> {
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let desc = self
            .build_table_description_on(&mut tx, account_id, table_name)
            .await?;
        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(desc)
    }

    /// Build the description through one catalog connection, so a caller
    /// that already holds one (the snapshot engine, with the `tables` row
    /// `FOR SHARE`) does not need a second from the pool while it waits.
    pub(crate) async fn build_table_description_on(
        &self,
        conn: &mut sqlx::PgConnection,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableDescription, StorageError> {
        let row: Option<TableRow> = sqlx::query_as(
            r"SELECT table_name, key_schema, attribute_definitions, billing_mode,
                      provisioned_throughput, stream_specification, table_status,
                      EXTRACT(EPOCH FROM date_trunc('milliseconds', creation_date_time))::FLOAT8
                          as creation_epoch,
                      table_size_bytes, item_count, table_arn, table_id,
                      deletion_protection_enabled, stream_label,
                      table_class, sse_specification, on_demand_throughput,
                      warm_throughput,
                      EXTRACT(EPOCH FROM status_transition_at - NOW())::FLOAT8
                          AS transition_in_secs
               FROM tables WHERE account_id = $1 AND table_name = $2",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row = row.ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;

        let index_rows: Vec<IndexRow> = sqlx::query_as(
            r"SELECT index_name, index_id, index_type, key_schema, projection,
                      index_status, provisioned_throughput, warm_throughput
               FROM indexes WHERE table_id = $1",
        )
        .bind(&row.table_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let vector_rows: Vec<VectorIndexRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {VECTOR_INDEX_COLUMNS} FROM vector_indexes WHERE table_id = $1 \
             ORDER BY index_name"
        )))
        .bind(&row.table_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let table_name_owned = row.table_name.clone();
        let table_id = row.table_id.clone();
        let transition_in_secs = row.transition_in_secs;
        let mut desc = self.build_table_description_from_row(account_id, row, index_rows)?;
        desc.restore_summary =
            Self::restore_summary_on(conn, &table_id, &desc.table_status).await?;
        if desc.table_status == TableStatus::Deleting
            && let Some(due_in) = transition_in_secs
        {
            desc.deleting_since = Some(deleting_since(conn, due_in).await?);
        }
        desc.vector_indexes = vector_index_descriptions(
            &self.region,
            account_id,
            &table_name_owned,
            vector_rows.into_iter().map(Into::into).collect(),
        )?;
        Ok(desc)
    }

    pub(crate) fn build_table_description_from_row(
        &self,
        account_id: &str,
        row: TableRow,
        index_rows: Vec<IndexRow>,
    ) -> Result<TableDescription, StorageError> {
        let mut gsis: Vec<GsiDescription> = Vec::new();
        let mut lsis: Vec<LsiDescription> = Vec::new();

        for idx in index_rows {
            let ks = from_catalog_json(idx.key_schema)?;
            let proj = from_catalog_json(idx.projection)?;

            if idx.index_type == "GSI" {
                // F-1 fallback: old data may be stored as ProvisionedThroughput
                // (missing NumberOfDecreasesToday). Try the canonical type first,
                // then fall back to upgrading the old format.
                let pt: Option<ProvisionedThroughputDescription> = idx
                    .provisioned_throughput
                    .map(|v| {
                        serde_json::from_value::<ProvisionedThroughputDescription>(v.clone())
                            .or_else(|_| {
                                let old: extenddb_core::types::ProvisionedThroughput =
                                    serde_json::from_value(v)?;
                                Ok(ProvisionedThroughputDescription {
                                    read_capacity_units: old.read_capacity_units,
                                    write_capacity_units: old.write_capacity_units,
                                    number_of_decreases_today: 0,
                                    last_increase_date_time: None,
                                    last_decrease_date_time: None,
                                })
                            })
                    })
                    .transpose()
                    .map_err(|e: serde_json::Error| StorageError::Internal(e.to_string()))?;

                let warm_json = idx
                    .warm_throughput
                    .as_ref()
                    .map(serde_json::Value::to_string);
                gsis.push(GsiDescription {
                    index_name: idx.index_name.clone(),
                    key_schema: ks,
                    projection: proj,
                    index_status: idx.index_status,
                    provisioned_throughput: pt.or(Some(ProvisionedThroughputDescription {
                        read_capacity_units: 0,
                        write_capacity_units: 0,
                        number_of_decreases_today: 0,
                        last_increase_date_time: None,
                        last_decrease_date_time: None,
                    })),
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn(
                        &self.region,
                        account_id,
                        &row.table_name,
                        &idx.index_name,
                    ),
                    warm_throughput: None,
                    warm_throughput_record: parse_warm_throughput_record(warm_json.as_deref()),
                });
            } else {
                lsis.push(LsiDescription {
                    index_name: idx.index_name.clone(),
                    key_schema: ks,
                    projection: proj,
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn(
                        &self.region,
                        account_id,
                        &row.table_name,
                        &idx.index_name,
                    ),
                });
            }
        }

        let key_schema = from_catalog_json(row.key_schema)?;
        let attr_defs = from_catalog_json(row.attribute_definitions)?;
        let stream_spec = row
            .stream_specification
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let provisioned_throughput = table_throughput_description(
            row.provisioned_throughput
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|e| StorageError::Internal(e.to_string()))?,
        );

        // Fix #12: Unknown table_status is an error, not a silent fallback
        let stored_status = match row.table_status.as_str() {
            "ACTIVE" => TableStatus::Active,
            "CREATING" => TableStatus::Creating,
            "DELETING" => TableStatus::Deleting,
            "UPDATING" => TableStatus::Updating,
            other => {
                return Err(StorageError::Internal(format!(
                    "unknown table status in database: {other}"
                )));
            }
        };
        let table_status = reported_status(stored_status, row.transition_in_secs, 0.0);

        let creation_epoch = row.creation_epoch.unwrap_or(0.0);

        let billing_mode_summary = if row.billing_mode == "PAY_PER_REQUEST" {
            Some(BillingModeSummary {
                billing_mode: BillingMode::PayPerRequest,
                last_update_to_pay_per_request_date_time: Some(creation_epoch),
            })
        } else {
            None
        };

        let latest_stream_arn = row
            .stream_label
            .as_ref()
            .map(|label| stream_arn(&self.region, account_id, &row.table_name, label));

        Ok(TableDescription {
            table_name: row.table_name,
            key_schema,
            attribute_definitions: attr_defs,
            table_status,
            creation_date_time: Some(creation_epoch),
            table_size_bytes: row.table_size_bytes,
            item_count: row.item_count,
            table_arn: row.table_arn,
            table_id: row.table_id,
            provisioned_throughput,
            billing_mode_summary,
            table_throughput_mode_summary: None,
            global_secondary_indexes: if gsis.is_empty() { None } else { Some(gsis) },
            local_secondary_indexes: if lsis.is_empty() { None } else { Some(lsis) },
            stream_specification: stream_spec,
            latest_stream_arn,
            latest_stream_label: row.stream_label,
            deletion_protection_enabled: row.deletion_protection_enabled,
            sse_description: row.sse_specification.as_ref().and_then(|spec| {
                let enabled = spec
                    .get("Enabled")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                if enabled {
                    Some(SseDescription {
                        status: "ENABLED".to_string(),
                        sse_type: Some(SseType::KMS),
                        kms_master_key_arn: Some(format!(
                            "arn:aws:kms:{}:{}:key/default",
                            self.region, account_id
                        )),
                    })
                } else {
                    None
                }
            }),
            table_class_summary: row
                .table_class
                .as_ref()
                .map(|tc| serde_json::json!({ "TableClass": tc })),
            on_demand_throughput: row
                .on_demand_throughput
                .and_then(|v| serde_json::from_value(v).ok()),
            warm_throughput_record: parse_warm_throughput_record(
                row.warm_throughput.map(|v| v.to_string()).as_deref(),
            ),
            // Vector indexes are read separately and applied by the caller: this
            // builder takes `index_rows` only, and the two callers differ in
            // whether they need them. `build_table_description` fills them in;
            // the delete path leaves them absent, matching the response the
            // service sends for a table that is going away.
            ..Default::default()
        })
    }

    /// The RestoreSummary of a table created by RestoreTableFromBackup, or
    /// `None` for any other table. In progress until the table is ACTIVE; the
    /// engine drops the summary from DescribeTable once the table is not
    /// CREATING. Takes the connection so a caller holding the catalog barrier
    /// reads it there.
    pub(crate) async fn restore_summary_on(
        conn: &mut sqlx::PgConnection,
        table_id: &str,
        status: &extenddb_core::types::TableStatus,
    ) -> Result<Option<extenddb_core::types::RestoreSummary>, StorageError> {
        // source_table_arn is NULL only on a row written by an earlier build
        // of this release's 003 (see `migrations::CATALOG_SHAPE_STEPS`).
        let row: Option<(String, Option<String>, f64)> = sqlx::query_as(
            "SELECT source_backup_arn, source_table_arn, \
             EXTRACT(EPOCH FROM restore_date_time)::FLOAT8 \
             FROM table_restores WHERE table_id = $1",
        )
        .bind(table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(row.map(
            |(arn, source_table_arn, at)| extenddb_core::types::RestoreSummary {
                source_backup_arn: Some(arn),
                source_table_arn,
                restore_date_time: at,
                restore_in_progress: *status == extenddb_core::types::TableStatus::Creating,
            },
        ))
    }
}

/// When a `DELETING` row whose removal is due `due_in` seconds from now was
/// marked: `DeleteTable` sets the removal `control_plane_delay_seconds` after
/// the mark, or at the mark when the delay is under 1 s. shortcut: the delay
/// is read now, so a change of the setting inside the window moves the mark;
/// store the mark time if that ever matters.
async fn deleting_since(conn: &mut sqlx::PgConnection, due_in: f64) -> Result<f64, StorageError> {
    let delay_row: (f64,) = sqlx::query_as(
        "SELECT COALESCE((SELECT value::FLOAT8 FROM settings WHERE key = 'control_plane_delay_seconds'), $1)",
    )
    .bind(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS)
    .fetch_one(&mut *conn)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    let schedule_secs = if delay_row.0 < 1.0 { 0.0 } else { delay_row.0 };
    Ok(extenddb_core::types::epoch_seconds_now() + due_in - schedule_secs)
}
