// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Row types and helpers for `TableEngine`: catalog row mapping, building a
//! `TableDescription`, and GSI backfill. JSON columns are stored as TEXT, so
//! they are fetched as `String` and parsed here.

use extenddb_core::types::{
    AttributeDefinition, BillingMode, BillingModeSummary, GsiDescription, KeySchemaElement,
    LsiDescription, Projection, ProvisionedThroughput, ProvisionedThroughputDescription,
    SseDescription, SseType, TableDescription, TableStatus,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    TableThroughputRecord, index_arn, parse_warm_throughput_record, reported_status, stream_arn,
};
use extenddb_storage::vector_catalog::{VectorIndexCatalogRow, vector_index_descriptions};

use crate::data;
use crate::sqlite_util::parse_timestamp;
use crate::store::SqliteEngine;

sqlite_row_struct! {
/// Catalog `tables` row (JSON columns as TEXT, timestamp as RFC 3339 TEXT).
pub(crate) struct TableRow {
    pub table_name: String,
    pub key_schema: String,
    pub attribute_definitions: String,
    pub billing_mode: String,
    pub provisioned_throughput: Option<String>,
    pub stream_specification: Option<String>,
    pub table_status: String,
    pub creation_date_time: String,
    pub table_size_bytes: i64,
    pub item_count: i64,
    pub table_arn: String,
    pub table_id: String,
    pub deletion_protection_enabled: bool,
    pub stream_label: Option<String>,
    pub table_class: Option<String>,
    pub sse_specification: Option<String>,
    pub on_demand_throughput: Option<String>,
    pub warm_throughput: Option<String>,
    pub status_transition_at: Option<String>,
}
}

sqlite_row_struct! {
/// Catalog `indexes` row.
pub(crate) struct IndexRow {
    pub index_name: String,
    #[allow(dead_code)]
    pub index_id: String,
    pub index_type: String,
    pub key_schema: String,
    pub projection: String,
    pub index_status: String,
    pub provisioned_throughput: Option<String>,
    pub warm_throughput: Option<String>,
}
}

sqlite_row_struct! {
/// A `vector_indexes` catalog row, in `FromRow` field order.
///
/// Decoding stops at this struct: the rules that turn it into a wire shape are
/// shared with the other backends in `extenddb_storage::vector_catalog`. The JSON
/// columns are text here, so the conversion parses them into values.
pub(crate) struct VectorIndexRow {
    pub index_name: String,
    #[allow(dead_code)]
    pub index_id: String,
    pub dimensions: i64,
    pub distance_function: String,
    pub vector_attribute: String,
    pub search_schema: Option<String>,
    pub projection: String,
    pub index_status: String,
    pub backfilling: Option<i64>,
}
}

impl VectorIndexRow {
    /// Parse the text columns into the backend-neutral row the shared rules take.
    pub(crate) fn into_catalog_row(self) -> Result<VectorIndexCatalogRow, StorageError> {
        let json = |text: &str, column: &str| -> Result<serde_json::Value, StorageError> {
            serde_json::from_str(text).map_err(|e| StorageError::Internal(format!("{column}: {e}")))
        };
        Ok(VectorIndexCatalogRow {
            index_name: self.index_name,
            dimensions: self.dimensions,
            distance_function: self.distance_function,
            vector_attribute: json(&self.vector_attribute, "vector_attribute")?,
            search_schema: self
                .search_schema
                .as_deref()
                .map(|text| json(text, "vector search_schema"))
                .transpose()?,
            projection: json(&self.projection, "vector projection")?,
            index_status: self.index_status,
            // Stored as an integer so the ACTIVE state is representable as NULL.
            backfilling: self.backfilling.map(|b| b != 0),
        })
    }
}

/// Columns selected for a `VectorIndexRow`, in `FromRow` field order.
pub(crate) const VECTOR_INDEX_COLUMNS: &str = "index_name, index_id, dimensions, \
     distance_function, vector_attribute, search_schema, projection, index_status, backfilling";

/// Columns selected for a `TableRow`, in `FromRow` field order.
pub(crate) const TABLE_COLUMNS: &str = "table_name, key_schema, attribute_definitions, \
     billing_mode, provisioned_throughput, stream_specification, table_status, \
     creation_date_time, table_size_bytes, item_count, table_arn, table_id, \
     deletion_protection_enabled, stream_label, table_class, sse_specification, \
     on_demand_throughput, warm_throughput, status_transition_at";

/// Columns selected for an `IndexRow`, in `FromRow` field order.
pub(crate) const INDEX_COLUMNS: &str = "index_name, index_id, index_type, key_schema, \
     projection, index_status, provisioned_throughput, warm_throughput";

pub(crate) fn parse_json<T: serde::de::DeserializeOwned>(
    s: &str,
    ctx: &str,
) -> Result<T, StorageError> {
    serde_json::from_str(s).map_err(|e| StorageError::Internal(format!("{ctx}: {e}")))
}

/// A stored `status_transition_at`. A value that does not parse is an error,
/// as an unknown `table_status` is, and not a table outside an UPDATING window.
pub(crate) fn parse_transition_at(
    value: Option<&str>,
) -> Result<Option<time::OffsetDateTime>, StorageError> {
    value
        .map(parse_timestamp)
        .transpose()
        .map_err(|e| StorageError::Internal(format!("Parse status_transition_at: {e}")))
}

/// When a `DELETING` row whose removal is due at `transition_at` was marked:
/// `DeleteTable` sets the removal `control_plane_delay_seconds` after the
/// mark. shortcut: the delay is read now, so a change of the setting inside
/// the window moves the mark; store the mark time if that ever matters.
async fn deleting_since(
    conn: &mut sqlx::SqliteConnection,
    transition_at: time::OffsetDateTime,
) -> Result<f64, StorageError> {
    let delay_secs: f64 = sqlx::query_scalar::<_, String>(
        "SELECT value FROM settings WHERE key = 'control_plane_delay_seconds'",
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?
    .and_then(|v| v.parse::<f64>().ok())
    .unwrap_or(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS);
    Ok((transition_at - time::OffsetDateTime::UNIX_EPOCH).as_seconds_f64() - delay_secs)
}

/// A GSI's stored `provisioned_throughput`. Written as a
/// `ProvisionedThroughputDescription`; earlier builds stored the request's
/// `ProvisionedThroughput` (no `NumberOfDecreasesToday`) for a GSI added by
/// UpdateTable, which is read as the description with zero decreases so
/// such a table stays describable after an upgrade.
fn parse_gsi_throughput(s: &str) -> Result<ProvisionedThroughputDescription, StorageError> {
    parse_json::<ProvisionedThroughputDescription>(s, "index pt").or_else(|e| {
        let old: ProvisionedThroughput = parse_json(s, "index pt").map_err(|_| e)?;
        Ok(ProvisionedThroughputDescription {
            read_capacity_units: old.read_capacity_units,
            write_capacity_units: old.write_capacity_units,
            number_of_decreases_today: 0,
            last_increase_date_time: None,
            last_decrease_date_time: None,
        })
    })
}

impl SqliteEngine {
    /// Build a `TableDescription` by reading the catalog, in one read
    /// transaction. The control-plane pass activates a table and the vector
    /// indexes created with it in one write; read in separate snapshots, the
    /// table row could come from before that write and the vector index rows
    /// from after it, reporting the index `ACTIVE` on a `CREATING` table.
    pub(crate) async fn build_table_description(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableDescription, StorageError> {
        let mut tx = self
            .pool
            .begin()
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

    /// Build the description through one connection, so a caller holding a
    /// read transaction (the snapshot engine) reads the catalog rows from the
    /// same snapshot as everything else it reads.
    pub(crate) async fn build_table_description_on(
        &self,
        conn: &mut sqlx::SqliteConnection,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableDescription, StorageError> {
        let row: Option<TableRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TABLE_COLUMNS} FROM tables WHERE account_id = ? AND table_name = ?"
        )))
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row = row.ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;
        #[cfg(feature = "test-hooks")]
        crate::describe_pause::reached(table_name).await;

        let index_rows: Vec<IndexRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {INDEX_COLUMNS} FROM indexes WHERE table_id = ?"
        )))
        .bind(&row.table_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let vector_rows: Vec<VectorIndexRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {VECTOR_INDEX_COLUMNS} FROM vector_indexes WHERE table_id = ?"
        )))
        .bind(&row.table_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let table_name_owned = row.table_name.clone();
        let table_id = row.table_id.clone();
        let transition_at = parse_transition_at(row.status_transition_at.as_deref())?;
        let mut desc = self.build_table_description_from_row(account_id, row, index_rows)?;
        desc.restore_summary =
            Self::restore_summary_on(conn, &table_id, &desc.table_status).await?;
        if desc.table_status == TableStatus::Deleting
            && let Some(at) = transition_at
        {
            desc.deleting_since = Some(deleting_since(conn, at).await?);
        }
        let catalog_rows = vector_rows
            .into_iter()
            .map(VectorIndexRow::into_catalog_row)
            .collect::<Result<Vec<_>, _>>()?;
        desc.vector_indexes =
            vector_index_descriptions(&self.region, account_id, &table_name_owned, catalog_rows)?;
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
            let ks = parse_json(&idx.key_schema, "index key_schema")?;
            let proj = parse_json(&idx.projection, "index projection")?;
            if idx.index_type == "GSI" {
                let pt = idx
                    .provisioned_throughput
                    .as_deref()
                    .map(parse_gsi_throughput)
                    .transpose()?;
                gsis.push(GsiDescription {
                    index_name: idx.index_name.clone(),
                    key_schema: ks,
                    projection: proj,
                    index_status: idx.index_status,
                    provisioned_throughput: pt.or(Some(zero_throughput())),
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn(
                        &self.region,
                        account_id,
                        &row.table_name,
                        &idx.index_name,
                    ),
                    warm_throughput: None,
                    warm_throughput_record: parse_warm_throughput_record(
                        idx.warm_throughput.as_deref(),
                    ),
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

        let key_schema = parse_json(&row.key_schema, "key_schema")?;
        let attr_defs = parse_json(&row.attribute_definitions, "attribute_definitions")?;
        let stream_spec = row
            .stream_specification
            .as_deref()
            .map(|s| parse_json(s, "stream_specification"))
            .transpose()?;

        // One clock read for the throughput and the status, so both compare
        // the end of an UPDATING window with the same instant.
        let now = time::OffsetDateTime::now_utc();
        let provisioned_throughput = row
            .provisioned_throughput
            .as_deref()
            .map(|s| parse_json::<TableThroughputRecord>(s, "provisioned_throughput"))
            .transpose()?
            .map(|record| {
                record.description((now - time::OffsetDateTime::UNIX_EPOCH).as_seconds_f64())
            })
            .unwrap_or_default();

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
        let table_status = reported_status(
            stored_status,
            parse_transition_at(row.status_transition_at.as_deref())?,
            now,
        );

        let creation_epoch = parse_timestamp(&row.creation_date_time)
            .map(|dt| dt.unix_timestamp() as f64)
            .unwrap_or(0.0);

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

        let sse_description = row.sse_specification.as_deref().and_then(|spec| {
            let enabled = serde_json::from_str::<serde_json::Value>(spec)
                .ok()
                .and_then(|v| v.get("Enabled").and_then(serde_json::Value::as_bool))
                .unwrap_or(false);
            enabled.then(|| SseDescription {
                status: "ENABLED".to_owned(),
                sse_type: Some(SseType::KMS),
                kms_master_key_arn: Some(format!(
                    "arn:aws:kms:{}:{}:key/default",
                    self.region, account_id
                )),
            })
        });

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
            global_secondary_indexes: (!gsis.is_empty()).then_some(gsis),
            local_secondary_indexes: (!lsis.is_empty()).then_some(lsis),
            stream_specification: stream_spec,
            latest_stream_arn,
            latest_stream_label: row.stream_label,
            deletion_protection_enabled: row.deletion_protection_enabled,
            sse_description,
            table_class_summary: row
                .table_class
                .as_ref()
                .map(|tc| serde_json::json!({ "TableClass": tc })),
            on_demand_throughput: row
                .on_demand_throughput
                .as_deref()
                .and_then(|s| serde_json::from_str(s).ok()),
            warm_throughput_record: parse_warm_throughput_record(row.warm_throughput.as_deref()),
            // Any core field this backend does not populate takes its default, so
            // adding one does not break this build.
            ..Default::default()
        })
    }

    /// Backfill existing base-table items into a newly created GSI, batched to
    /// bound memory.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn backfill_gsi(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        table_id: &str,
        index_id: &str,
        index_key_schema: &[KeySchemaElement],
        attr_defs: &[AttributeDefinition],
        base_key_schema: &[KeySchemaElement],
        base_attr_defs: &[AttributeDefinition],
        projection: &Projection,
    ) -> Result<(), StorageError> {
        const BATCH: i64 = 500;
        let base_table = data::data_table_name(table_id);
        let idx_table = data::index_table_name(index_id);
        let idx_sks = data::all_sort_key_info(index_key_schema, attr_defs);
        let base_sks = data::all_sort_key_info(base_key_schema, base_attr_defs);

        let sql = format!("SELECT item_data FROM {base_table} ORDER BY pk LIMIT ? OFFSET ?");
        let mut offset: i64 = 0;
        loop {
            let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str()))
                .bind(BATCH)
                .bind(offset)
                .fetch_all(&mut **tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            if rows.is_empty() {
                break;
            }
            let len = rows.len() as i64;
            for (item_json,) in rows {
                let item: extenddb_core::types::Item = serde_json::from_str(&item_json)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                if !data::item_fits_index(&item, index_key_schema, attr_defs) {
                    continue;
                }
                let projected = data::project_item_for_index(
                    &item,
                    index_key_schema,
                    base_key_schema,
                    projection,
                );
                data::insert_index_row_multi(
                    tx,
                    &idx_table,
                    &item,
                    &projected,
                    index_key_schema,
                    base_key_schema,
                    &idx_sks,
                    &base_sks,
                )
                .await?;
            }
            if len < BATCH {
                break;
            }
            offset += len;
        }
        Ok(())
    }
}

fn zero_throughput() -> ProvisionedThroughputDescription {
    ProvisionedThroughputDescription {
        read_capacity_units: 0,
        write_capacity_units: 0,
        number_of_decreases_today: 0,
        last_increase_date_time: None,
        last_decrease_date_time: None,
    }
}

impl SqliteEngine {
    /// The RestoreSummary of a table created by RestoreTableFromBackup, or
    /// `None` for any other table. In progress until the table is ACTIVE.
    /// Takes the connection so a snapshot reads it inside the transaction
    /// that pinned its WAL snapshot, and `UpdateTable` inside its write.
    pub(crate) async fn restore_summary_on(
        conn: &mut sqlx::SqliteConnection,
        table_id: &str,
        status: &extenddb_core::types::TableStatus,
    ) -> Result<Option<extenddb_core::types::RestoreSummary>, StorageError> {
        let row: Option<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT source_backup_arn, restore_date_time, source_table_arn \
             FROM table_restores WHERE table_id = ?",
        )
        .bind(table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(row.map(
            |(arn, at, source_table_arn)| extenddb_core::types::RestoreSummary {
                source_backup_arn: Some(arn),
                source_table_arn,
                restore_date_time: crate::sqlite_util::timestamp_epoch_seconds(&at),
                restore_in_progress: *status == extenddb_core::types::TableStatus::Creating,
            },
        ))
    }
}

#[cfg(test)]
mod stored_value_tests {
    use crate::SqliteEngine;
    use extenddb_core::types::DescribeTableInput;
    use extenddb_storage::TableEngine;
    use extenddb_storage::error::StorageError;
    use serde_json::json;

    const ACCOUNT: &str = "000000000000";

    /// An engine with account `ACCOUNT` and no control-plane delay.
    async fn engine() -> SqliteEngine {
        let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0') \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .execute(&engine.pool)
        .await
        .expect("delay");
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
            .bind(ACCOUNT)
            .execute(&engine.pool)
            .await
            .expect("account");
        engine
    }

    /// An engine with table `t`, PROVISIONED 5/5 and ACTIVE, whose catalog
    /// row then holds `value` in `column`.
    async fn table_with(column: &str, value: &str) -> SqliteEngine {
        let engine = engine().await;
        let input = serde_json::from_value(json!({
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
        }))
        .expect("input");
        engine
            .create_table_impl(ACCOUNT, input, false)
            .await
            .expect("create table");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE tables SET {column} = ? WHERE table_name = 't'"
        )))
        .bind(value)
        .execute(&engine.pool)
        .await
        .expect("rewrite the row");
        engine
    }

    /// A `status_transition_at` that does not parse is an error, as an
    /// unknown `table_status` is, and not a table outside an UPDATING window.
    #[tokio::test]
    async fn a_status_transition_at_that_does_not_parse_is_an_error() {
        let engine = table_with("status_transition_at", "soon").await;
        let err = engine
            .describe_table(
                ACCOUNT,
                DescribeTableInput {
                    table_name: "t".to_owned(),
                },
            )
            .await
            .expect_err("the row is reported");
        assert!(
            matches!(&err, StorageError::Internal(m)
                if m == "Parse status_transition_at: the 'year' component could not be parsed"),
            "{err:?}"
        );
    }

    /// A `provisioned_throughput` that does not parse refuses an UpdateTable
    /// before it writes, as the description refuses the row.
    #[tokio::test]
    async fn a_provisioned_throughput_that_does_not_parse_refuses_an_update() {
        let engine = table_with("provisioned_throughput", r#"{"x":1}"#).await;
        let update = serde_json::from_value(json!({
            "TableName": "t",
            "ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}
        }))
        .expect("update");
        let err = engine
            .update_table(ACCOUNT, update)
            .await
            .expect_err("the row is reported");
        assert!(
            matches!(&err, StorageError::Internal(m)
                if m == "provisioned_throughput: missing field `ReadCapacityUnits` at line 1 column 7"),
            "{err:?}"
        );
        let stored: Option<String> =
            sqlx::query_scalar("SELECT provisioned_throughput FROM tables WHERE table_name = 't'")
                .fetch_one(&engine.pool)
                .await
                .expect("the row");
        assert_eq!(stored.as_deref(), Some(r#"{"x":1}"#));
    }

    /// The UPDATING window checks every backend runs
    /// (`extenddb_storage::update_window_conformance`).
    #[tokio::test]
    async fn update_table_opens_one_window_for_changes_sent_together() {
        let engine = engine().await;
        let pool = engine.pool.clone();
        let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
            let pool = pool.clone();
            Box::pin(async move {
                sqlx::query(
                    "UPDATE settings SET value = ? WHERE key = 'control_plane_delay_seconds'",
                )
                .bind(value)
                .execute(&pool)
                .await
                .expect("delay");
            })
        };
        extenddb_storage::update_window_conformance::run(&engine, ACCOUNT, "w", &set_delay).await;
    }
}
