// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `create_table` implementation for `SqliteEngine`.
//!
//! Catalog metadata (table row, indexes, tags, stream shards) is written in one
//! transaction; the per-table/index data tables are created in a second
//! transaction afterward, with catalog cleanup if the data DDL fails. The
//! control-plane delay (`control_plane_delay_seconds`) decides whether the
//! table starts ACTIVE (delay 0) or CREATING with a scheduled transition.
//!
//! The restore path is the exception: see `defer_active` on
//! [`SqliteEngine::create_table_impl`].

use extenddb_core::types::{
    BillingMode, BillingModeSummary, CreateTableInput, GsiDescription, LsiDescription,
    ProvisionedThroughputDescription, SseDescription, SseType, TableDescription, TableStatus,
};
use extenddb_storage::backup_catalog::RestoreRegistrationRow;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    index_arn, stream_arn, table_arn, warm_throughput_record_for_create,
    warm_throughput_record_json,
};

use crate::sqlite_util::{format_epoch_seconds, format_timestamp, is_unique_violation};
use crate::store::SqliteEngine;

/// What a restore records about itself when its target is created: the
/// registration and the restore job record it is born with (`RUNNING`,
/// `kind = legacy`, the claim's generation, a fresh heartbeat).
pub(crate) struct RestoreRegistration<'a> {
    pub backup_arn: &'a str,
    pub source_table_arn: &'a str,
    /// Epoch seconds: the source backup's creation time.
    pub restore_date_time: f64,
    /// The fencing token of the restore's claim; every later write by the
    /// restore to its record carries it.
    pub owner_generation: u64,
}

/// Which backup a restore target is created for, and so which row the
/// registration re-checks in its write transaction: an in-catalog `backups`
/// row (the legacy reader's restore, `kind = legacy`) or a `backup_index` row
/// of a backup in the store (`kind = manifest`, with the store, the spool
/// host and the claim's generation on the record).
pub(crate) enum RestoreSource<'a> {
    Legacy(&'a RestoreRegistration<'a>),
    Manifest(&'a RestoreRegistrationRow),
}

impl RestoreSource<'_> {
    fn backup_arn(&self) -> &str {
        match self {
            Self::Legacy(r) => r.backup_arn,
            Self::Manifest(r) => &r.backup.backup_arn,
        }
    }
}

impl SqliteEngine {
    /// The error for a restore into a name another restore holds the slot
    /// of: `TableBeingRestored` naming that restore's backup once its
    /// CREATING row is committed, else `TableAlreadyExists`, as CreateTable
    /// reports a taken name. Reads committed state through the pool; a read
    /// failure is "not a restore target": an error is being produced
    /// already.
    pub(crate) async fn name_taken_error(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> StorageError {
        let restoring: Option<String> = sqlx::query_scalar(
            "SELECT r.source_backup_arn FROM tables t \
             JOIN table_restores r ON r.table_id = t.table_id \
             WHERE t.account_id = ? AND t.table_name = ? AND t.table_status = 'CREATING'",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten();
        match restoring {
            Some(backup_arn) => StorageError::TableBeingRestored {
                table_name: table_name.to_owned(),
                backup_arn,
            },
            None => StorageError::TableAlreadyExists(table_name.to_owned()),
        }
    }

    /// Create a table. When `defer_active` is set (the restore path), the row
    /// is written `CREATING` with **no** scheduled transition, so the
    /// background control-plane worker cannot flip it to `ACTIVE` while the
    /// caller is still populating it; the caller sets `ACTIVE` itself once the
    /// data copy completes. Normal `CreateTable` passes `false` and gets the
    /// usual timed transition.
    pub(crate) async fn create_table_impl(
        &self,
        account_id: &str,
        input: CreateTableInput,
        defer_active: bool,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(account_id, input, defer_active, None)
            .await
    }

    /// Create a restore target and register the restore (source backup,
    /// source table ARN, restore time) in the write transaction that also
    /// re-checks the backup is AVAILABLE and owned by `account_id`.
    pub(crate) async fn create_table_for_restore(
        &self,
        account_id: &str,
        input: CreateTableInput,
        registration: &RestoreRegistration<'_>,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(
            account_id,
            input,
            true,
            Some(RestoreSource::Legacy(registration)),
        )
        .await
    }

    /// Create a store-backed restore's target and register the restore in
    /// the write transaction that also re-checks, on the backup's
    /// `backup_index` row, that it is AVAILABLE and has no CREATING target.
    /// The job record is born RUNNING, `kind = manifest`, with the
    /// registration's store, spool host and generation.
    pub(crate) async fn create_table_for_manifest_restore(
        &self,
        account_id: &str,
        input: CreateTableInput,
        registration: &RestoreRegistrationRow,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(
            account_id,
            input,
            true,
            Some(RestoreSource::Manifest(registration)),
        )
        .await
    }

    async fn create_table_impl_inner(
        &self,
        account_id: &str,
        input: CreateTableInput,
        defer_active: bool,
        restore: Option<RestoreSource<'_>>,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;
        let input = extenddb_storage::stream_lineage::without_disabled_specification(input);
        // D1: every writer holds the engine write lock. This method runs two
        // write transactions (catalog rows, then data-table DDL); without the
        // lock they contend with data-plane writers at the SQLite level, and a
        // slow DDL commit can exhaust a concurrent writer's busy_timeout,
        // surfacing as a 500 on an unrelated request.
        let _writer = self.write_lock.lock().await;
        let table_id = uuid::Uuid::new_v4().to_string();
        let table_arn = table_arn(&self.region, account_id, &input.table_name);
        let billing_mode = input.billing_mode.unwrap_or(BillingMode::Provisioned);
        let billing_str = match billing_mode {
            BillingMode::Provisioned => "PROVISIONED",
            BillingMode::PayPerRequest => "PAY_PER_REQUEST",
        };

        let to_str = |v: &serde_json::Value| -> Result<String, StorageError> {
            serde_json::to_string(v).map_err(|e| StorageError::Internal(e.to_string()))
        };
        let key_schema_json = serde_json::to_string(&input.key_schema)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let attr_defs_json = serde_json::to_string(&input.attribute_definitions)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let pt_json = input
            .provisioned_throughput
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let stream_json = input
            .stream_specification
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let sse_json = input.sse_specification.as_ref().map(to_str).transpose()?;
        let on_demand_json = input
            .on_demand_throughput
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let deletion_protection = input.deletion_protection_enabled.unwrap_or(false);

        // Control-plane delay decides initial status and scheduled transition.
        let delay_secs: f64 = sqlx::query_scalar::<_, String>(
            "SELECT value FROM settings WHERE key = 'control_plane_delay_seconds'",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS);

        // Stored as sent and reported back; nothing acts on it (see catalog
        // migration 9, `m0009_warm_throughput`). UPDATING for the same delay
        // the CREATING to ACTIVE flip takes.
        let warm_record =
            warm_throughput_record_for_create(input.warm_throughput.as_ref(), delay_secs);
        let warm_json = warm_record
            .as_ref()
            .map(warm_throughput_record_json)
            .transpose()?;

        let now = time::OffsetDateTime::now_utc();
        let creation_ts = format_timestamp(now);
        #[allow(clippy::cast_precision_loss)]
        let creation_epoch = now.unix_timestamp() as f64;
        let (initial_status, status_transition_at) = if defer_active {
            // CREATING with no scheduled transition: the control-plane worker
            // matches only rows with a non-NULL, matured `status_transition_at`
            // (see `worker.rs`), so it can never flip this row mid-copy. The
            // restore caller performs the single ACTIVE flip when the copy
            // commits.
            ("CREATING", None)
        } else if delay_secs <= 0.0 {
            ("ACTIVE", None)
        } else {
            (
                "CREATING",
                Some(format_timestamp(
                    now + time::Duration::seconds_f64(delay_secs),
                )),
            )
        };

        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        if let Some(source) = &restore {
            let backup_arn = source.backup_arn();
            // A restore into a name that is itself a CREATING restore target
            // is refused as such before the backup is checked, so a second
            // restore of the same backup into the same name is
            // TableBeingRestored (the service answers TableInUseException),
            // not BackupInUse, as on PostgreSQL and Cassandra.
            let target_in_progress: Option<String> = sqlx::query_scalar(
                "SELECT r.source_backup_arn FROM tables t \
                 JOIN table_restores r ON r.table_id = t.table_id \
                 WHERE t.account_id = ? AND t.table_name = ? AND t.table_status = 'CREATING'",
            )
            .bind(account_id)
            .bind(&input.table_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            if let Some(source_backup_arn) = target_in_progress {
                return Err(StorageError::TableBeingRestored {
                    table_name: input.table_name.clone(),
                    backup_arn: source_backup_arn,
                });
            }
            match source {
                RestoreSource::Legacy(_) => {
                    let available: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM backups WHERE backup_arn = ? \
                         AND account_id = ? AND backup_status = 'AVAILABLE')",
                    )
                    .bind(backup_arn)
                    .bind(account_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                    if !available {
                        return Err(StorageError::Validation(format!(
                            "Backup not found: {backup_arn}"
                        )));
                    }
                }
                RestoreSource::Manifest(registration) => {
                    // The `backup_index` row's status, in the write
                    // transaction `start_backup_delete` reads it in: the
                    // engine write lock and `BEGIN IMMEDIATE` are the lock
                    // on the row, so a DeleteBackup and this registration
                    // order wholly one before the other, and two
                    // registrations of one backup serialize before the
                    // CREATING-target check below.
                    let status: Option<String> = sqlx::query_scalar(
                        "SELECT status FROM backup_index WHERE account_id = ? AND backup_id = ?",
                    )
                    .bind(account_id)
                    .bind(&registration.backup.backup_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                    if status.as_deref() != Some("AVAILABLE") {
                        return Err(extenddb_storage::backup_catalog::backup_not_found(
                            backup_arn,
                        ));
                    }
                }
            }
            // One restore of a backup at a time, as the service: while a
            // target restored from it is CREATING the backup is in use. Same
            // predicate as DeleteBackup's, in the same kind of write
            // transaction under the write lock, so two simultaneous restores
            // cannot both pass.
            if let Some(table) =
                crate::backup_catalog::creating_restore_target(&mut *tx, backup_arn).await?
            {
                return Err(crate::backup_catalog::backup_in_use(&table, backup_arn));
            }
        }

        let inserted = sqlx::query(
            "INSERT INTO tables \
             (account_id, table_name, key_schema, attribute_definitions, billing_mode, \
              provisioned_throughput, stream_specification, table_status, creation_date_time, \
              table_arn, table_id, deletion_protection_enabled, status_transition_at, \
              table_class, sse_specification, on_demand_throughput, warm_throughput) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(account_id)
        .bind(&input.table_name)
        .bind(&key_schema_json)
        .bind(&attr_defs_json)
        .bind(billing_str)
        .bind(&pt_json)
        .bind(&stream_json)
        .bind(initial_status)
        .bind(&creation_ts)
        .bind(&table_arn)
        .bind(&table_id)
        .bind(deletion_protection)
        .bind(&status_transition_at)
        .bind(&input.table_class)
        .bind(&sse_json)
        .bind(&on_demand_json)
        .bind(&warm_json)
        .execute(&mut *tx)
        .await;
        if let Err(e) = inserted {
            if !is_unique_violation(&e) {
                return Err(StorageError::Internal(e.to_string()));
            }
            // A restore into a name that is itself a CREATING restore target
            // is refused as such, naming that target's source backup (the
            // service answers TableInUseException); any other taken name is
            // TableAlreadyExists.
            if restore.is_some() {
                let existing: Option<(String, Option<String>)> = sqlx::query_as(
                    "SELECT t.table_status, r.source_backup_arn FROM tables t \
                     LEFT JOIN table_restores r ON r.table_id = t.table_id \
                     WHERE t.account_id = ? AND t.table_name = ?",
                )
                .bind(account_id)
                .bind(&input.table_name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                if let Some((status, Some(source_backup_arn))) = existing
                    && status == "CREATING"
                {
                    return Err(StorageError::TableBeingRestored {
                        table_name: input.table_name.clone(),
                        backup_arn: source_backup_arn,
                    });
                }
            }
            return Err(StorageError::TableAlreadyExists(input.table_name.clone()));
        }

        match &restore {
            Some(RestoreSource::Legacy(registration)) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO table_restores \
                     (table_id, source_backup_arn, source_table_arn, restore_date_time, \
                      status, kind, owner_generation, heartbeat_at) \
                     VALUES (?, ?, ?, ?, 'RUNNING', 'legacy', ?, {})",
                    crate::backup_catalog::NOW
                )))
                .bind(&table_id)
                .bind(registration.backup_arn)
                .bind(registration.source_table_arn)
                .bind(format_epoch_seconds(registration.restore_date_time))
                .bind(crate::backup_catalog::generation_column(
                    registration.owner_generation,
                ))
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Some(RestoreSource::Manifest(registration)) => {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO table_restores \
                     (table_id, source_backup_arn, source_table_arn, restore_date_time, \
                      status, kind, store_kind, store_root, store_id, spool_host, \
                      owner_generation, heartbeat_at) \
                     VALUES (?, ?, ?, ?, 'RUNNING', 'manifest', ?, ?, ?, ?, ?, {})",
                    crate::backup_catalog::NOW
                )))
                .bind(&table_id)
                .bind(&registration.backup.backup_arn)
                .bind(&registration.source_table_arn)
                .bind(format_epoch_seconds(registration.restore_date_time))
                .bind(registration.store.store_kind.as_str())
                .bind(&registration.store.store_root)
                .bind(&registration.store.store_id)
                .bind(registration.spool_host.as_deref())
                .bind(crate::backup_catalog::generation_column(
                    registration.owner_generation,
                ))
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            None => {}
        }

        // GSI / LSI metadata. A GSI that CreateTable creates has the table's
        // status, and becomes ACTIVE with the table in
        // `process_control_plane_transitions`: the service reports it CREATING
        // until the table is ACTIVE. A restore target's GSIs are written
        // ACTIVE; `activate_restore_target` activates any that is not.
        let gsi_status = if defer_active {
            "ACTIVE"
        } else {
            initial_status
        };
        let mut gsi_ids: Vec<String> = Vec::new();
        let mut gsi_warm_records = Vec::new();
        if let Some(gsis) = &input.global_secondary_indexes {
            for gsi in gsis {
                let ks = serde_json::to_string(&gsi.key_schema)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let proj = serde_json::to_string(&gsi.projection)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let pt = gsi
                    .provisioned_throughput
                    .as_ref()
                    .map(|pt| {
                        serde_json::to_string(&ProvisionedThroughputDescription {
                            read_capacity_units: pt.read_capacity_units,
                            write_capacity_units: pt.write_capacity_units,
                            number_of_decreases_today: 0,
                            last_increase_date_time: None,
                            last_decrease_date_time: None,
                        })
                    })
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let gsi_warm =
                    warm_throughput_record_for_create(gsi.warm_throughput.as_ref(), delay_secs);
                let gsi_warm_json = gsi_warm
                    .as_ref()
                    .map(warm_throughput_record_json)
                    .transpose()?;
                gsi_warm_records.push(gsi_warm);
                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    "INSERT INTO indexes \
                     (table_id, index_name, index_id, index_type, key_schema, projection, \
                      index_status, provisioned_throughput, warm_throughput) \
                     VALUES (?, ?, ?, 'GSI', ?, ?, ?, ?, ?)",
                )
                .bind(&table_id)
                .bind(&gsi.index_name)
                .bind(&index_id)
                .bind(&ks)
                .bind(&proj)
                .bind(gsi_status)
                .bind(&pt)
                .bind(&gsi_warm_json)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                gsi_ids.push(index_id);
            }
        }
        let mut lsi_ids: Vec<String> = Vec::new();
        if let Some(lsis) = &input.local_secondary_indexes {
            for lsi in lsis {
                let ks = serde_json::to_string(&lsi.key_schema)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let proj = serde_json::to_string(&lsi.projection)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    "INSERT INTO indexes \
                     (table_id, index_name, index_id, index_type, key_schema, projection, \
                      index_status, provisioned_throughput) \
                     VALUES (?, ?, ?, 'LSI', ?, ?, 'ACTIVE', NULL)",
                )
                .bind(&table_id)
                .bind(&lsi.index_name)
                .bind(&index_id)
                .bind(&ks)
                .bind(&proj)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                lsi_ids.push(index_id);
            }
        }

        // Vector indexes. A CreateTable's table is empty, so there is nothing to
        // backfill and no `backfilling` member is ever reported on this path.
        // The index's status tracks the TABLE's: measured against the service
        // (2026-08-21, eu-west-2, three runs polling at 250ms), an index created
        // with its table reports CREATING while the table is CREATING and
        // reaches ACTIVE in the same DescribeTable poll as the table, with no
        // observable gap in either direction. The control-plane worker flips
        // both in one pass; see `process_control_plane_transitions`.
        let mut vector_ids: Vec<String> = Vec::new();
        if let Some(vis) = &input.vector_indexes {
            for vi in vis {
                let vec_attr = serde_json::to_string(&vi.vector_attribute)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                // An empty SearchSchema is stored as absent: it means the same as
                // omitting the member, and the service never reports an empty
                // list. The request paths collapse it too; this covers a caller
                // that reaches the storage trait directly.
                let search_schema = vi
                    .search_schema_for_storage()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let proj = vi
                    .projection
                    .as_ref()
                    .map(serde_json::to_string)
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                    .ok_or_else(|| {
                        // Core validation requires Projection, so reaching here
                        // means the request bypassed validation rather than that
                        // the caller omitted it.
                        StorageError::Internal(
                            "vector index reached storage without a projection".to_owned(),
                        )
                    })?;
                let distance = extenddb_storage::vector_catalog::distance_function_token(
                    vi.distance_function,
                )?;
                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    "INSERT INTO vector_indexes \
                     (table_id, index_name, index_id, dimensions, distance_function, \
                      vector_attribute, search_schema, projection, index_status, backfilling) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)",
                )
                .bind(&table_id)
                .bind(&vi.index_name)
                .bind(&index_id)
                .bind(i64::from(vi.dimensions))
                .bind(&distance)
                .bind(&vec_attr)
                .bind(&search_schema)
                .bind(&proj)
                .bind(initial_status)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                vector_ids.push(index_id);
            }
        }

        // Tags.
        if let Some(tags) = &input.tags {
            for tag in tags {
                sqlx::query("INSERT INTO tags (resource_arn, tag_key, tag_value) VALUES (?, ?, ?)")
                    .bind(&table_arn)
                    .bind(&tag.key)
                    .bind(&tag.value)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
        }

        // Stream shards (same transaction — single file).
        let stream_label = match input
            .stream_specification
            .as_ref()
            .filter(|s| s.stream_enabled)
            .and_then(|s| s.stream_view_type)
        {
            Some(view_type) => Some(
                Self::init_stream_shards(
                    &mut tx,
                    account_id,
                    &input.table_name,
                    &table_id,
                    view_type,
                )
                .await?,
            ),
            None => None,
        };

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Data tables in a second transaction; clean up catalog on failure.
        let data_result = async {
            let mut data_tx = self
                .pool
                .begin_with("BEGIN IMMEDIATE")
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            Self::create_data_table(
                &mut data_tx,
                &table_id,
                &input.key_schema,
                &input.attribute_definitions,
            )
            .await?;
            if let Some(gsis) = &input.global_secondary_indexes {
                for (i, gsi) in gsis.iter().enumerate() {
                    Self::create_index_data_table(
                        &mut data_tx,
                        &gsi_ids[i],
                        &gsi.key_schema,
                        &input.attribute_definitions,
                        &input.key_schema,
                        &input.attribute_definitions,
                    )
                    .await?;
                }
            }
            if let Some(lsis) = &input.local_secondary_indexes {
                for (i, lsi) in lsis.iter().enumerate() {
                    Self::create_index_data_table(
                        &mut data_tx,
                        &lsi_ids[i],
                        &lsi.key_schema,
                        &input.attribute_definitions,
                        &input.key_schema,
                        &input.attribute_definitions,
                    )
                    .await?;
                }
            }
            if input.vector_indexes.is_some() {
                for index_id in &vector_ids {
                    Self::create_vector_data_table(
                        &mut data_tx,
                        &table_id,
                        index_id,
                        &input.key_schema,
                        &input.attribute_definitions,
                    )
                    .await?;
                }
            }
            data_tx
                .commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok::<(), StorageError>(())
        }
        .await;

        if let Err(e) = data_result {
            tracing::error!(
                "Failed to create data tables for '{}', cleaning up catalog: {e}",
                input.table_name
            );
            // The shards no longer cascade from the table row.
            let _ = sqlx::query("DELETE FROM stream_shards WHERE table_id = ?")
                .bind(&table_id)
                .execute(&self.pool)
                .await;
            let _ = sqlx::query("DELETE FROM tables WHERE account_id = ? AND table_name = ?")
                .bind(account_id)
                .bind(&input.table_name)
                .execute(&self.pool)
                .await;
            return Err(e);
        }

        self.control_plane_notify.notify_one();

        // Build the response from in-scope data (avoids a post-commit read race).
        let (rcu, wcu) = input.provisioned_throughput.as_ref().map_or((0, 0), |pt| {
            (pt.read_capacity_units, pt.write_capacity_units)
        });

        let gsis = input.global_secondary_indexes.as_ref().map(|gs| {
            gs.iter()
                .zip(gsi_warm_records)
                .map(|(g, warm)| GsiDescription {
                    index_name: g.index_name.clone(),
                    key_schema: g.key_schema.clone(),
                    projection: g.projection.clone(),
                    index_status: gsi_status.to_owned(),
                    provisioned_throughput: Some(ProvisionedThroughputDescription {
                        read_capacity_units: g
                            .provisioned_throughput
                            .as_ref()
                            .map_or(0, |pt| pt.read_capacity_units),
                        write_capacity_units: g
                            .provisioned_throughput
                            .as_ref()
                            .map_or(0, |pt| pt.write_capacity_units),
                        number_of_decreases_today: 0,
                        last_increase_date_time: None,
                        last_decrease_date_time: None,
                    }),
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn(
                        &self.region,
                        account_id,
                        &input.table_name,
                        &g.index_name,
                    ),
                    warm_throughput: None,
                    warm_throughput_record: warm,
                })
                .collect()
        });
        let lsis = input.local_secondary_indexes.as_ref().map(|ls| {
            ls.iter()
                .map(|l| LsiDescription {
                    index_name: l.index_name.clone(),
                    key_schema: l.key_schema.clone(),
                    projection: l.projection.clone(),
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn(
                        &self.region,
                        account_id,
                        &input.table_name,
                        &l.index_name,
                    ),
                })
                .collect()
        });

        let billing_mode_summary = (billing_mode == BillingMode::PayPerRequest).then_some({
            BillingModeSummary {
                billing_mode: BillingMode::PayPerRequest,
                last_update_to_pay_per_request_date_time: Some(creation_epoch),
            }
        });
        let latest_stream_arn = stream_label
            .as_ref()
            .map(|label| stream_arn(&self.region, account_id, &input.table_name, label));
        let response_status = if initial_status == "ACTIVE" {
            TableStatus::Active
        } else {
            TableStatus::Creating
        };
        let vector_index_status = extenddb_storage::vector_catalog::index_status(initial_status)?;
        let sse_description = input.sse_specification.as_ref().and_then(|spec| {
            let enabled = spec
                .get("Enabled")
                .and_then(serde_json::Value::as_bool)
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

        // Echo the vector indexes we just created. Built from the request plus the
        // ids assigned above rather than re-read from the catalog, which would add
        // a round trip to say something already known. Each index has the table's
        // status, as its catalog row does, and no `backfilling` member.
        let vector_index_descs: Option<Vec<extenddb_core::types::VectorIndexDescription>> = input
            .vector_indexes
            .as_ref()
            .map(|vis| {
                vis.iter()
                    .map(|vi| extenddb_core::types::VectorIndexDescription {
                        index_name: vi.index_name.clone(),
                        vector_attribute: vi.vector_attribute.clone(),
                        dimensions: vi.dimensions,
                        search_schema: vi.search_schema_for_storage().map(<[_]>::to_vec),
                        distance_function: vi.distance_function,
                        index_status: vector_index_status,
                        backfilling: None,
                        index_size_bytes: 0,
                        item_count: 0,
                        index_arn: extenddb_storage::util::index_arn(
                            &self.region,
                            account_id,
                            &input.table_name,
                            &vi.index_name,
                        ),
                        projection: vi.projection.clone(),
                    })
                    .collect()
            })
            .filter(|v: &Vec<_>| !v.is_empty());

        Ok(TableDescription {
            restore_summary: None,
            table_name: input.table_name,
            key_schema: input.key_schema,
            attribute_definitions: input.attribute_definitions,
            table_status: response_status,
            creation_date_time: Some(creation_epoch),
            table_size_bytes: 0,
            item_count: 0,
            table_arn,
            table_id,
            provisioned_throughput: ProvisionedThroughputDescription {
                read_capacity_units: rcu,
                write_capacity_units: wcu,
                number_of_decreases_today: 0,
                last_increase_date_time: None,
                last_decrease_date_time: None,
            },
            billing_mode_summary,
            table_throughput_mode_summary: None,
            global_secondary_indexes: gsis,
            local_secondary_indexes: lsis,
            stream_specification: input.stream_specification,
            latest_stream_arn,
            latest_stream_label: stream_label,
            deletion_protection_enabled: deletion_protection,
            sse_description,
            table_class_summary: input
                .table_class
                .as_ref()
                .map(|tc| serde_json::json!({ "TableClass": tc })),
            on_demand_throughput: input.on_demand_throughput,
            // Derived by the engine from the record; see core.
            warm_throughput: None,
            warm_throughput_record: warm_record,
            // Every field is populated deliberately, with no `..Default::default()`
            // spread. This response is the complete description of what was just
            // created, so a new core field should break this site and force a
            // decision about whether create must report it, rather than silently
            // defaulting. Sites that legitimately opt out still use the spread.
            vector_indexes: vector_index_descs,
        })
    }
}
