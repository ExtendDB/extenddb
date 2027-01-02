// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `create_table` implementation for `PostgresEngine`.

use extenddb_core::types::{
    BillingMode, BillingModeSummary, CreateTableInput, GsiDescription, LsiDescription,
    ProvisionedThroughputDescription, SseDescription, SseType, TableDescription, TableStatus,
};
use extenddb_storage::backup_catalog::RestoreRegistrationRow;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{index_arn, stream_arn, table_arn, warm_throughput_record_for_create};

use crate::PostgresEngine;
use crate::catalog_json::to_catalog_json;

/// What a legacy restore target records about where it came from, written
/// in the same catalog transaction that creates it.
pub(crate) struct RestoreRegistration<'a> {
    pub(crate) backup_arn: &'a str,
    /// Reported as `RestoreSummary.SourceTableArn`.
    pub(crate) source_table_arn: &'a str,
    /// Reported as `RestoreSummary.RestoreDateTime`, epoch seconds: the value
    /// the engine passes (the source backup's creation time), not "now".
    pub(crate) restore_date_time: f64,
    /// The job claim's fencing token, written on the job record (RUNNING,
    /// `kind = legacy`) with the target.
    pub(crate) owner_generation: u64,
}

/// Which backup a restore target is registered from, and so which row its
/// registration locks: a legacy restore locks the `backups` row of the
/// in-catalog backup, a store-backed one the `backup_index` row (the lock
/// DeleteBackup's `start_backup_delete` takes). The two paths keep their own
/// locks: a legacy and a store-backed restore are of two different backups
/// and never meet, and a DeleteBackup of a `backup_index` row meets only
/// store-backed registrations.
pub(crate) enum RestoreSource<'a> {
    Legacy(&'a RestoreRegistration<'a>),
    Manifest(&'a RestoreRegistrationRow),
}

impl PostgresEngine {
    /// Core implementation of `create_table` (Fix #4: wrapped in a transaction).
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

    /// Create a restore target while holding its AVAILABLE source backup's row
    /// FOR UPDATE, refusing when a CREATING target of that backup exists, and
    /// record the provenance before the catalog transaction commits. A
    /// concurrent DeleteBackup or second restore of the backup therefore
    /// orders wholly before this transaction (and no target is created) or
    /// wholly after it (and sees a CREATING restore that is using the backup).
    pub(crate) async fn create_table_for_restore(
        &self,
        account_id: &str,
        input: CreateTableInput,
        registration: RestoreSource<'_>,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(account_id, input, true, Some(registration))
            .await
    }

    /// The error for a CreateTable or restore whose catalog insert hit the
    /// name's unique index. A restore (`for_restore`) into a name that is a
    /// CREATING restore target is `TableBeingRestored`, naming that target's
    /// source backup (the service: `TableInUseException`); any other taken
    /// name is `TableAlreadyExists`. Reads committed state through the pool,
    /// because the failed insert aborted the caller's transaction.
    pub(crate) async fn name_taken_error(
        &self,
        account_id: &str,
        table_name: &str,
        for_restore: bool,
    ) -> StorageError {
        if for_restore && let Some(backup_arn) = self.restoring_into(account_id, table_name).await {
            return StorageError::TableBeingRestored {
                table_name: table_name.to_owned(),
                backup_arn,
            };
        }
        StorageError::TableAlreadyExists(table_name.to_owned())
    }

    /// The source backup of the CREATING restore target named `table_name`,
    /// if the name is one. A read failure is reported as "not one": the
    /// caller is already producing an error for the taken name.
    pub(crate) async fn restoring_into(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Option<String> {
        sqlx::query_scalar(
            "SELECT r.source_backup_arn FROM tables t \
             JOIN table_restores r ON r.table_id = t.table_id \
             WHERE t.account_id = $1 AND t.table_name = $2 AND t.table_status = 'CREATING'",
        )
        .bind(account_id)
        .bind(table_name)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten()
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
        let table_id = uuid::Uuid::new_v4().to_string();
        let table_arn = table_arn(&self.region, account_id, &input.table_name);
        let billing_mode = input.billing_mode.unwrap_or(BillingMode::Provisioned);
        let key_schema_json = to_catalog_json(&input.key_schema)?;
        let attr_defs_json = to_catalog_json(&input.attribute_definitions)?;
        let billing_str = match billing_mode {
            BillingMode::Provisioned => "PROVISIONED",
            BillingMode::PayPerRequest => "PAY_PER_REQUEST",
        };
        // Fix #7: Use serde_json::to_value directly instead of redundant closures
        let pt_json = input
            .provisioned_throughput
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let stream_json = input
            .stream_specification
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let deletion_protection = input.deletion_protection_enabled.unwrap_or(false);
        let sse_spec_json = input.sse_specification.clone();
        let on_demand_json = input
            .on_demand_throughput
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        match &restore {
            Some(RestoreSource::Legacy(RestoreRegistration { backup_arn, .. })) => {
                // FOR UPDATE, not FOR SHARE: two restores of one backup must not
                // both pass the CREATING-target check below, so they serialize on
                // the backup row (DeleteBackup locks it the same way).
                let available: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM backups WHERE backup_arn = $1 AND account_id = $2 \
                     AND backup_status = 'AVAILABLE' FOR UPDATE",
                )
                .bind(backup_arn)
                .bind(account_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                if available.is_none() {
                    return Err(StorageError::Validation(format!(
                        "Backup not found: {backup_arn}"
                    )));
                }
                // One restore of a backup at a time, as the service: while a
                // target restored from it is CREATING the backup is in use. Same
                // predicate as DeleteBackup's.
                if let Some(table) =
                    crate::backup_catalog::creating_restore_target(&mut *tx, backup_arn).await?
                {
                    return Err(crate::backup_catalog::backup_in_use(&table, backup_arn));
                }
            }
            Some(RestoreSource::Manifest(registration)) => {
                // The `backup_index` row FOR UPDATE: the lock
                // `start_backup_delete` takes before its own in-use check, so
                // a DeleteBackup and this registration order wholly one
                // before the other, and two registrations of one backup
                // serialize on the row before the CREATING-target check.
                let status: Option<String> = sqlx::query_scalar(
                    "SELECT status FROM backup_index WHERE account_id = $1 AND backup_id = $2 \
                     FOR UPDATE",
                )
                .bind(account_id)
                .bind(&registration.backup.backup_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                if status.as_deref() != Some("AVAILABLE") {
                    return Err(extenddb_storage::backup_catalog::backup_not_found(
                        &registration.backup.backup_arn,
                    ));
                }
                if let Some(table) = crate::backup_catalog::creating_restore_target(
                    &mut *tx,
                    &registration.backup.backup_arn,
                )
                .await?
                {
                    return Err(crate::backup_catalog::backup_in_use(
                        &table,
                        &registration.backup.backup_arn,
                    ));
                }
            }
            None => {}
        }

        // WarmThroughput as sent, reported back and acted on by nothing (see
        // catalog migration 9, `0009_warm_throughput.sql`). UPDATING for the
        // same delay the CREATING to ACTIVE flip takes.
        let delay_secs = Self::control_plane_delay_secs(&mut tx).await?;
        let warm_record =
            warm_throughput_record_for_create(input.warm_throughput.as_ref(), delay_secs);
        let warm_json = warm_record
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Insert table metadata, returning creation timestamp and actual status.
        // Use PG error code 23505 for robust duplicate detection instead of string matching.
        // H-5: Insert as CREATING with a scheduled transition to ACTIVE,
        // or directly as ACTIVE when control_plane_delay_seconds=0 (no async
        // transition needed). This lets external test suites that don't call
        // waitForActive() work correctly.
        let inserted: Result<(f64, String), sqlx::Error> = sqlx::query_as(
            r"WITH delay AS (
                SELECT COALESCE(
                  (SELECT value::FLOAT8 FROM settings WHERE key = 'control_plane_delay_seconds'), $15
                ) AS secs
              )
              INSERT INTO tables
               (account_id, table_name, key_schema, attribute_definitions, billing_mode,
                provisioned_throughput, stream_specification, table_status,
                creation_date_time, table_arn, table_id, deletion_protection_enabled,
                status_transition_at, table_class, sse_specification, on_demand_throughput,
                warm_throughput)
               VALUES ($1, $2, $3, $4, $5, $6, $7,
                CASE WHEN $14 THEN 'CREATING'
                     WHEN (SELECT secs FROM delay) = 0
                     THEN 'ACTIVE' ELSE 'CREATING' END,
                NOW(), $8, $9, $10,
                CASE WHEN $14 THEN NULL
                     WHEN (SELECT secs FROM delay) = 0
                     THEN NULL
                     ELSE NOW() + make_interval(secs => (SELECT secs FROM delay))
                END,
                $11, $12, $13, $16)
               RETURNING EXTRACT(EPOCH FROM date_trunc('milliseconds', creation_date_time))::FLOAT8,
                 table_status",
        )
        .bind(account_id)
        .bind(&input.table_name)
        .bind(&key_schema_json)
        .bind(&attr_defs_json)
        .bind(billing_str)
        .bind(&pt_json)
        .bind(&stream_json)
        .bind(&table_arn)
        .bind(&table_id)
        .bind(deletion_protection)
        .bind(&input.table_class)
        .bind(&sse_spec_json)
        .bind(&on_demand_json)
        .bind(defer_active)
        .bind(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS)
        .bind(&warm_json)
        .fetch_one(&mut *tx)
        .await;
        let (creation_epoch, actual_status): (f64, String) = match inserted {
            Ok(row) => row,
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
                // The transaction is aborted by the failed insert; the
                // committed state of the taken name is read through the pool.
                return Err(self
                    .name_taken_error(account_id, &input.table_name, restore.is_some())
                    .await);
            }
            Err(e) => return Err(StorageError::Internal(e.to_string())),
        };

        // The job record: RUNNING under the claim's generation, with a
        // heartbeat on the catalog's clock, so no CREATING target ever
        // exists without an owned record. `now()` is this transaction's
        // start, not the insert's instant: a registration that waited on the
        // `backup_index` row's lock above commits a heartbeat that old, and
        // the data DDL after the commit adds to the age the engine's first
        // beat (sent before the registration's reply) then refreshes.
        match &restore {
            Some(RestoreSource::Legacy(r)) => {
                sqlx::query(
                    "INSERT INTO table_restores \
                     (table_id, source_backup_arn, source_table_arn, restore_date_time, \
                      status, kind, owner_generation, heartbeat_at) \
                     VALUES ($1, $2, $3, to_timestamp($4), 'RUNNING', 'legacy', $5, now())",
                )
                .bind(&table_id)
                .bind(r.backup_arn)
                .bind(r.source_table_arn)
                .bind(r.restore_date_time)
                .bind(crate::backup_engine::generation_column(r.owner_generation))
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Some(RestoreSource::Manifest(r)) => {
                sqlx::query(
                    "INSERT INTO table_restores \
                     (table_id, source_backup_arn, source_table_arn, restore_date_time, \
                      status, kind, store_kind, store_root, store_id, spool_host, \
                      owner_generation, heartbeat_at) \
                     VALUES ($1, $2, $3, to_timestamp($4), 'RUNNING', 'manifest', $5, $6, $7, \
                      $8, $9, now())",
                )
                .bind(&table_id)
                .bind(&r.backup.backup_arn)
                .bind(&r.source_table_arn)
                .bind(r.restore_date_time)
                .bind(r.store.store_kind.as_str())
                .bind(&r.store.store_root)
                .bind(&r.store.store_id)
                .bind(r.spool_host.as_deref())
                .bind(crate::backup_engine::generation_column(r.owner_generation))
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            None => {}
        }

        // Insert GSI metadata
        // F-1: Store full ProvisionedThroughputDescription (not the input
        // ProvisionedThroughput) so DescribeTable can deserialize it without
        // failing on the missing NumberOfDecreasesToday field.
        //
        // A GSI that CreateTable creates has the table's status, and becomes
        // ACTIVE with the table in `activate_due_tables`: the service reports
        // it CREATING until the table is ACTIVE. A restore target's GSIs are
        // written ACTIVE; `activate_restore_target` activates any that is not.
        let gsi_status = if defer_active {
            "ACTIVE"
        } else {
            actual_status.as_str()
        };
        let mut gsi_index_ids: Vec<String> = Vec::new();
        let mut gsi_warm_records = Vec::new();
        if let Some(gsis) = &input.global_secondary_indexes {
            for gsi in gsis {
                let gsi_warm =
                    warm_throughput_record_for_create(gsi.warm_throughput.as_ref(), delay_secs);
                let gsi_warm_json = gsi_warm
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                gsi_warm_records.push(gsi_warm);
                let gsi_ks = to_catalog_json(&gsi.key_schema)?;
                let gsi_proj = to_catalog_json(&gsi.projection)?;
                let gsi_pt = gsi
                    .provisioned_throughput
                    .as_ref()
                    .map(|pt| {
                        serde_json::to_value(ProvisionedThroughputDescription {
                            read_capacity_units: pt.read_capacity_units,
                            write_capacity_units: pt.write_capacity_units,
                            number_of_decreases_today: 0,
                            last_increase_date_time: None,
                            last_decrease_date_time: None,
                        })
                    })
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    r"INSERT INTO indexes
                       (table_id, index_name, index_id, index_type, key_schema, projection,
                        index_status, provisioned_throughput, warm_throughput)
                       VALUES ($1, $2, $3, 'GSI', $4, $5, $8, $6, $7)",
                )
                .bind(&table_id)
                .bind(&gsi.index_name)
                .bind(&index_id)
                .bind(&gsi_ks)
                .bind(&gsi_proj)
                .bind(&gsi_pt)
                .bind(&gsi_warm_json)
                .bind(gsi_status)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                gsi_index_ids.push(index_id);
            }
        }

        // Insert LSI metadata
        let mut lsi_index_ids: Vec<String> = Vec::new();
        if let Some(lsis) = &input.local_secondary_indexes {
            for lsi in lsis {
                let lsi_ks = to_catalog_json(&lsi.key_schema)?;
                let lsi_proj = to_catalog_json(&lsi.projection)?;

                let index_id = uuid::Uuid::new_v4().to_string();
                sqlx::query(
                    r"INSERT INTO indexes
                       (table_id, index_name, index_id, index_type, key_schema, projection,
                        index_status, provisioned_throughput)
                       VALUES ($1, $2, $3, 'LSI', $4, $5, 'ACTIVE', NULL)",
                )
                .bind(&table_id)
                .bind(&lsi.index_name)
                .bind(&index_id)
                .bind(&lsi_ks)
                .bind(&lsi_proj)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                lsi_index_ids.push(index_id);
            }
        }

        // Collected because each id names a data table, created after the catalog
        // commit in the same order the rows were written.
        let mut vector_index_ids: Vec<String> = Vec::new();
        // Insert vector index metadata. A CreateTable's table is empty, so there
        // is nothing to backfill and the index has no `backfilling` member. It
        // starts in the table's status and becomes ACTIVE with the table, in the
        // same statement (`activate_due_tables`) or, for a restore, in the same
        // transaction (`activate_restore_target`): the service reports an index
        // created with its table CREATING until the table is ACTIVE, and the index
        // of a restore target with no `IndexStatus`, which the engine removes from
        // the answers (measured in us-east-1 on 2026-12-12). The UpdateTable path
        // is the one that drives a build.
        if let Some(vis) = &input.vector_indexes {
            // Confirm pgvector is still there before recording an index whose
            // storage depends on it, closing the window between the startup probe
            // and now.
            //
            // The invariant this gives is narrower than "storage never records a
            // vector index it cannot back", and the difference is worth stating:
            // the check runs only where the startup probe said the extension was
            // present, so storage relies on the engine having already refused
            // vector indexes on a backend that reports no capability. The
            // alternative, probing unconditionally, is one round trip on a
            // CreateTable that carries vector indexes and would be strictly
            // safer here; it was not taken because it would make the
            // control-plane tests require the extension, and they would then skip
            // on any server without the package, including the plain PostgreSQL
            // job in CI. Losing that coverage costs more than the invariant gains
            // while no path can reach storage without passing the engine gate
            // first. That dependency is itself pinned rather than assumed: the
            // wire refusal suite runs with EXTENDDB_EXPECT_VECTORS=0 in two CI
            // jobs, so a regression that let a vector request past the gate fails
            // there before it could reach this un-probed path.
            if self.vector_capable {
                crate::vector::ensure_vector_extension_present(&self.data_pool).await?;
            }
            for vi in vis {
                let vec_attr = to_catalog_json(&vi.vector_attribute)?;
                // The request paths already collapse an empty SearchSchema, so
                // this is for a caller that reaches the storage trait directly.
                // Same core rule either way, so the two cannot drift.
                let search_schema = vi
                    .search_schema_for_storage()
                    .map(to_catalog_json)
                    .transpose()?;
                let proj = vi
                    .projection
                    .as_ref()
                    .map(to_catalog_json)
                    .transpose()?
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
                    r"INSERT INTO vector_indexes
                       (table_id, index_name, index_id, dimensions, distance_function,
                        vector_attribute, search_schema, projection, index_status, backfilling)
                       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULL)",
                )
                .bind(&table_id)
                .bind(&vi.index_name)
                .bind(&index_id)
                .bind(i32::try_from(vi.dimensions).map_err(|_| {
                    StorageError::Internal(format!(
                        "vector dimensions out of range: {}",
                        vi.dimensions
                    ))
                })?)
                .bind(&distance)
                .bind(&vec_attr)
                .bind(&search_schema)
                .bind(&proj)
                .bind(&actual_status)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                vector_index_ids.push(index_id);
            }
        }

        // Insert tags
        if let Some(tags) = &input.tags {
            for tag in tags {
                sqlx::query(
                    "INSERT INTO tags (resource_arn, tag_key, tag_value) VALUES ($1, $2, $3)",
                )
                .bind(&table_arn)
                .bind(&tag.key)
                .bind(&tag.value)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
        }

        // Create the per-DynamoDB-table data table for item storage.
        // P54 Bug 1: Data tables live in the data database, not the catalog.
        // Commit catalog metadata first, then create data tables on data_pool.
        // If data DDL fails, the catalog entry is cleaned up (see below).

        // Initialize stream shards and label if streams are enabled on this
        // table. The shards exist no later than the label is visible: on a
        // shared database they go in this transaction, as `stream_shards` has
        // a foreign key to `tables` there; on a separate data database they
        // commit there before this transaction does.
        let stream_label = match input
            .stream_specification
            .as_ref()
            .filter(|s| s.stream_enabled)
            .and_then(|s| s.stream_view_type)
        {
            Some(view_type) => {
                let label =
                    Self::set_new_stream_label(&mut tx, account_id, &input.table_name).await?;
                if self.shared_data_pool {
                    Self::insert_stream_shards_in(&mut tx, &table_id, &label, view_type).await?;
                } else {
                    Self::insert_stream_shards(&self.data_pool, &table_id, &label, view_type)
                        .await?;
                }
                Some(label)
            }
            None => None,
        };

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // P54 Bug 1: Create data tables on the data pool after catalog commit.
        let data_ddl_result = async {
            let mut data_tx = self
                .data_pool
                .begin()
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
                        &gsi_index_ids[i],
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
                        &lsi_index_ids[i],
                        &lsi.key_schema,
                        &input.attribute_definitions,
                        &input.key_schema,
                        &input.attribute_definitions,
                    )
                    .await?;
                }
            }

            if let Some(vis) = &input.vector_indexes {
                for (i, vi) in vis.iter().enumerate() {
                    Self::create_vector_data_table(
                        &mut data_tx,
                        &vector_index_ids[i],
                        vi.dimensions,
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

        if let Err(e) = data_ddl_result {
            // Data table creation failed. Clean up the catalog entry so the
            // table name is not permanently stuck in CREATING state.
            tracing::error!(
                "Failed to create data tables for '{}', cleaning up catalog: {e}",
                input.table_name,
            );
            let _ = sqlx::query("DELETE FROM tables WHERE account_id = $1 AND table_name = $2")
                .bind(account_id)
                .bind(&input.table_name)
                .execute(&self.pool)
                .await;
            // On a shared database the foreign key's cascade removes the shards.
            if stream_label.is_some() && !self.shared_data_pool {
                let _ = sqlx::query("DELETE FROM stream_shards WHERE table_id = $1")
                    .bind(&table_id)
                    .execute(&self.data_pool)
                    .await;
            }
            return Err(e);
        }

        // F-3: Wake the control plane poller so it processes the CREATING →
        // ACTIVE transition without waiting for the idle timeout.
        // If the server crashes between commit and notify, the 60s defensive
        // sweep recovers the transition.
        self.control_plane_notify.notify_one();

        // Build response from in-scope data — avoids post-commit read race
        // (another request could delete the table between commit and read).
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

        let billing_mode_summary = if billing_mode == BillingMode::PayPerRequest {
            Some(BillingModeSummary {
                billing_mode: BillingMode::PayPerRequest,
                last_update_to_pay_per_request_date_time: Some(creation_epoch),
            })
        } else {
            None
        };

        let latest_stream_arn = stream_label
            .as_ref()
            .map(|label| stream_arn(&self.region, account_id, &input.table_name, label));

        let response_status = if actual_status == "ACTIVE" {
            TableStatus::Active
        } else {
            TableStatus::Creating
        };
        let vector_index_status = extenddb_storage::vector_catalog::index_status(&actual_status)?;

        // Echo the vector indexes just created. Built from the request rather
        // than re-read from the catalog, which would add a round trip to say
        // something already known. Each index has the table's status, as its
        // catalog row does, and no `backfilling` member.
        let vector_index_descs: Option<Vec<extenddb_core::types::VectorIndexDescription>> = input
            .vector_indexes
            .as_ref()
            .map(|vis| {
                vis.iter()
                    .map(|vi| extenddb_core::types::VectorIndexDescription {
                        index_name: vi.index_name.clone(),
                        vector_attribute: vi.vector_attribute.clone(),
                        dimensions: vi.dimensions,
                        // Normalised the same way the catalog row is, so the echo
                        // and a later describe report the same thing.
                        search_schema: vi.search_schema_for_storage().map(<[_]>::to_vec),
                        distance_function: vi.distance_function,
                        index_status: vector_index_status,
                        backfilling: None,
                        index_size_bytes: 0,
                        item_count: 0,
                        index_arn: index_arn(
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
            deletion_protection_enabled: input.deletion_protection_enabled.unwrap_or(false),
            sse_description: input.sse_specification.as_ref().and_then(|spec| {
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
            table_class_summary: input
                .table_class
                .as_ref()
                .map(|tc| serde_json::json!({ "TableClass": tc })),
            on_demand_throughput: input.on_demand_throughput,
            // Derived by the engine from the record; see core.
            warm_throughput: None,
            warm_throughput_record: warm_record,
            // Every field is populated deliberately, with no
            // `..Default::default()` spread. This response is the complete
            // description of what was just created, so a new core field should
            // break this site and force a decision about whether create must
            // report it, rather than silently defaulting.
            vector_indexes: vector_index_descs,
            // A freshly created table was not restored from anything: the
            // service reports no RestoreSummary member on it. See the field's
            // measured provenance on `TableDescription`.
            restore_summary: None,
            deleting_since: None,
        })
    }
}
