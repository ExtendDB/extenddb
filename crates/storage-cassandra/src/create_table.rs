// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `create_table` implementation for `CassandraEngine`.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use cdrs_tokio::types::value::Value;
use extenddb_core::types::{
    BillingMode, BillingModeSummary, CreateTableInput, GsiDescription, LsiDescription,
    ProvisionedThroughputDescription, RestoreSummary, SseDescription, SseType, TableDescription,
    TableStatus,
};
use extenddb_storage::backup_catalog::{RestoreKind, StoreIdentity};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    index_arn, stream_arn, table_arn, warm_throughput_record_for_create,
    warm_throughput_record_json,
};

use crate::CassandraEngine;
use crate::backup_engine::JobHeartbeat;

impl CassandraEngine {
    /// Initialize stream shards for a table atomically.
    ///
    /// Sets `catalog.tables.stream_label` with an LWT, then writes the four
    /// shard rows of the new stream into the account keyspace in one LOGGED
    /// BATCH, each starting at zero. Returns the stream label.
    pub(crate) async fn init_stream_shards(
        &self,
        account_id: &str,
        table_name: &str,
        account_keyspace: &str,
        table_id: &str,
        view_type: extenddb_core::types::StreamViewType,
    ) -> Result<String, StorageError> {
        let label = extenddb_storage::stream_lineage::next_stream_label(None);
        let catalog_keyspace = self.catalog_keyspace();

        // Update stream_label via LWT to avoid mixing plain/LWT writes on the
        // tables row (which was created with IF NOT EXISTS). See ADR-0021.
        let update_label_cql = format!(
            "UPDATE {catalog_keyspace}.tables SET stream_label = ? \
             WHERE account_id = ? AND table_name = ? IF EXISTS"
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &update_label_cql,
            cdrs_tokio::query_values!(label.as_str(), account_id, table_name),
        )
        .await
        .map_err(|e| {
            tracing::error!("init_stream_shards update stream_label: {e}");
            StorageError::Internal(format!("Failed to update stream_label: {e}"))
        })?;
        if !crate::cassandra_util::lwt_applied(&result)? {
            return Err(StorageError::TableNotFound(table_name.to_owned()));
        }

        let starts = vec![
            crate::stream_util::ZERO_SEQUENCE.to_owned();
            extenddb_storage::stream_lineage::SHARDS_PER_STREAM as usize
        ];
        if let Err(e) = self
            .insert_stream_shards(account_keyspace, table_id, &label, view_type, &starts)
            .await
        {
            // Clear the label so ListStreams does not report a stream with no shards.
            let clear_cql = format!(
                "UPDATE {catalog_keyspace}.tables SET stream_label = null \
                 WHERE account_id = ? AND table_name = ? IF stream_label = ?"
            );
            let _ = crate::cassandra_util::query_lwt(
                &self.session,
                &clear_cql,
                cdrs_tokio::query_values!(account_id, table_name, label.as_str()),
            )
            .await;
            return Err(e);
        }

        Ok(label)
    }

    /// Core implementation of `create_table` with the normal control-plane transition.
    pub(crate) async fn create_table_impl(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(account_id, input, None)
            .await
            .map(|(description, _)| description)
    }

    /// Create a restore target: CREATING, with no generic transition deadline,
    /// carrying the restore registration and its job record (RUNNING, kind
    /// legacy, the claim's generation, a fresh heartbeat) in the one
    /// `INSERT ... IF NOT EXISTS`, so no crash leaves a CREATING target
    /// without a job record. Only the restore copy (which activates it) or
    /// the reconciler (which removes it once its heartbeat is stale) moves it
    /// out of CREATING. Returns the target's heartbeat, started right after
    /// the row insert; dropping it stops it.
    pub(crate) async fn create_table_for_restore_impl(
        &self,
        account_id: &str,
        input: CreateTableInput,
        restore: &RestoreTargetColumns,
    ) -> Result<(TableDescription, JobHeartbeat), StorageError> {
        let (description, heartbeat) = self
            .create_table_impl_inner(account_id, input, Some(restore))
            .await?;
        let heartbeat = heartbeat.ok_or_else(|| {
            StorageError::Internal("restore target created without a heartbeat".to_owned())
        })?;
        Ok((description, heartbeat))
    }

    /// Create a store-backed (manifest) restore target: CREATING, carrying
    /// the `restore_kind = 'manifest'` job record and the store columns in
    /// the one `INSERT ... IF NOT EXISTS`. No self-managed [`JobHeartbeat`]
    /// is started: the engine owns the manifest restore's heartbeat through
    /// the [`extenddb_storage::backup_catalog::JobClaim`] this registration
    /// returns. The target's DDL that follows the insert is bounded by a
    /// few schema statements and the schema agreement wait after them
    /// ([`crate::migrations::AGREEMENT_TIMEOUT`], and the version reads of
    /// its last round, up to [`crate::migrations::REQUEST_TIMEOUT`] per live
    /// node), inside the engine's registration timeout.
    pub(crate) async fn create_table_for_restore_manifest(
        &self,
        account_id: &str,
        input: CreateTableInput,
        restore: &RestoreTargetColumns,
    ) -> Result<TableDescription, StorageError> {
        let (description, _heartbeat) = self
            .create_table_impl_inner(account_id, input, Some(restore))
            .await?;
        Ok(description)
    }

    async fn create_table_impl_inner(
        &self,
        account_id: &str,
        input: CreateTableInput,
        restore: Option<&RestoreTargetColumns>,
    ) -> Result<(TableDescription, Option<JobHeartbeat>), StorageError> {
        let schedule_activation = restore.is_none();
        Self::validate_account_id(account_id)?;
        let input = extenddb_storage::stream_lineage::without_disabled_specification(input);

        let table_id =
            restore.map_or_else(|| uuid::Uuid::new_v4().to_string(), |r| r.table_id.clone());
        let table_arn = table_arn(&self.region, account_id, &input.table_name);
        let billing_mode = input.billing_mode.unwrap_or(BillingMode::Provisioned);

        // Serialize key_schema and attribute_definitions to JSON
        let key_schema_json = serde_json::to_value(&input.key_schema)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let attr_defs_json = serde_json::to_value(&input.attribute_definitions)
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let billing_str = match billing_mode {
            BillingMode::Provisioned => "PROVISIONED",
            BillingMode::PayPerRequest => "PAY_PER_REQUEST",
        };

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

        let table_class_str = input.table_class.clone();
        let sse_json = input
            .sse_specification
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let on_demand_json = input
            .on_demand_throughput
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Read control_plane_delay_seconds from settings
        let catalog_keyspace = self.catalog_keyspace();
        let delay_query = format!("SELECT value FROM {catalog_keyspace}.settings WHERE key = ?");
        let delay_seconds: f64 = self
            .session
            .run(
                Stmt::Read,
                &delay_query,
                cdrs_tokio::query_values!("control_plane_delay_seconds"),
            )
            .await
            .ok()
            .and_then(|frame| frame.response_body().ok())
            .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
            .and_then(|rows| rows.first().cloned())
            .and_then(|row| {
                use cdrs_tokio::types::IntoRustByName;
                let value: String = row.get_r_by_name("value").ok()?;
                value.parse::<f64>().ok()
            })
            .unwrap_or(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS);

        // Every table is inserted CREATING. Restore targets have no generic
        // transition deadline; only the restore path may publish them after
        // payload verification. Any other row is due `UNLOCKED_DDL_TIMEOUT`
        // (60 s) past the start plus the delay, so no poller round moves it
        // to ACTIVE while the DDL below runs, for up to those 60 s; after the
        // DDL and the agreement wait, CreateTable makes it due the delay
        // after that wait (#1606), so the DDL does not use up the delay
        // (#3146). If this server stops after the DDL and before that, the
        // poller still moves the row, once the nodes agree.
        #[allow(clippy::cast_possible_truncation)]
        let delay = chrono::Duration::milliseconds((delay_seconds * 1000.0) as i64);
        let unscheduled_ms =
            i64::try_from(crate::migrations::UNLOCKED_DDL_TIMEOUT.as_millis()).unwrap_or(i64::MAX);
        let status_transition_at = schedule_activation
            .then(|| (chrono::Utc::now() + delay).timestamp_millis() + unscheduled_ms);

        let creation_timestamp = chrono::Utc::now().timestamp_millis();

        // Ensure account keyspace exists
        let account_keyspace = self.account_keyspace(account_id);
        if !self.keyspace_exists(&account_keyspace).await? {
            return Err(StorageError::Internal(format!(
                "Account keyspace '{account_keyspace}' does not exist. Account must be provisioned first."
            )));
        }

        // Insert table metadata with LWT (IF NOT EXISTS). Every catalog this
        // release serves has the restore columns (catalog migrations 1 and 6
        // create them). Only a restore target has values for them, so only
        // its insert names them, and an ordinary table's row leaves them null.
        let mut columns = String::from(
            "account_id, table_name, table_id, table_arn, key_schema, \
             attribute_definitions, billing_mode, provisioned_throughput, stream_specification, \
             table_class, sse_specification, on_demand_throughput, \
             table_status, created_at, deletion_protection_enabled, status_transition_at",
        );
        let mut values = vec![
            Value::from(account_id),
            Value::from(input.table_name.as_str()),
            Value::from(table_id.as_str()),
            Value::from(table_arn.as_str()),
            Value::from(key_schema_json.to_string().as_str()),
            Value::from(attr_defs_json.to_string().as_str()),
            Value::from(billing_str),
            match pt_json.as_ref() {
                Some(v) => Value::from(v.to_string().as_str()),
                None => Value::NotSet,
            },
            match stream_json.as_ref() {
                Some(v) => Value::from(v.to_string().as_str()),
                None => Value::NotSet,
            },
            match table_class_str.as_deref() {
                Some(v) => Value::from(v),
                None => Value::NotSet,
            },
            match sse_json.as_ref() {
                Some(v) => Value::from(v.to_string().as_str()),
                None => Value::NotSet,
            },
            match on_demand_json.as_ref() {
                Some(v) => Value::from(v.to_string().as_str()),
                None => Value::NotSet,
            },
            Value::from("CREATING"),
            Value::from(creation_timestamp),
            Value::from(deletion_protection),
            Value::from(status_transition_at),
        ];
        // WarmThroughput as sent, reported back and acted on by nothing (see
        // catalog migration 9). UPDATING for the delay from the start of
        // CreateTable, while the table turns ACTIVE the delay after the
        // agreement wait (#3146). Named only when sent, so a table created
        // without it writes no null cell.
        let warm_record =
            warm_throughput_record_for_create(input.warm_throughput.as_ref(), delay_seconds);
        if let Some(record) = warm_record.as_ref() {
            columns.push_str(", warm_throughput");
            values.push(Value::from(warm_throughput_record_json(record)?.as_str()));
        }
        let mut placeholders = vec!["?"; values.len()];
        if let Some(r) = restore {
            // The job record: RUNNING under the claim's generation, the
            // restore kind, the heartbeat stamped on the coordinator's clock.
            columns.push_str(
                ", restore_source_backup_arn, restore_source_table_arn, restore_date_time, \
                 restore_status, restore_kind, restore_owner_generation, restore_heartbeat_at",
            );
            values.extend([
                Value::from(r.source_backup_arn.as_str()),
                Value::from(r.source_table_arn.as_str()),
                Value::from(r.restore_date_time_ms),
                Value::from("RUNNING"),
                Value::from(r.kind.as_str()),
                Value::from(crate::backup_catalog::generation_column(r.owner_generation)),
            ]);
            placeholders.extend(["?"; 6]);
            placeholders.push("toTimestamp(now())");
            // A store-backed restore records the store it reads and the
            // claimant's spool, so the reconciler can resume it.
            if let Some(store) = &r.store {
                columns.push_str(
                    ", restore_store_kind, restore_store_root, restore_store_id, \
                     restore_spool_host",
                );
                values.extend([
                    Value::from(store.store_kind.as_str()),
                    Value::from(store.store_root.as_str()),
                    Value::from(store.store_id.as_str()),
                    match r.spool_host.as_deref() {
                        Some(host) => Value::from(host),
                        None => Value::NotSet,
                    },
                ]);
                placeholders.extend(["?"; 4]);
            }
        }
        let placeholders = placeholders.join(", ");
        let insert_table_cql = format!(
            "INSERT INTO {catalog_keyspace}.tables ({columns}) VALUES ({placeholders}) IF NOT EXISTS"
        );

        let result = self
            .session
            .run(
                Stmt::Lwt,
                &insert_table_cql,
                cdrs_tokio::query::QueryValues::SimpleValues(values),
            )
            .await
            .map_err(|e| {
                tracing::error!("create_table insert table: {e}");
                StorageError::Internal(format!("Failed to insert table: {e}"))
            })?;

        // Check if LWT succeeded
        let body = result
            .response_body()
            .map_err(|e| StorageError::Internal(format!("Failed to get response body: {e}")))?;

        if let Some(rows) = body.into_rows()
            && let Some(row) = rows.first()
        {
            use cdrs_tokio::types::IntoRustByName;
            let applied: bool = row
                .get_r_by_name("[applied]")
                .map_err(|e| StorageError::Internal(format!("Failed to parse [applied]: {e}")))?;

            if !applied {
                // The refused insert's row carries the existing row's columns.
                // A restore into a name that is a CREATING restore target is
                // refused as such, naming that target's source backup (the
                // service answers TableInUseException); any other taken name
                // is TableAlreadyExists. An ordinary table's row has a null
                // restore column, which reads as "not a restore target".
                if restore.is_some() {
                    let status: Option<String> = row.get_by_name("table_status").ok().flatten();
                    let source: Option<String> =
                        row.get_by_name("restore_source_backup_arn").ok().flatten();
                    if let (Some("CREATING"), Some(backup_arn)) = (status.as_deref(), source) {
                        return Err(StorageError::TableBeingRestored {
                            table_name: input.table_name.clone(),
                            backup_arn,
                        });
                    }
                }
                return Err(StorageError::TableAlreadyExists(input.table_name.clone()));
            }
        }

        // A legacy restore target's heartbeat runs from here, before the DDL
        // below, and is dropped (stopped) on an error return. A store-backed
        // (manifest) restore target has no self-managed heartbeat: the engine
        // heartbeats it through the claim the registration returns.
        let heartbeat = restore.filter(|r| r.kind == RestoreKind::Legacy).map(|r| {
            self.start_restore_heartbeat(
                account_id,
                &input.table_name,
                &r.table_id,
                r.owner_generation,
            )
        });

        // Insert GSI metadata
        let mut gsi_index_ids: Vec<String> = Vec::new();
        let mut gsi_warm_records = Vec::new();
        if let Some(gsis) = &input.global_secondary_indexes {
            for gsi in gsis {
                let gsi_ks = serde_json::to_value(&gsi.key_schema)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let gsi_proj = serde_json::to_value(&gsi.projection)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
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
                let gsi_warm =
                    warm_throughput_record_for_create(gsi.warm_throughput.as_ref(), delay_seconds);
                let mut index_values = vec![
                    Value::from(table_id.as_str()),
                    Value::from(gsi.index_name.as_str()),
                    Value::from(index_id.as_str()),
                    Value::from(gsi_ks.to_string().as_str()),
                    Value::from(gsi_proj.to_string().as_str()),
                    match gsi_pt.as_ref() {
                        Some(v) => Value::from(v.to_string().as_str()),
                        None => Value::NotSet,
                    },
                ];
                // Named only when sent; see the table insert above.
                let (warm_column, warm_placeholder) = match gsi_warm.as_ref() {
                    Some(record) => {
                        index_values
                            .push(Value::from(warm_throughput_record_json(record)?.as_str()));
                        (", warm_throughput", ", ?")
                    }
                    None => ("", ""),
                };
                gsi_warm_records.push(gsi_warm);
                let insert_index_cql = format!(
                    "INSERT INTO {catalog_keyspace}.indexes (table_id, index_name, index_id, index_type, \
                     key_schema, projection, index_status, provisioned_throughput{warm_column}) \
                     VALUES (?, ?, ?, 'GSI', ?, ?, 'ACTIVE', ?{warm_placeholder})"
                );

                self.session
                    .run(
                        Stmt::Write,
                        &insert_index_cql,
                        cdrs_tokio::query::QueryValues::SimpleValues(index_values),
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!("create_table insert GSI: {e}");
                        StorageError::Internal(format!("Failed to insert GSI: {e}"))
                    })?;

                gsi_index_ids.push(index_id);
            }
        }

        // Insert LSI metadata
        let mut lsi_index_ids: Vec<String> = Vec::new();
        if let Some(lsis) = &input.local_secondary_indexes {
            for lsi in lsis {
                let lsi_ks = serde_json::to_value(&lsi.key_schema)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let lsi_proj = serde_json::to_value(&lsi.projection)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                let index_id = uuid::Uuid::new_v4().to_string();
                let insert_index_cql = format!(
                    "INSERT INTO {catalog_keyspace}.indexes (table_id, index_name, index_id, index_type, \
                     key_schema, projection, index_status, provisioned_throughput) \
                     VALUES (?, ?, ?, 'LSI', ?, ?, 'ACTIVE', ?)"
                );

                self.session
                    .run(
                        Stmt::Write,
                        &insert_index_cql,
                        cdrs_tokio::query::QueryValues::SimpleValues(vec![
                            Value::from(table_id.as_str()),
                            Value::from(lsi.index_name.as_str()),
                            Value::from(index_id.as_str()),
                            Value::from(lsi_ks.to_string().as_str()),
                            Value::from(lsi_proj.to_string().as_str()),
                            Value::NotSet,
                        ]),
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!("create_table insert LSI: {e}");
                        StorageError::Internal(format!("Failed to insert LSI: {e}"))
                    })?;

                lsi_index_ids.push(index_id);
            }
        }

        // Insert tags
        if let Some(tags) = &input.tags {
            for tag in tags {
                let insert_tag_cql = format!(
                    "INSERT INTO {catalog_keyspace}.tags (resource_arn, tag_key, tag_value) VALUES (?, ?, ?)"
                );

                self.session
                    .run(
                        Stmt::Write,
                        &insert_tag_cql,
                        cdrs_tokio::query_values!(
                            table_arn.as_str(),
                            tag.key.as_str(),
                            tag.value.as_str()
                        ),
                    )
                    .await
                    .map_err(|e| StorageError::Internal(format!("Failed to insert tag: {e}")))?;
            }
        }

        // Initialize stream shards (if enabled)
        let stream_label: Option<String> = match input
            .stream_specification
            .as_ref()
            .filter(|s| s.stream_enabled)
            .and_then(|s| s.stream_view_type)
        {
            Some(view_type) => Some(
                self.init_stream_shards(
                    account_id,
                    &input.table_name,
                    &account_keyspace,
                    &table_id,
                    view_type,
                )
                .await?,
            ),
            None => None,
        };

        // Create data table in account keyspace
        self.create_data_table(
            &account_keyspace,
            &table_id,
            &input.key_schema,
            &input.attribute_definitions,
        )
        .await?;

        crate::test_hooks::create_table_before_agreement(account_id).await;

        // Create GSI data tables
        if let Some(gsis) = &input.global_secondary_indexes {
            for (i, gsi) in gsis.iter().enumerate() {
                self.create_index_data_table(
                    &account_keyspace,
                    &gsi_index_ids[i],
                    &gsi.key_schema,
                    &input.attribute_definitions,
                    &input.key_schema,
                    &input.attribute_definitions,
                )
                .await?;
            }
        }

        // Create LSI data tables
        if let Some(lsis) = &input.local_secondary_indexes {
            for (i, lsi) in lsis.iter().enumerate() {
                self.create_index_data_table(
                    &account_keyspace,
                    &lsi_index_ids[i],
                    &lsi.key_schema,
                    &input.attribute_definitions,
                    &input.key_schema,
                    &input.attribute_definitions,
                )
                .await?;
            }
        }

        // A statement sent after this answer, or after the table is ACTIVE,
        // can reach any node, so every live node must have the tables above
        // first (#1606). With a delay of 0 the table is ACTIVE once they
        // agree. When they do not agree in time, the table stays CREATING
        // until a poller round finds them in agreement.
        let agreed = crate::test_hooks::control_plane_agreement(
            &self.keyspace_prefix,
            crate::migrations::wait_for_agreement(
                &self.session,
                crate::migrations::AGREEMENT_TIMEOUT,
            ),
        )
        .await
        .inspect_err(|e| tracing::warn!("CreateTable {}: {e}", input.table_name))
        .is_ok();
        let mut response_status = TableStatus::Creating;
        if schedule_activation {
            let activate = agreed && delay_seconds == 0.0;
            let (set, values) = if activate {
                (crate::worker_store::ACTIVATE, Vec::new())
            } else {
                let due = (chrono::Utc::now() + delay).timestamp_millis();
                ("status_transition_at = ?", vec![Value::from(due)])
            };
            // The tables exist, so CreateTable answers a failed write as a
            // write that did not apply. The row is then due 60 s past the
            // start plus the delay at the latest.
            let applied = self
                .update_creating_row(account_id, &input.table_name, &table_id, set, values)
                .await
                .inspect_err(|e| tracing::warn!("CreateTable {}: {e}", input.table_name))
                .unwrap_or(false);
            if !activate {
                self.control_plane_notify.notify_one();
            }
            if applied && activate {
                response_status = TableStatus::Active;
            } else if !applied
                && delay_seconds == 0.0
                && let Ok(current) = self
                    .build_table_description(account_id, &input.table_name)
                    .await
                && current.table_id == table_id
            {
                // With a delay of 0, a poller round can move the row to
                // ACTIVE first: answer with its status, as DescribeTable
                // does. With a delay, CreateTable answers CREATING, as
                // DynamoDB does.
                response_status = current.table_status;
            }
        }

        // Build and return TableDescription
        let (rcu, wcu) = input.provisioned_throughput.as_ref().map_or((0, 0), |pt| {
            (pt.read_capacity_units, pt.write_capacity_units)
        });

        // A GSI has the status of the table it is created with, as
        // `build_table_description_from_row` reports it. The answer to a
        // restore carries no `IndexStatus`.
        let gsi_status = if response_status == TableStatus::Creating {
            "CREATING"
        } else {
            "ACTIVE"
        };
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
                last_update_to_pay_per_request_date_time: Some(
                    crate::cassandra_util::millis_to_seconds_f64(creation_timestamp),
                ),
            })
        } else {
            None
        };

        let latest_stream_arn = stream_label
            .as_ref()
            .map(|label| stream_arn(&self.region, account_id, &input.table_name, label));

        let description = TableDescription {
            table_name: input.table_name,
            key_schema: input.key_schema,
            attribute_definitions: input.attribute_definitions,
            table_status: response_status,
            creation_date_time: Some(crate::cassandra_util::millis_to_seconds_f64(
                creation_timestamp,
            )),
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
            restore_summary: restore.map(|r| RestoreSummary {
                source_backup_arn: Some(r.source_backup_arn.clone()),
                source_table_arn: Some(r.source_table_arn.clone()),
                restore_date_time: crate::cassandra_util::millis_to_seconds_f64(
                    r.restore_date_time_ms,
                ),
                restore_in_progress: true,
            }),
            vector_indexes: None,
            // Derived by the engine from the record; see core.
            warm_throughput: None,
            warm_throughput_record: warm_record,
        };
        Ok((description, heartbeat))
    }
}

/// The restore registration a restore target carries on its `tables` row.
pub(crate) struct RestoreTargetColumns {
    /// The target's `table_id`, chosen by the caller so it can register the
    /// restore under it.
    pub(crate) table_id: String,
    pub(crate) source_backup_arn: String,
    pub(crate) source_table_arn: String,
    /// `RestoreSummary.RestoreDateTime`, epoch milliseconds.
    pub(crate) restore_date_time_ms: i64,
    /// The claim's fencing token (`tables.restore_owner_generation`): every
    /// write the copy makes to the target row is conditioned on it.
    pub(crate) owner_generation: u64,
    /// `legacy` for an in-catalog restore (whose copy reads `backup_items`),
    /// `manifest` for a store-backed one (whose copy the engine streams from
    /// the store). A legacy target carries a self-managed heartbeat; a
    /// manifest target is heartbeated by the engine's claim.
    pub(crate) kind: RestoreKind,
    /// The store a manifest restore reads its backup from; `None` on a legacy
    /// restore, which reads the catalog.
    pub(crate) store: Option<StoreIdentity>,
    /// `<hostname>:<spool path>` of the instance downloading the backup into
    /// its spool; `None` for a filesystem store (read in place) and on a
    /// legacy restore.
    pub(crate) spool_host: Option<String>,
}
