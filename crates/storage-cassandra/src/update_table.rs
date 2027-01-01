// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_table` implementation for the Cassandra backend.

use crate::cassandra_util::PolicySession as _;
use cdrs_tokio::query::BatchQueryBuilder;
use cdrs_tokio::query::QueryValues;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::value::Value;
use extenddb_core::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, TableDescription, TableStatus,
    UpdateTableInput,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    StoredCapacity, TableThroughputRecord, answer_status, capacity_change_in_window,
    changes_capacity, class_change_in_window, effective_attribute_definitions, enters_updating,
    refuse_unless_active, table_class_updates, warm_throughput_record_for_create,
    warm_throughput_record_json,
};

use crate::CassandraEngine;
use crate::cassandra_util::query_optional;

impl CassandraEngine {
    pub(crate) async fn update_table_impl(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> Result<TableDescription, StorageError> {
        let catalog_ks = self.catalog_keyspace();

        // Fetch table_id, status, key_schema, attribute_definitions.
        let row = query_optional(
            &self.session,
            &format!(
                "SELECT table_id, table_status, key_schema, attribute_definitions, \
                 billing_mode, provisioned_throughput, stream_specification, stream_label, \
                 table_class, status_transition_at, table_class_updates, on_demand_throughput, \
                 restore_source_backup_arn \
                 FROM {catalog_ks}.tables WHERE account_id = ? AND table_name = ?"
            ),
            cdrs_tokio::query_values!(account_id, input.table_name.as_str()),
            "update_table",
        )
        .await?
        .ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;

        let status: String =
            crate::cassandra_util::get_column(&row, "table_status", "update_table")?;
        let restore_source: Option<String> =
            row.get_by_name("restore_source_backup_arn").ok().flatten();
        refuse_unless_active(&status, restore_source.is_some(), &input.table_name)?;
        let table_id: String = crate::cassandra_util::get_column(&row, "table_id", "update_table")?;
        let ks_json: String =
            crate::cassandra_util::get_column(&row, "key_schema", "update_table")?;
        let ad_json: String =
            crate::cassandra_util::get_column(&row, "attribute_definitions", "update_table")?;

        let stored_bm: Option<String> = row.get_by_name("billing_mode").ok().flatten();
        let current_pt_str: Option<String> =
            row.get_by_name("provisioned_throughput").ok().flatten();
        let (cur_rcu, cur_wcu) = current_pt_str
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .map_or((0, 0), |v| {
                let rcu = v
                    .get("ReadCapacityUnits")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(0);
                let wcu = v
                    .get("WriteCapacityUnits")
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(0);
                (rcu, wcu)
            });

        // No-op rejection: PROVISIONED billing with identical throughput values.
        if matches!(input.billing_mode, Some(BillingMode::Provisioned))
            && let Some(ref pt) = input.provisioned_throughput
        {
            let is_provisioned = stored_bm.as_deref() == Some("PROVISIONED") || stored_bm.is_none();
            if is_provisioned
                && cur_rcu == pt.read_capacity_units
                && cur_wcu == pt.write_capacity_units
            {
                return Err(StorageError::NoOpUpdate(format!(
                    "The provisioned throughput for the table will not change. \
                     The requested value equals the current value. \
                     Current ReadCapacityUnits provisioned for the table: {}. \
                     Requested ReadCapacityUnits: {}. \
                     Current WriteCapacityUnits provisioned for the table: {}. \
                     Requested WriteCapacityUnits: {}.",
                    cur_rcu, pt.read_capacity_units, cur_wcu, pt.write_capacity_units
                )));
            }
        }

        // Reject ProvisionedThroughput when the effective billing mode is PAY_PER_REQUEST.
        // Covers the case where BillingMode is omitted but the table is already PAY_PER_REQUEST.
        if input.provisioned_throughput.is_some() {
            let effective_ppr = match input.billing_mode {
                Some(BillingMode::PayPerRequest) => true,
                Some(BillingMode::Provisioned) => false,
                None => stored_bm.as_deref() == Some("PAY_PER_REQUEST"),
            };
            if effective_ppr {
                return Err(StorageError::Validation(
                    "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST".to_owned(),
                ));
            }
        }

        // A capacity change is refused inside a window it reads here, and its
        // write of the `tables` row is conditional on the window it read, so
        // of changes sent at the same moment one applies.
        let transition_at: Option<i64> = row
            .get_by_name("status_transition_at")
            .map_err(|e| StorageError::Internal(format!("Parse status_transition_at: {e}")))?;
        let stored_table_class: Option<String> = row.get_by_name("table_class").ok().flatten();
        let stored = StoredCapacity {
            pay_per_request: stored_bm.as_deref() == Some("PAY_PER_REQUEST"),
            units: (cur_rcu, cur_wcu),
            table_class: stored_table_class.as_deref(),
        };
        let capacity_change = changes_capacity(&input, &stored);
        if capacity_change
            && transition_at.is_some_and(|at| at > chrono::Utc::now().timestamp_millis())
        {
            return Err(capacity_change_in_window(&input.table_name));
        }
        let opens_window = enters_updating(&input, &stored);
        // Counted on the value read here. The write of the `tables` row below
        // of a request that names a TableClass is conditional on it, so of
        // class changes sent at the same moment no more than the limit apply,
        // and none is left uncounted.
        let class_read: Option<String> = row.get_by_name("table_class_updates").ok().flatten();
        // The stored units text a request that sets units reads. Its write is
        // conditional on it, so of decreases sent at the same moment with no
        // window (a delay of 0) each one counts.
        let units_read: Option<String> = row.get_by_name("provisioned_throughput").ok().flatten();
        let updating = if input.table_class.is_some()
            && transition_at.is_some_and(|at| at > chrono::Utc::now().timestamp_millis())
        {
            Some(self.control_plane_delay_secs().await)
        } else {
            None
        };
        let class_updates = match table_class_updates(
            &input,
            stored.table_class,
            class_read.as_deref(),
            time::OffsetDateTime::now_utc().unix_timestamp(),
            updating,
        ) {
            Ok(updates) => updates,
            Err((refusal, store)) => {
                // Conditional on the value read, as the write of a counted
                // change: a value that another request wrote since is kept.
                if let Some(updates) = store {
                    self.write_tables_row(
                        account_id,
                        &input.table_name,
                        &[("table_class_updates", Value::from(updates.as_str()))],
                        &table_id,
                        None,
                        None,
                        None,
                        None,
                        Some(class_read.as_deref()),
                        None,
                    )
                    .await?;
                }
                return Err(refusal);
            }
        };

        // Collect column updates for `tables`. These will be executed as a single
        // LWT UPDATE to avoid mixing plain/LWT writes on a row
        // created with IF NOT EXISTS. See ADR-0021.
        let mut table_cols: Vec<(&'static str, Value)> = Vec::new();
        // Separate batch for `indexes`: an INSERT per Create, and a DELETE per
        // Delete conditional on the index the request read. An index row also
        // takes conditional writes (the units batch, the warm throughput, the
        // backfill claim), and Cassandra does not order a plain write against
        // a Paxos one: a plain DELETE can land under such a write's later
        // commit and leave a row with only that write's column. The condition
        // puts a batch with a Delete through Paxos too.
        let mut indexes_batch = crate::cassandra_util::batch();
        let mut indexes_batch_has_statements = false;

        macro_rules! add_update {
            ($col:expr, $val:expr) => {{
                table_cols.push(($col, Value::from($val)));
            }};
        }
        macro_rules! add_index_op {
            ($query:expr, $vals:expr) => {{
                indexes_batch = indexes_batch.add_query($query, $vals);
                indexes_batch_has_statements = true;
            }};
        }

        if let Some(bm) = &input.billing_mode {
            let bm_str = match bm {
                BillingMode::Provisioned => "PROVISIONED",
                BillingMode::PayPerRequest => "PAY_PER_REQUEST",
            };
            add_update!("billing_mode", bm_str);
        }

        // The end of the UPDATING window this request opens, in epoch
        // milliseconds, written to `status_transition_at` below.
        let updating_until = if opens_window {
            let delay_secs = self.control_plane_delay_secs().await;
            (delay_secs > 0.0).then(|| {
                #[allow(clippy::cast_possible_truncation)]
                let delay_ms = (delay_secs * 1000.0) as i64;
                (chrono::Utc::now() + chrono::Duration::milliseconds(delay_ms)).timestamp_millis()
            })
        } else {
            None
        };

        if let Some(pt) = &input.provisioned_throughput {
            let record = TableThroughputRecord::for_update(
                units_read
                    .as_deref()
                    .and_then(|s| serde_json::from_str(s).ok()),
                stored_bm.as_deref() != Some("PAY_PER_REQUEST"),
                pt,
                updating_until.map(crate::cassandra_util::millis_to_seconds_f64),
            );
            let pt_json = serde_json::to_string(&record)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            add_update!("provisioned_throughput", pt_json.as_str());
        }

        if let Some(dp) = input.deletion_protection_enabled {
            add_update!("deletion_protection_enabled", dp);
        }

        if let Some(tc) = &input.table_class {
            add_update!("table_class", tc.as_str());
        }
        if let Some(updates) = &class_updates {
            add_update!("table_class_updates", updates.as_str());
        }

        // The on-demand ceilings, merged over the ones read here. The table
        // LWT below is conditional on the text read, and merges again when
        // another UpdateTable wrote first.
        let on_demand_read: Option<String> = row.get_by_name("on_demand_throughput").ok().flatten();
        if let Some(json) =
            on_demand_json(&input, stored.pay_per_request, on_demand_read.as_deref())?
        {
            add_update!("on_demand_throughput", json.as_str());
        }

        if let Some(at) = updating_until {
            add_update!("status_transition_at", at);
        }

        // WarmThroughput on the table and on updated indexes: stored as sent,
        // nothing acts on it. Validated by the engine against the current values.
        // The table's record is written by the table LWT below, conditional on
        // the record read here; the indexes' by their own LWTs after the
        // indexes batch (`store_index_warm_throughput`). Both read again and
        // retry when another UpdateTable wrote the record first.
        let mut warm_read: Option<String> = None;
        if let Some(spec) = &input.warm_throughput {
            let merge = self
                .merged_table_warm_throughput(
                    account_id,
                    &input.table_name,
                    &table_id,
                    spec,
                    input.provisioned_throughput.as_ref(),
                )
                .await?;
            add_update!("warm_throughput", merge.merged.as_str());
            warm_read = merge.read;
        }
        for update in input.global_secondary_index_updates.iter().flatten() {
            if let Some(action) = &update.update
                && let Some(spec) = &action.warm_throughput
            {
                // Refuse a missing index before anything is written.
                self.merged_index_warm_throughput(&table_id, &action.index_name, spec)
                    .await?;
            }
        }

        // Stream specification: the catalog columns go in the tables LWT; the
        // shard changes run after it (`PendingStream`), since the shards are
        // in a different keyspace.
        let mut pending_stream = None;
        if let Some(spec) = &input.stream_specification {
            let (cols, pending) = self
                .decide_stream_change_or_close(
                    &row,
                    &self.account_keyspace(account_id),
                    &table_id,
                    &input.table_name,
                    spec,
                )
                .await?;
            for (col, val) in cols {
                table_cols.push((col, Value::from(val.as_str())));
            }
            pending_stream = Some(pending);
        }

        // GSI updates: pre-validate, then add catalog changes to batch.
        let base_key_schema: Vec<extenddb_core::types::KeySchemaElement>;
        let base_attr_defs: Vec<extenddb_core::types::AttributeDefinition>;
        let mut gsi_creates: Vec<(String, String)> = Vec::new(); // (index_id, index_name)
        let mut gsi_deletes: Vec<String> = Vec::new(); // index_names

        if let Some(updates) = &input.global_secondary_index_updates {
            base_key_schema = serde_json::from_str(&ks_json)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            base_attr_defs = serde_json::from_str(&ad_json)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            // Collect existing index key schemas so we can compute the merged
            // attribute_definitions after we know all creates/deletes.
            let mut surviving_index_key_schemas: Vec<Vec<extenddb_core::types::KeySchemaElement>> = {
                let rows = crate::cassandra_util::query_rows::<StorageError>(
                    &self.session,
                    &format!("SELECT key_schema FROM {catalog_ks}.indexes WHERE table_id = ?"),
                    cdrs_tokio::query_values!(table_id.as_str()),
                    "update_table fetch index schemas",
                )
                .await?;
                rows.into_iter()
                    .filter_map(|row| {
                        let ks_text: String =
                            crate::cassandra_util::get_column::<String, StorageError>(
                                &row,
                                "key_schema",
                                "update_table fetch index schemas",
                            )
                            .ok()?;
                        serde_json::from_str(&ks_text).ok()
                    })
                    .collect()
            };

            // effective_attr_defs for DDL (create_index_data_table) — uses the
            // merged set computed after the loop.
            let effective_attr_defs = input
                .attribute_definitions
                .as_deref()
                .unwrap_or(&base_attr_defs);

            for update in updates {
                if let Some(create) = &update.create {
                    // Reject duplicate index name.
                    let existing = query_optional(
                        &self.session,
                        &format!(
                            "SELECT index_name FROM {catalog_ks}.indexes \
                             WHERE table_id = ? AND index_name = ? ALLOW FILTERING"
                        ),
                        cdrs_tokio::query_values!(table_id.as_str(), create.index_name.as_str()),
                        "update_table gsi duplicate check",
                    )
                    .await?;
                    if existing.is_some() {
                        return Err(StorageError::IndexAlreadyExists(create.index_name.clone()));
                    }

                    let index_id = uuid::Uuid::new_v4().to_string();
                    let idx_ks_json = serde_json::to_string(&create.key_schema)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let proj_json = serde_json::to_string(&create.projection)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let pt_json = create
                        .provisioned_throughput
                        .as_ref()
                        .map(serde_json::to_string)
                        .transpose()
                        .map_err(|e| StorageError::Internal(e.to_string()))?
                        .unwrap_or_default();

                    let mut index_values = vec![
                        Value::from(table_id.as_str()),
                        Value::from(create.index_name.as_str()),
                        Value::from(index_id.as_str()),
                        Value::from(idx_ks_json.as_str()),
                        Value::from(proj_json.as_str()),
                        Value::from(pt_json.as_str()),
                    ];
                    // WarmThroughput named only when sent, as in create_table.
                    let gsi_warm = warm_throughput_record_for_create(
                        create.warm_throughput.as_ref(),
                        self.control_plane_delay_secs().await,
                    );
                    let (warm_column, warm_placeholder) = match gsi_warm.as_ref() {
                        Some(record) => {
                            index_values
                                .push(Value::from(warm_throughput_record_json(record)?.as_str()));
                            (", warm_throughput", ", ?")
                        }
                        None => ("", ""),
                    };
                    add_index_op!(
                        format!(
                            "INSERT INTO {catalog_ks}.indexes \
                             (table_id, index_name, index_id, index_type, key_schema, \
                              projection, index_status, provisioned_throughput{warm_column}) \
                             VALUES (?, ?, ?, 'GSI', ?, ?, 'CREATING', ?{warm_placeholder})"
                        ),
                        QueryValues::SimpleValues(index_values)
                    );
                    gsi_creates.push((index_id, create.index_name.clone()));
                    surviving_index_key_schemas.push(create.key_schema.clone());

                    // Create the data table after the batch commits (DDL can't be batched).
                    // Store what we need for post-batch DDL.
                    let _ = (effective_attr_defs, &base_key_schema, &base_attr_defs);
                    // Propagation hold is taken before the catalog batch executes (see below).
                }

                if let Some(delete) = &update.delete {
                    // Verify index exists before adding delete to batch.
                    let existing = query_optional(
                        &self.session,
                        &format!(
                            "SELECT index_id, key_schema FROM {catalog_ks}.indexes \
                             WHERE table_id = ? AND index_name = ? ALLOW FILTERING"
                        ),
                        cdrs_tokio::query_values!(table_id.as_str(), delete.index_name.as_str()),
                        "update_table gsi delete check",
                    )
                    .await?
                    .ok_or_else(|| StorageError::IndexNotFound(delete.index_name.clone()))?;
                    let index_id: String = crate::cassandra_util::get_column(
                        &existing,
                        "index_id",
                        "update_table gsi delete",
                    )?;
                    // Remove this index's key schema from the surviving set.
                    if let Ok(ks_text) = crate::cassandra_util::get_column::<String, StorageError>(
                        &existing,
                        "key_schema",
                        "update_table gsi delete ks",
                    ) && let Ok(del_ks) = serde_json::from_str::<
                        Vec<extenddb_core::types::KeySchemaElement>,
                    >(&ks_text)
                        && let Some(pos) = surviving_index_key_schemas
                            .iter()
                            .position(|s| *s == del_ks)
                    {
                        surviving_index_key_schemas.remove(pos);
                    }

                    add_index_op!(
                        format!(
                            "DELETE FROM {catalog_ks}.indexes \
                             WHERE table_id = ? AND index_name = ? IF index_id = ?"
                        ),
                        QueryValues::SimpleValues(vec![
                            Value::from(table_id.as_str()),
                            Value::from(delete.index_name.as_str()),
                            Value::from(index_id.as_str()),
                        ])
                    );
                    gsi_deletes.push(index_id);
                }
            }

            // Write the merged attribute_definitions now that we know all surviving
            // index key schemas (existing + created - deleted).
            let merged_attr_defs = effective_attribute_definitions(
                &base_attr_defs,
                input.attribute_definitions.as_deref().unwrap_or(&[]),
                &base_key_schema,
                &surviving_index_key_schemas,
            );
            let merged_ad_json = serde_json::to_string(&merged_attr_defs)
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            add_update!("attribute_definitions", merged_ad_json.as_str());
        } else {
            base_key_schema = Vec::new();
            base_attr_defs = Vec::new();
        }

        // The table's TTL control lease fences index creation against the TTL
        // lifecycle. It is needed in two cases:
        //
        // * an asynchronously propagated GSI is being created — holding the
        //   lease stops TTL being enabled underneath it, which the TTL design
        //   does not admit; and
        // * TTL is already enabled — holding the lease keeps the expiration
        //   sweep out of the window between the catalog publishing the new
        //   index as ACTIVE and its data table actually existing. Without it a
        //   sweep can take a base-row claim and then fail applying index
        //   effects against a table that is not there yet.
        // A created GSI sets no delay of its own, so it follows the system
        // setting: read it live (only when a GSI is being created), so a
        // `settings set` made just before this request decides the fence.
        let creating_async_gsi =
            !gsi_creates.is_empty() && self.index_propagation_delay().await != 0;
        // Quorum and uncached: the control-lease decision below fences GSI
        // creation against TTL lifecycle changes, and a cached stale None
        // would skip that fence in exactly the window it exists for.
        let ttl_enabled = self
            .ttl_config_for_table_quorum(account_id, &input.table_name)
            .await?
            .is_some();
        let ttl_control_owner = if !gsi_creates.is_empty() && (creating_async_gsi || ttl_enabled) {
            let owner = self
                .acquire_ttl_control_lease(account_id, &input.table_name)
                .await?
                .ok_or_else(|| {
                    StorageError::IndexesInUse(format!(
                        "Index changes for table {} cannot be applied while an expiration \
                         sweep is in progress. Retry the request.",
                        input.table_name
                    ))
                })?;
            if creating_async_gsi && ttl_enabled {
                self.release_ttl_sweep_lease(account_id, &input.table_name, owner)
                    .await?;
                return Err(StorageError::Validation(
                    "Cannot create an asynchronously propagated GSI while TTL is enabled"
                        .to_owned(),
                ));
            }
            Some(owner)
        } else {
            None
        };

        // Everything below runs under that lease, so it is released on every
        // path rather than only on success.
        let outcome = self
            .apply_table_update(
                account_id,
                &input,
                table_cols,
                warm_read,
                on_demand_read,
                indexes_batch,
                indexes_batch_has_statements,
                pending_stream,
                capacity_change.then_some(transition_at),
                input.table_class.is_some().then_some(class_read.as_deref()),
                input
                    .provisioned_throughput
                    .is_some()
                    .then_some(units_read.as_deref()),
                &table_id,
                &gsi_creates,
                &gsi_deletes,
                &base_key_schema,
                &base_attr_defs,
            )
            .await;
        if let Some(owner) = ttl_control_owner
            && let Err(error) = self
                .release_ttl_sweep_lease(account_id, &input.table_name, owner)
                .await
        {
            tracing::warn!(
                table = %input.table_name,
                "TTL control lease release failed; TTL lifecycle changes are blocked \
                 until it expires: {error}"
            );
        }
        outcome.map(|mut desc| {
            // The description is read after the write, and a DeleteTable can
            // claim the row in between. The request applied to a row that was
            // not DELETING, which the service answers with its status then.
            if desc.table_status == TableStatus::Deleting {
                desc.table_status = if updating_until.is_some() {
                    TableStatus::Updating
                } else {
                    TableStatus::Active
                };
            }
            answer_status(&mut desc, opens_window);
            desc
        })
    }

    /// Write the new `ProvisionedThroughput` of every index `Update` of
    /// `input`, in the shape the create path writes, in one conditional batch
    /// on the table's partition of the indexes table, so the request writes
    /// the units of every index or of none. Each statement holds only while
    /// its row is still a GSI with the units read just before it: an index
    /// removed since then is `IndexNotFound`, and units another request wrote
    /// in between are read again. Returns each index's name with the units
    /// it held and the units written, for [`Self::restore_index_units`].
    async fn write_index_units(
        &self,
        table_id: &str,
        input: &UpdateTableInput,
    ) -> Result<Vec<(String, Option<String>, String)>, StorageError> {
        let mut wanted = Vec::new();
        for action in input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter_map(|u| u.update.as_ref())
        {
            if let Some(pt) = action.provisioned_throughput_units() {
                let json = serde_json::to_string(&pt)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                wanted.push((action.index_name.as_str(), json));
            }
        }
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let catalog_ks = self.catalog_keyspace();
        let read = format!(
            "SELECT index_name, index_type, provisioned_throughput FROM {catalog_ks}.indexes \
             WHERE table_id = ?"
        );
        let write = format!(
            "UPDATE {catalog_ks}.indexes SET provisioned_throughput = ? \
             WHERE table_id = ? AND index_name = ? \
             IF index_type = 'GSI' AND provisioned_throughput = ?"
        );
        for attempt in 0..crate::warm_throughput::MERGE_ATTEMPTS {
            let rows = crate::cassandra_util::query_rows_serial::<StorageError>(
                &self.session,
                &read,
                cdrs_tokio::query_values!(table_id),
                "update_table index units",
            )
            .await?;
            let mut held = std::collections::HashMap::new();
            for row in rows {
                let name: Option<String> = row.get_by_name("index_name").ok().flatten();
                let index_type: Option<String> = row.get_by_name("index_type").ok().flatten();
                let units: Option<String> =
                    row.get_by_name("provisioned_throughput").ok().flatten();
                if let Some(name) = name
                    && index_type.as_deref() == Some("GSI")
                {
                    held.insert(name, units);
                }
            }
            if let Some((name, _)) = wanted.iter().find(|(name, _)| !held.contains_key(*name)) {
                return Err(StorageError::IndexNotFound((*name).to_owned()));
            }
            if attempt == 0 {
                crate::test_hooks::before_index_units(table_id).await;
            }
            let mut batch = crate::cassandra_util::batch();
            for (name, json) in &wanted {
                batch = batch.add_query(
                    write.clone(),
                    QueryValues::SimpleValues(vec![
                        Value::from(json.as_str()),
                        Value::from(table_id),
                        Value::from(*name),
                        crate::warm_throughput::condition_value(held[*name].as_deref()),
                    ]),
                );
            }
            let result = self
                .session
                .run_batch(
                    batch
                        .build()
                        .map_err(|e| StorageError::Internal(e.to_string()))?,
                )
                .await
                .map_err(|e| {
                    tracing::error!("update_table index units batch: {e}");
                    StorageError::Internal("Database error".to_owned())
                })?;
            if crate::cassandra_util::lwt_applied(&result)? {
                return Ok(wanted
                    .into_iter()
                    .map(|(name, json)| (name.to_owned(), held[name].clone(), json))
                    .collect());
            }
        }
        Err(StorageError::Internal(
            "index units: the index rows changed on every attempt to write them".to_owned(),
        ))
    }

    /// Put back the units [`Self::write_index_units`] wrote, for a request
    /// that fails before anything else of it is written. Each index gets its
    /// own conditional write, which holds only while the index still has the
    /// units this request wrote, so units a later request wrote stay. A
    /// failed write is logged: the request answers its own error either way.
    async fn restore_index_units(
        &self,
        table_id: &str,
        written: &[(String, Option<String>, String)],
    ) {
        let query = format!(
            "UPDATE {}.indexes SET provisioned_throughput = ? \
             WHERE table_id = ? AND index_name = ? IF provisioned_throughput = ?",
            self.catalog_keyspace()
        );
        for (name, before, units) in written {
            let values = QueryValues::SimpleValues(vec![
                crate::warm_throughput::condition_value(before.as_deref()),
                Value::from(table_id),
                Value::from(name.as_str()),
                Value::from(units.as_str()),
            ]);
            if let Err(e) = crate::cassandra_util::query_lwt(&self.session, &query, values).await {
                tracing::warn!(index = %name, "index units of a refused UpdateTable not put back: {e}");
            }
        }
    }

    /// Run the indexes batch of `update_table`. Each Delete in it holds only
    /// while its row still has the index the request read (`gsi_deletes`, in
    /// the order of the Deletes of `input`). When one does not, the batch
    /// writes nothing and the answer is `IndexNotFound` for the first Delete
    /// whose row is gone or holds another index.
    async fn write_index_rows(
        &self,
        table_id: &str,
        input: &UpdateTableInput,
        gsi_deletes: &[String],
        mut batch: BatchQueryBuilder,
    ) -> Result<(), StorageError> {
        if let Some(at) = crate::test_hooks::index_rows_timestamp(table_id).await {
            batch = batch.with_timestamp(at);
        }
        let result = self
            .session
            .run_batch(
                batch
                    .build()
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
            )
            .await
            .map_err(|e| {
                tracing::error!("update_table indexes batch: {e}");
                StorageError::Internal("Database error".to_owned())
            })?;
        if crate::cassandra_util::lwt_applied(&result)? {
            return Ok(());
        }
        let rows = crate::cassandra_util::query_rows_serial::<StorageError>(
            &self.session,
            &format!(
                "SELECT index_name, index_id FROM {}.indexes WHERE table_id = ?",
                self.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(table_id),
            "update_table deleted index",
        )
        .await?;
        let held: std::collections::HashMap<String, String> = rows
            .into_iter()
            .filter_map(|row| {
                Some((
                    row.get_by_name("index_name").ok().flatten()?,
                    row.get_by_name("index_id").ok().flatten()?,
                ))
            })
            .collect();
        let gone = input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter_map(|u| u.delete.as_ref())
            .zip(gsi_deletes)
            .find(|(delete, id)| held.get(&delete.index_name) != Some(*id));
        Err(match gone {
            Some((delete, _)) => StorageError::IndexNotFound(delete.index_name.clone()),
            None => StorageError::Internal(
                "update_table indexes batch: not applied, with every index as read".to_owned(),
            ),
        })
    }

    /// Apply the catalog batch and the post-batch DDL for `update_table`.
    ///
    /// Split out so the caller can hold the TTL control lease across it and
    /// release it on every path.
    #[allow(clippy::too_many_arguments)]
    async fn apply_table_update(
        &self,
        account_id: &str,
        input: &UpdateTableInput,
        mut table_cols: Vec<(&'static str, Value)>,
        mut warm_read: Option<String>,
        mut on_demand_read: Option<String>,
        indexes_batch: BatchQueryBuilder,
        indexes_batch_has_statements: bool,
        pending_stream: Option<crate::stream_lifecycle::PendingStream>,
        transition_read: Option<Option<i64>>,
        class_read: Option<Option<&str>>,
        units_read: Option<Option<&str>>,
        table_id: &str,
        gsi_creates: &[(String, String)],
        gsi_deletes: &[String],
        base_key_schema: &[KeySchemaElement],
        base_attr_defs: &[AttributeDefinition],
    ) -> Result<TableDescription, StorageError> {
        let account_ks = self.account_keyspace(account_id);

        // Every index's new ProvisionedThroughput, in one conditional batch,
        // before anything else is written. A request that fails before its
        // next write puts them back, so a refused request writes no units.
        let written_units = self.write_index_units(table_id, input).await?;

        // Take propagation holds for all new GSIs BEFORE the catalog batch
        // commits. This ensures no worker can apply a queued write to the index
        // between the CREATING row becoming visible and the backfill completing.
        // If the batch subsequently fails, we release the holds in the error path.
        let mut taken_holds: Vec<String> = Vec::new();
        if let Some(updates) = &input.global_secondary_index_updates {
            let mut create_idx = 0usize;
            for update in updates {
                if update.create.is_some() {
                    let (index_id, _) = &gsi_creates[create_idx];
                    create_idx += 1;
                    if let Err(e) = crate::propagation_hold::take_propagation_hold(
                        &self.session_arc(),
                        &account_ks,
                        table_id,
                        index_id,
                    )
                    .await
                    {
                        for held_id in &taken_holds {
                            let _ = crate::propagation_hold::release_propagation_hold(
                                &self.session_arc(),
                                &account_ks,
                                table_id,
                                held_id,
                            )
                            .await;
                        }
                        self.restore_index_units(table_id, &written_units).await;
                        return Err(e);
                    }
                    taken_holds.push(index_id.clone());
                }
            }
        }

        // Execute tables update as a single LWT, conditional on the values the
        // request read (`tables_write_condition`).
        // This avoids mixing plain/LWT writes on the tables row (created with IF NOT EXISTS).
        if !table_cols.is_empty() {
            crate::test_hooks::before_update_table_write(account_id).await;
            let warm_col = table_cols
                .iter()
                .position(|(col, _)| *col == "warm_throughput");
            let on_demand_col = table_cols
                .iter()
                .position(|(col, _)| *col == "on_demand_throughput");
            let mut attempts = 0;
            let applied = loop {
                let written = match self
                    .write_tables_row(
                        account_id,
                        &input.table_name,
                        &table_cols,
                        table_id,
                        warm_col.map(|_| warm_read.as_deref()),
                        on_demand_col.map(|_| on_demand_read.as_deref()),
                        pending_stream
                            .as_ref()
                            .map(|p| (p.read_specification.as_deref(), p.read_label.as_deref())),
                        transition_read,
                        class_read,
                        units_read,
                    )
                    .await
                    .inspect_err(|_e| {
                        for held_id in &taken_holds {
                            let session = self.session_arc();
                            let account_ks = account_ks.clone();
                            let held_id = held_id.clone();
                            let table_id = table_id.to_owned();
                            tokio::spawn(async move {
                                let _ = crate::propagation_hold::release_propagation_hold(
                                    &session,
                                    &account_ks,
                                    &table_id,
                                    &held_id,
                                )
                                .await;
                            });
                        }
                    }) {
                    Ok(written) => written,
                    Err(e) => {
                        self.restore_index_units(table_id, &written_units).await;
                        return Err(e);
                    }
                };
                if written {
                    break Ok(true);
                }
                if (transition_read.is_some() || units_read.is_some())
                    && let Err(e) = self
                        .refuse_capacity_change_in_window(
                            account_id,
                            &input.table_name,
                            table_id,
                            transition_read,
                            units_read,
                        )
                        .await
                {
                    break Err(e);
                }
                if let Some(read) = class_read
                    && let Err(e) = self
                        .refuse_counted_class_change(account_id, &input.table_name, table_id, read)
                        .await
                {
                    break Err(e);
                }
                // The write did not apply for one of these reasons:
                // - The row is gone, or it holds a table created again under
                //   the same name.
                // - A stream change committed after this request read the row.
                // - Another UpdateTable wrote the warm throughput or the
                //   on-demand ceilings after this request read them.
                // The loop retries only the last case, merged again over what
                // that request wrote, the ceilings with the billing mode read
                // again. The warm merge answers TableNotFound for the first
                // case and the read of the ceilings finds it, so either ends
                // the loop; with a stream change pending the second ends the
                // loop too. The code below answers both. A stream change that
                // finds its table and stream fields as it read them ran into
                // one of those writes.
                if warm_col.is_none() && on_demand_col.is_none() {
                    break Ok(false);
                }
                if let Some(pending) = &pending_stream {
                    match self
                        .stream_condition_fields(account_id, &input.table_name)
                        .await
                    {
                        Ok(Some((id, specification, label)))
                            if id.as_deref() == Some(table_id)
                                && specification == pending.read_specification
                                && label == pending.read_label => {}
                        Ok(_) => break Ok(false),
                        Err(e) => break Err(e),
                    }
                }
                attempts += 1;
                if attempts >= crate::warm_throughput::MERGE_ATTEMPTS {
                    break Err(StorageError::Internal(
                        "warm throughput or on-demand ceilings: the record changed on every \
                         attempt to merge the request"
                            .to_owned(),
                    ));
                }
                if let (Some(col), Some(spec)) = (warm_col, input.warm_throughput.as_ref()) {
                    match self
                        .merged_table_warm_throughput(
                            account_id,
                            &input.table_name,
                            table_id,
                            spec,
                            input.provisioned_throughput.as_ref(),
                        )
                        .await
                    {
                        Ok(merge) => {
                            table_cols[col].1 = Value::from(merge.merged.as_str());
                            warm_read = merge.read;
                        }
                        Err(StorageError::TableNotFound(_)) => break Ok(false),
                        Err(e) => break Err(e),
                    }
                }
                if let Some(col) = on_demand_col {
                    match self.on_demand_fields(account_id, &input.table_name).await {
                        Ok(Some((id, pay_per_request, read)))
                            if id.as_deref() == Some(table_id) =>
                        {
                            table_cols[col].1 =
                                match on_demand_json(input, pay_per_request, read.as_deref()) {
                                    Ok(Some(json)) => Value::from(json.as_str()),
                                    // The request leaves the ceilings as read.
                                    Ok(None) => {
                                        crate::warm_throughput::condition_value(read.as_deref())
                                    }
                                    Err(e) => break Err(e),
                                };
                            on_demand_read = read;
                        }
                        Ok(_) => break Ok(false),
                        Err(e) => break Err(e),
                    }
                }
            };
            // A condition that stays false means the row was deleted between
            // our earlier SELECT and this UPDATE: treat as TableNotFound. Under
            // a stream change the condition also fails when another stream
            // change committed in between; `refuse_overlapping_stream_change`
            // re-reads the row and answers as that later request would be, or
            // with TableNotFound when the row is gone or holds another table.
            // NOTE: the tables LWT commits before the indexes batch below runs.
            // A failure in the indexes batch leaves the table row updated with
            // no corresponding index rows; the recovery worker does not cover
            // this gap (it only scans existing CREATING index rows). This is a
            // known atomicity gap — conditional batches cannot span tables in
            // Cassandra. Tracked in ADR-0021.
            let applied = match applied.inspect_err(|_e| {
                for held_id in &taken_holds {
                    let session = self.session_arc();
                    let account_ks = account_ks.clone();
                    let held_id = held_id.clone();
                    let table_id = table_id.to_owned();
                    tokio::spawn(async move {
                        let _ = crate::propagation_hold::release_propagation_hold(
                            &session,
                            &account_ks,
                            &table_id,
                            &held_id,
                        )
                        .await;
                    });
                }
            }) {
                Ok(applied) => applied,
                Err(e) => {
                    self.restore_index_units(table_id, &written_units).await;
                    return Err(e);
                }
            };
            if !applied {
                for held_id in &taken_holds {
                    let session = self.session_arc();
                    let account_ks = account_ks.clone();
                    let held_id = held_id.clone();
                    let table_id = table_id.to_owned();
                    tokio::spawn(async move {
                        let _ = crate::propagation_hold::release_propagation_hold(
                            &session,
                            &account_ks,
                            &table_id,
                            &held_id,
                        )
                        .await;
                    });
                }
                self.restore_index_units(table_id, &written_units).await;
                if pending_stream.is_some() {
                    self.refuse_overlapping_stream_change(
                        account_id,
                        &input.table_name,
                        table_id,
                        input,
                    )
                    .await?;
                }
                return Err(StorageError::TableNotFound(input.table_name.clone()));
            }
            crate::test_hooks::after_update_table_write(account_id).await;
        }

        // Execute the indexes batch: conditional when it holds a Delete (see
        // `indexes_batch` above), so it cannot land under a later commit of
        // the units, the warm throughput or the backfill claim of the index.
        if indexes_batch_has_statements
            && let Err(e) = self
                .write_index_rows(table_id, input, gsi_deletes, indexes_batch)
                .await
        {
            for held_id in &taken_holds {
                let _ = crate::propagation_hold::release_propagation_hold(
                    &self.session_arc(),
                    &account_ks,
                    table_id,
                    held_id,
                )
                .await;
            }
            // With no tables row change, nothing else of the request is
            // written yet.
            if table_cols.is_empty() {
                self.restore_index_units(table_id, &written_units).await;
            }
            return Err(e);
        }

        // Post-batch: each GSI Update's WarmThroughput, as its own conditional
        // write on the index row (see `store_index_warm_throughput`).
        for update in input.global_secondary_index_updates.iter().flatten() {
            if let Some(action) = &update.update
                && let Some(spec) = &action.warm_throughput
            {
                self.store_index_warm_throughput(table_id, &action.index_name, spec)
                    .await?;
            }
        }

        // Post-batch: close the stream's shards and create the new stream's.
        if let Some(pending) = pending_stream {
            pending
                .apply(self, account_id, &account_ks, &input.table_name, table_id)
                .await?;
        }

        // Post-batch: GSI data table DDL and async backfill.
        if let Some(updates) = &input.global_secondary_index_updates {
            let effective_attr_defs = input
                .attribute_definitions
                .as_deref()
                .unwrap_or(base_attr_defs)
                .to_vec();

            let mut create_idx = 0usize;
            let mut delete_idx = 0usize;
            for update in updates {
                if let Some(create) = &update.create {
                    let (index_id, index_name) = &gsi_creates[create_idx];
                    create_idx += 1;

                    // Create the data table synchronously — it must exist before
                    // the spawned backfill task or any worker tries to write to it.
                    if let Err(e) = self
                        .create_index_data_table(
                            &account_ks,
                            index_id,
                            &create.key_schema,
                            &effective_attr_defs,
                            base_key_schema,
                            base_attr_defs,
                        )
                        .await
                    {
                        tracing::error!(
                            "Failed to create data table for GSI '{}' on '{}': {e}",
                            index_name,
                            input.table_name,
                        );
                        // Conditional, as the Delete of the batch is.
                        let _ = crate::cassandra_util::apply_lwt::<StorageError>(
                            &self.session,
                            &format!(
                                "DELETE FROM {}.indexes \
                                 WHERE table_id = ? AND index_name = ? IF index_id = ?",
                                self.catalog_keyspace()
                            ),
                            cdrs_tokio::query_values!(
                                table_id,
                                index_name.as_str(),
                                index_id.as_str()
                            ),
                            "cleanup_failed_gsi",
                        )
                        .await;
                        let _ = crate::propagation_hold::release_propagation_hold(
                            &self.session_arc(),
                            &account_ks,
                            table_id,
                            index_id,
                        )
                        .await;
                        return Err(e);
                    }

                    // Answer once every live node has the table (#1610), so a
                    // write sent after the answer finds it on whichever node
                    // it reaches. Such a write can still fail while the
                    // recovery pass that this answer wakes drops the table
                    // and creates it again. A synchronous index writes into
                    // the table from the CREATING row on, so a write sent
                    // before the answer can still reach a node without it
                    // (#1670). When the nodes do not agree in time, the
                    // index stays CREATING: the backfill recovery waits
                    // again before it drops the table.
                    if let Err(e) = crate::migrations::wait_for_agreement(
                        &self.session,
                        crate::migrations::AGREEMENT_TIMEOUT,
                    )
                    .await
                    {
                        tracing::warn!("UpdateTable {}: {e}", input.table_name);
                    }

                    // The backfill recovery worker picks up any CREATING index
                    // with a null or stale heartbeat. Wake it immediately so
                    // the new index doesn't wait for the periodic scan interval.
                    self.gsi_backfill_notify.notify_one();
                }
                if update.delete.is_some() {
                    let index_id = &gsi_deletes[delete_idx];
                    delete_idx += 1;
                    self.drop_index_data_table(&account_ks, index_id).await?;
                }
            }
        }

        self.build_table_description(account_id, &input.table_name)
            .await
    }

    /// One attempt of `update_table`'s write of the `tables` row: `UPDATE ...
    /// SET` the columns of `set`, conditional on [`tables_write_condition`].
    /// `true` when the write applied. `TableBeingDeleted` when it did not
    /// apply because the row of table `table_id` is DELETING, as the
    /// unapplied answer's columns show. Public for the direct tests, which run
    /// it against a missing, a DELETING and an ACTIVE row.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn write_tables_row(
        &self,
        account_id: &str,
        table_name: &str,
        set: &[(&'static str, Value)],
        table_id: &str,
        warm_read: Option<Option<&str>>,
        on_demand_read: Option<Option<&str>>,
        stream_read: Option<(Option<&str>, Option<&str>)>,
        transition_read: Option<Option<i64>>,
        class_read: Option<Option<&str>>,
        units_read: Option<Option<&str>>,
    ) -> Result<bool, StorageError> {
        let set_clause = set
            .iter()
            .map(|(col, _)| format!("{col} = ?"))
            .collect::<Vec<_>>()
            .join(", ");
        let (condition, condition_values) = tables_write_condition(
            table_id,
            warm_read,
            on_demand_read,
            stream_read,
            transition_read,
            class_read,
            units_read,
        );
        let cql = format!(
            "UPDATE {}.tables SET {set_clause} \
             WHERE account_id = ? AND table_name = ? {condition}",
            self.catalog_keyspace()
        );
        let mut vals: Vec<Value> = set.iter().map(|(_, v)| v.clone()).collect();
        vals.push(Value::from(account_id));
        vals.push(Value::from(table_name));
        vals.extend(condition_values);
        let result =
            crate::cassandra_util::query_lwt(&self.session, &cql, QueryValues::SimpleValues(vals))
                .await?;
        if crate::cassandra_util::lwt_applied(&result)? {
            return Ok(true);
        }
        // An unapplied answer carries the row's condition columns, none when
        // the row is gone.
        let row = result
            .response_body()
            .map_err(|e| StorageError::Internal(format!("update_table response_body: {e}")))?
            .into_rows()
            .and_then(|rows| rows.into_iter().next());
        if let Some(row) = row {
            let id: Option<String> = row.get_by_name("table_id").ok().flatten();
            let status: Option<String> = row.get_by_name("table_status").ok().flatten();
            if id.as_deref() == Some(table_id) && status.as_deref() == Some("DELETING") {
                return Err(StorageError::TableBeingDeleted(table_name.to_owned()));
            }
        }
        Ok(false)
    }

    /// The refusal of a capacity change whose conditional write of the
    /// `tables` row did not apply because another change opened an UPDATING
    /// window, or changed the units, after this request read `window_read` and
    /// `units_read` from the row. `Ok` when the row of table `table_id` still
    /// holds them.
    async fn refuse_capacity_change_in_window(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        window_read: Option<Option<i64>>,
        units_read: Option<Option<&str>>,
    ) -> Result<(), StorageError> {
        let catalog_ks = self.catalog_keyspace();
        let row = crate::cassandra_util::query_rows_serial::<StorageError>(
            &self.session_arc(),
            &format!(
                "SELECT table_id, status_transition_at, provisioned_throughput FROM {catalog_ks}.tables \
                 WHERE account_id = ? AND table_name = ?"
            ),
            cdrs_tokio::query_values!(account_id, table_name),
            "update_table window re-read",
        )
        .await?
        .into_iter()
        .next();
        let Some(row) = row else {
            return Ok(());
        };
        let id: Option<String> = row.get_by_name("table_id").ok().flatten();
        let at: Option<i64> = row.get_by_name("status_transition_at").ok().flatten();
        let units: Option<String> = row.get_by_name("provisioned_throughput").ok().flatten();
        if id.as_deref() == Some(table_id)
            && (window_read.is_some_and(|read| at.is_some() && at != read)
                || units_read.is_some_and(|read| units.as_deref() != read))
        {
            return Err(capacity_change_in_window(table_name));
        }
        Ok(())
    }

    /// The refusal of a request naming a `TableClass` whose conditional write
    /// of the `tables` row did not apply because another request counted a
    /// class change after this request read `read` from the row: the
    /// service's refusal of a `TableClass` while a class change applies, with
    /// the class the row now holds. `Ok` when the row of table `table_id`
    /// still holds `read`, holds another table, or is gone.
    async fn refuse_counted_class_change(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        read: Option<&str>,
    ) -> Result<(), StorageError> {
        let catalog_ks = self.catalog_keyspace();
        let row = crate::cassandra_util::query_rows_serial::<StorageError>(
            &self.session_arc(),
            &format!(
                "SELECT table_id, table_class, table_class_updates FROM {catalog_ks}.tables \
                 WHERE account_id = ? AND table_name = ?"
            ),
            cdrs_tokio::query_values!(account_id, table_name),
            "update_table class updates re-read",
        )
        .await?
        .into_iter()
        .next();
        let Some(row) = row else {
            return Ok(());
        };
        let id: Option<String> = row.get_by_name("table_id").ok().flatten();
        let updates: Option<String> = row.get_by_name("table_class_updates").ok().flatten();
        if id.as_deref() == Some(table_id) && updates.as_deref() != read {
            let class: Option<String> = row.get_by_name("table_class").ok().flatten();
            return Err(class_change_in_window(table_name, class.as_deref()));
        }
        Ok(())
    }

    /// The `table_id` of the `tables` row, whether the table is
    /// `PAY_PER_REQUEST`, and its `on_demand_throughput` text, read with
    /// SERIAL consistency. `None` when the row is gone.
    async fn on_demand_fields(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<(Option<String>, bool, Option<String>)>, StorageError> {
        let row = crate::cassandra_util::query_rows_serial::<StorageError>(
            &self.session_arc(),
            &format!(
                "SELECT table_id, billing_mode, on_demand_throughput FROM {}.tables \
                 WHERE account_id = ? AND table_name = ?",
                self.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(account_id, table_name),
            "update_table on-demand throughput re-read",
        )
        .await?
        .into_iter()
        .next();
        Ok(row.map(|r| {
            let billing_mode: Option<String> = r.get_by_name("billing_mode").ok().flatten();
            (
                r.get_by_name("table_id").ok().flatten(),
                billing_mode.as_deref() == Some("PAY_PER_REQUEST"),
                r.get_by_name("on_demand_throughput").ok().flatten(),
            )
        }))
    }
}

/// The text `update_table` stores in `tables.on_demand_throughput` when
/// `input` applies to a table that stores `read` and is `PAY_PER_REQUEST`
/// when `pay_per_request` ([`UpdateTableInput::on_demand_after`]). `None`
/// leaves the column as stored.
fn on_demand_json(
    input: &UpdateTableInput,
    pay_per_request: bool,
    read: Option<&str>,
) -> Result<Option<String>, StorageError> {
    let stored = read.and_then(|s| serde_json::from_str(s).ok());
    input
        .on_demand_after(pay_per_request, stored.as_ref())
        .map(|odt| serde_json::to_string(&odt).map_err(|e| StorageError::Internal(e.to_string())))
        .transpose()
}

/// The condition of `update_table`'s write of the `tables` row and the values
/// it binds, in the order of its parts.
///
/// `warm_read` is the warm throughput record the request read, when the write
/// carries a WarmThroughput. `stream_read` is the stream specification and
/// label the request read, when a stream change is pending: of two overlapping
/// stream changes the one whose write finds them changed re-reads the row and
/// is refused by `stream_change` as a request arriving after the other's commit
/// would be. With either, the write is also conditional on `table_id`, which a
/// missing row does not have. A condition that compares a column with null is
/// met by a missing row, so without it a stream enable on a table created
/// without a stream (both stream columns null) that runs after a DeleteTable
/// would write a row holding only the columns it sets. A table created again
/// under the same name has another `table_id` and fails the condition too.
/// `transition_read` is the `status_transition_at` a capacity change read: a
/// window that another change opened since fails the write. `class_read` is
/// the `table_class_updates` a request that names a `TableClass` read: a
/// class change that another request counted since fails the write.
/// `on_demand_read` is the on-demand ceilings text the request read, when the
/// write carries `on_demand_throughput`. With none of the five, the write is
/// conditional on `table_id` alone. Every write also requires a status other
/// than DELETING, so a DeleteTable claim that lands after the request read the
/// row is not overwritten.
fn tables_write_condition(
    table_id: &str,
    warm_read: Option<Option<&str>>,
    on_demand_read: Option<Option<&str>>,
    stream_read: Option<(Option<&str>, Option<&str>)>,
    transition_read: Option<Option<i64>>,
    class_read: Option<Option<&str>>,
    units_read: Option<Option<&str>>,
) -> (String, Vec<Value>) {
    let mut parts = vec!["table_id = ?", "table_status != 'DELETING'"];
    let mut values = vec![Value::from(table_id)];
    if let Some(read) = warm_read {
        parts.push("warm_throughput = ?");
        values.push(crate::warm_throughput::condition_value(read));
    }
    if let Some(read) = on_demand_read {
        parts.push("on_demand_throughput = ?");
        values.push(crate::warm_throughput::condition_value(read));
    }
    if let Some((specification, label)) = stream_read {
        parts.push("stream_specification = ?");
        values.push(Value::from(specification));
        parts.push("stream_label = ?");
        values.push(Value::from(label));
    }
    if let Some(read) = transition_read {
        parts.push("status_transition_at = ?");
        values.push(Value::from(read));
    }
    if let Some(read) = class_read {
        parts.push("table_class_updates = ?");
        values.push(Value::from(read));
    }
    if let Some(read) = units_read {
        parts.push("provisioned_throughput = ?");
        values.push(crate::warm_throughput::condition_value(read));
    }
    (format!("IF {}", parts.join(" AND ")), values)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TID: &str = "550e8400-e29b-41d4-a716-446655440000";
    const WARM: &str = r#"{"ReadUnitsPerSecond":12000,"WriteUnitsPerSecond":4000}"#;
    const ODT: &str = r#"{"MaxReadRequestUnits":5,"MaxWriteRequestUnits":9}"#;
    const SPEC: &str = r#"{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}"#;
    const LABEL: &str = "2026-11-09T18:00:00.000";

    fn condition(
        warm_read: Option<Option<&str>>,
        stream_read: Option<(Option<&str>, Option<&str>)>,
    ) -> (String, Vec<Value>) {
        condition_of(warm_read, None, stream_read, None)
    }

    fn condition_of(
        warm_read: Option<Option<&str>>,
        on_demand_read: Option<Option<&str>>,
        stream_read: Option<(Option<&str>, Option<&str>)>,
        transition_read: Option<Option<i64>>,
    ) -> (String, Vec<Value>) {
        let (text, values) = tables_write_condition(
            TID,
            warm_read,
            on_demand_read,
            stream_read,
            transition_read,
            None,
            None,
        );
        assert_eq!(text.matches('?').count(), values.len(), "{text}");
        (text, values)
    }

    /// The condition of the `tables` write and the values it binds, in order,
    /// with neither a WarmThroughput nor a stream change, with each alone, and
    /// with both, and with on-demand ceilings and a capacity change. Every
    /// case is also conditional on `table_id`, bound first, and on a status
    /// other than DELETING.
    #[test]
    fn the_tables_write_condition_binds_its_values_in_the_order_of_its_parts() {
        assert_eq!(
            condition(None, None),
            (
                "IF table_id = ? AND table_status != 'DELETING'".to_owned(),
                vec![Value::from(TID)]
            )
        );

        let warm_only =
            "IF table_id = ? AND table_status != 'DELETING' AND warm_throughput = ?".to_owned();
        assert_eq!(
            condition(Some(Some(WARM)), None),
            (warm_only.clone(), vec![Value::from(TID), Value::from(WARM)])
        );
        assert_eq!(
            condition(Some(None), None),
            (warm_only, vec![Value::from(TID), Value::Null])
        );

        // On-demand ceilings bind the text read: null on a table created
        // without them.
        let on_demand =
            "IF table_id = ? AND table_status != 'DELETING' AND on_demand_throughput = ?"
                .to_owned();
        assert_eq!(
            condition_of(None, Some(Some(ODT)), None, None),
            (on_demand.clone(), vec![Value::from(TID), Value::from(ODT)])
        );
        assert_eq!(
            condition_of(None, Some(None), None, None),
            (on_demand, vec![Value::from(TID), Value::Null])
        );
        assert_eq!(
            condition_of(Some(Some(WARM)), Some(Some(ODT)), None, None),
            (
                "IF table_id = ? AND table_status != 'DELETING' AND warm_throughput = ? \
                 AND on_demand_throughput = ?"
                    .to_owned(),
                vec![Value::from(TID), Value::from(WARM), Value::from(ODT)]
            )
        );

        // A table created without a stream has both stream columns null, so
        // its first enable binds two nulls. `table_id` keeps a row that does
        // not exist from meeting the condition.
        let stream_only = "IF table_id = ? AND table_status != 'DELETING' \
             AND stream_specification = ? AND stream_label = ?"
            .to_owned();
        assert_eq!(
            condition(None, Some((None, None))),
            (
                stream_only.clone(),
                vec![Value::from(TID), Value::Null, Value::Null]
            )
        );
        assert_eq!(
            condition(None, Some((Some(SPEC), Some(LABEL)))),
            (
                stream_only,
                vec![Value::from(TID), Value::from(SPEC), Value::from(LABEL)]
            )
        );

        assert_eq!(
            condition(Some(Some(WARM)), Some((Some(SPEC), None))),
            (
                "IF table_id = ? AND table_status != 'DELETING' AND warm_throughput = ? AND stream_specification = ? \
                 AND stream_label = ?"
                    .to_owned(),
                vec![
                    Value::from(TID),
                    Value::from(WARM),
                    Value::from(SPEC),
                    Value::Null
                ]
            )
        );

        // A capacity change binds the `status_transition_at` it read: null on
        // a table that never opened a window.
        let window = "IF table_id = ? AND table_status != 'DELETING' AND status_transition_at = ?"
            .to_owned();
        assert_eq!(
            condition_of(None, None, None, Some(None)),
            (window.clone(), vec![Value::from(TID), Value::Null])
        );
        assert_eq!(
            condition_of(None, None, None, Some(Some(1_764_000_000_000))),
            (
                window,
                vec![Value::from(TID), Value::from(1_764_000_000_000_i64)]
            )
        );

        // A counted TableClass change binds the `table_class_updates` it
        // read: null on a table whose class never changed.
        let class =
            "IF table_id = ? AND table_status != 'DELETING' AND table_class_updates = ?".to_owned();
        for read in [None, Some("[1797000000]")] {
            assert_eq!(
                tables_write_condition(TID, None, None, None, None, Some(read), None),
                (class.clone(), vec![Value::from(TID), Value::from(read)])
            );
        }

        // A request that sets units binds the `provisioned_throughput` it
        // read: null on a table with no stored units.
        let units = "IF table_id = ? AND table_status != 'DELETING' AND provisioned_throughput = ?";
        for read in [None, Some(r#"{"ReadCapacityUnits":5}"#)] {
            assert_eq!(
                tables_write_condition(TID, None, None, None, None, None, Some(read)),
                (units.to_owned(), vec![Value::from(TID), Value::from(read)])
            );
        }
    }
}
