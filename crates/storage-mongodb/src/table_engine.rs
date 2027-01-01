// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `TableEngine` trait implementation for `MongoEngine`.

use crate::data::stored::StoredDoc;
use bson::{Document, doc};
use futures::future::BoxFuture;
use mongodb::IndexModel;
use mongodb::options::{Collation, IndexOptions};

use extenddb_core::types::{
    AttributeDefinition, BillingMode, BillingModeSummary, CreateTableInput, DeleteTableInput,
    DescribeTableInput, GsiDescription, IndexInfo, IndexType, KeySchemaElement, ListTablesInput,
    ListTablesOutput, LsiDescription, OnDemandThroughput, ProvisionedThroughput,
    ProvisionedThroughputDescription, ScalarAttributeType, SseDescription, SseType,
    TableDescription, TableKeyInfo, TableStatus, UpdateTableInput,
};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    StoredCapacity, TableThroughputRecord, answer_status, capacity_change_in_window,
    changes_capacity, class_change_in_window, effective_attribute_definitions, enters_updating,
    index_arn, merge_attribute_definitions, reported_status, sk_info, stream_arn, table_arn,
    table_class_updates, table_throughput_description,
};

use crate::MongoEngine;
use crate::data::data_collection_name;

impl TableEngine for MongoEngine {
    fn create_table(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move { self.create_table_impl(&account_id, input, false).await })
    }

    fn delete_table(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move { self.delete_table_impl(&account_id, input).await })
    }

    fn describe_table(
        &self,
        account_id: &str,
        input: DescribeTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move {
            self.describe_table_impl(&account_id, &input.table_name)
                .await
        })
    }

    fn list_tables(
        &self,
        account_id: &str,
        input: ListTablesInput,
    ) -> BoxFuture<'_, Result<ListTablesOutput, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move { self.list_tables_impl(&account_id, input).await })
    }

    fn update_table(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move { self.update_table_impl(&account_id, input).await })
    }

    fn table_key_info(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TableKeyInfo, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move { self.table_key_info_impl(&account_id, &table_name).await })
    }

    fn index_info(
        &self,
        account_id: &str,
        table_name: &str,
        index_name: &str,
    ) -> BoxFuture<'_, Result<IndexInfo, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let index_name = index_name.to_string();
        Box::pin(async move {
            self.index_info_impl(&account_id, &table_name, &index_name)
                .await
        })
    }

    fn index_info_by_table_id(
        &self,
        table_id: &str,
        index_name: &str,
    ) -> BoxFuture<'_, Result<IndexInfo, StorageError>> {
        let table_id = table_id.to_string();
        let index_name = index_name.to_string();
        Box::pin(async move {
            self.index_info_by_table_id_impl(&table_id, &index_name)
                .await
        })
    }
}

impl MongoEngine {
    /// Create a table. When `defer_active` is set (the restore path), the row
    /// is written `CREATING` with **no** scheduled transition, so the
    /// background worker will not flip it to `ACTIVE`; the caller schedules the
    /// transition only after it has finished populating the table. Normal
    /// `CreateTable` passes `false` and gets the usual timed transition.
    pub(crate) async fn create_table_impl(
        &self,
        account_id: &str,
        input: CreateTableInput,
        defer_active: bool,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(account_id, input, defer_active, None)
            .await
    }

    /// Create a restore target with its provenance and its RUNNING job
    /// record in its first catalog document, so nothing ever observes an
    /// unregistered or unowned target. When the registration carries a
    /// session, the document is inserted in that session's transaction and
    /// the transaction is committed right after the insert, before the
    /// target's collections and indexes are created; a transaction the
    /// server aborted for a write conflict is reported as `Transient`, with
    /// nothing created, so the caller re-runs it.
    pub(crate) async fn create_table_for_restore(
        &self,
        account_id: &str,
        input: CreateTableInput,
        registration: &mut crate::backup_engine::RestoreRegistration<'_>,
    ) -> Result<TableDescription, StorageError> {
        self.create_table_impl_inner(account_id, input, true, Some(registration))
            .await
    }

    async fn create_table_impl_inner(
        &self,
        account_id: &str,
        input: CreateTableInput,
        defer_active: bool,
        restore: Option<&mut crate::backup_engine::RestoreRegistration<'_>>,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;
        let input = extenddb_storage::stream_lineage::without_disabled_specification(input);

        let table_id = uuid::Uuid::new_v4().to_string();
        let table_arn_val = table_arn(&self.region, account_id, &input.table_name);
        let billing_mode = input.billing_mode.unwrap_or(BillingMode::Provisioned);
        let deletion_protection = input.deletion_protection_enabled.unwrap_or(false);

        let now = time::OffsetDateTime::now_utc();
        // Keep the sub-second part. bson::DateTime stores milliseconds, and
        // the transaction ConsumedCapacity order sorts tables by this value,
        // so whole seconds make two tables created in the same second tie and
        // fall back to name order, which the service does not do.
        let creation_millis = now.unix_timestamp() * 1000 + i64::from(now.millisecond());
        let creation_epoch = creation_millis as f64 / 1000.0;

        // Build the table metadata document
        let key_schema_bson =
            bson::to_bson(&input.key_schema).map_err(|e| StorageError::Internal(e.to_string()))?;
        let attr_defs_bson = bson::to_bson(&input.attribute_definitions)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let billing_str = match billing_mode {
            BillingMode::Provisioned => "PROVISIONED",
            BillingMode::PayPerRequest => "PAY_PER_REQUEST",
        };
        let pt_bson = input
            .provisioned_throughput
            .as_ref()
            .map(bson::to_bson)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let stream_bson = input
            .stream_specification
            .as_ref()
            .map(bson::to_bson)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Compute stream label early so it's stored in the table document
        let stream_label_opt = if input
            .stream_specification
            .as_ref()
            .is_some_and(|ss| ss.stream_enabled)
        {
            Some(extenddb_storage::util::format_stream_label(now))
        } else {
            None
        };
        let stream_label_bson = stream_label_opt
            .as_ref()
            .map_or(bson::Bson::Null, |l| bson::Bson::String(l.clone()));

        // Persist TableClass / SSESpecification / OnDemandThroughput on the
        // catalog doc so DescribeTable can return TableClassSummary,
        // SSEDescription, and OnDemandThroughput respectively. Mirrors the
        // postgres backend at storage-postgres/src/create_table.rs:100-102.
        let table_class_bson = input
            .table_class
            .as_deref()
            .map_or(bson::Bson::Null, |tc| bson::Bson::String(tc.to_owned()));
        let sse_spec_bson = input.sse_specification.as_ref().map_or_else(
            || bson::Bson::Null,
            |v| bson::to_bson(v).unwrap_or(bson::Bson::Null),
        );
        let on_demand_bson = input.on_demand_throughput.as_ref().map_or_else(
            || bson::Bson::Null,
            |v| bson::to_bson(v).unwrap_or(bson::Bson::Null),
        );

        // Enter CREATING with a scheduled transition to ACTIVE, unless
        // control_plane_delay_seconds is 0 (then go straight to ACTIVE). The
        // background control_plane_worker flips CREATING -> ACTIVE once the
        // transition time passes; during the window data-plane ops on the
        // table return ResourceNotFound, matching DynamoDB and the postgres
        // backend.
        let delay_secs = self.control_plane_delay_seconds().await;
        // WarmThroughput as sent, reported back and acted on by nothing.
        // UPDATING for the same delay the CREATING to ACTIVE flip takes.
        let (warm_record, warm_bson) = crate::warm_throughput::warm_record_bson_for_create(
            input.warm_throughput.as_ref(),
            delay_secs,
        )?;
        let (table_status, status_transition_at): (&str, bson::Bson) = if defer_active {
            // Restore path: enter CREATING with no scheduled transition. The
            // caller flips the table to ACTIVE (or schedules the transition)
            // only after the data copy completes, so ACTIVE never precedes a
            // populated table.
            ("CREATING", bson::Bson::Null)
        } else if delay_secs <= 0.0 {
            ("ACTIVE", bson::Bson::Null)
        } else {
            let at = bson::DateTime::now().timestamp_millis() + (delay_secs * 1000.0) as i64;
            (
                "CREATING",
                bson::Bson::DateTime(bson::DateTime::from_millis(at)),
            )
        };

        let mut table_doc = doc! {
            "_id": { "account_id": account_id, "table_name": &input.table_name },
            "key_schema": key_schema_bson,
            "attribute_definitions": attr_defs_bson,
            "billing_mode": billing_str,
            "provisioned_throughput": pt_bson.unwrap_or(bson::Bson::Null),
            "stream_specification": stream_bson.unwrap_or(bson::Bson::Null),
            "table_status": table_status,
            // Due once the indexes exist, below.
            "status_transition_at": crate::worker_store::create_finish_due(&status_transition_at),
            "creation_date_time": bson::DateTime::from_millis(creation_millis),
            "table_size_bytes": 0_i64,
            "item_count": 0_i64,
            "table_arn": &table_arn_val,
            "table_id": &table_id,
            "deletion_protection_enabled": deletion_protection,
            "ttl_attribute": bson::Bson::Null,
            "stream_label": stream_label_bson,
            "table_class": table_class_bson,
            "sse_specification": sse_spec_bson,
            "on_demand_throughput": on_demand_bson,
            "warm_throughput": warm_bson,
        };
        if let Some(registration) = restore.as_deref() {
            registration.insert_into(&mut table_doc);
        }

        let tables_coll = self.catalog_db.collection::<Document>("tables");
        let for_restore = restore.is_some();
        let mut restore = restore;
        let inserted = match restore
            .as_deref_mut()
            .and_then(|registration| registration.session.as_deref_mut())
        {
            Some(session) => tables_coll.insert_one(table_doc).session(session).await,
            None => tables_coll.insert_one(table_doc).await,
        };
        // A manifest record's first heartbeat is rewritten with the server's
        // clock in the same transaction (nothing for a legacy one).
        let inserted = match inserted {
            Ok(_) => match restore.as_deref_mut() {
                Some(registration) => {
                    registration
                        .stamp_server_clock(&tables_coll, &table_id)
                        .await
                }
                None => Ok(()),
            },
            Err(e) => Err(e),
        };
        let mut session = restore.and_then(|registration| registration.session.as_deref_mut());
        if let Err(e) = inserted {
            if let Some(session) = session {
                let _ = session.abort_transaction().await;
            }
            if crate::data_engine::is_duplicate_key(&e) {
                return Err(self
                    .name_taken_error(&tables_coll, account_id, &input.table_name, for_restore)
                    .await);
            }
            if crate::data_engine::is_transient_write_conflict(&e) {
                return Err(StorageError::Transient(format!(
                    "the registration of {} lost a write conflict: {e}",
                    input.table_name
                )));
            }
            return Err(StorageError::Internal(e.to_string()));
        }
        // The registration's first heartbeat on the server's clock: an insert
        // cannot carry `$$NOW`, so the inserted record holds the process's
        // clock for the length of this transaction and this pipeline update,
        // in the same transaction, replaces it before anything commits. Every
        // heartbeat the reconciler ever reads is therefore on the database's
        // clock, and a host whose clock is behind the server's by more than
        // `stale_job_after_secs` cannot make another server list its new
        // restore dead.
        if for_restore {
            let stamped = {
                let update = tables_coll.update_one(
                    doc! {
                        "_id": { "account_id": account_id, "table_name": &input.table_name },
                        "table_id": &table_id,
                    },
                    vec![doc! { "$set": {
                        crate::backup_catalog::RESTORE_JOB_HEARTBEAT: "$$NOW",
                    } }],
                );
                match session.as_deref_mut() {
                    Some(session) => update.session(session).await,
                    None => update.await,
                }
            };
            if let Err(e) = stamped {
                if let Some(session) = session {
                    let _ = session.abort_transaction().await;
                }
                if crate::data_engine::is_transient_write_conflict(&e) {
                    return Err(StorageError::Transient(format!(
                        "the registration of {} lost a write conflict: {e}",
                        input.table_name
                    )));
                }
                return Err(StorageError::Internal(e.to_string()));
            }
        }
        // The registration's transaction ends here, before any collection is
        // created, so an aborted one leaves nothing behind.
        if let Some(session) = session {
            match self.commit_write_transaction(session, None).await? {
                crate::data_engine::CommitOutcome::Committed => {}
                crate::data_engine::CommitOutcome::RerunBody(_) => {
                    return Err(StorageError::Transient(format!(
                        "the registration of {} was aborted at commit",
                        input.table_name
                    )));
                }
            }
        }

        // Create the data collection with appropriate indexes
        let coll_name = data_collection_name(&table_id);
        self.data_db
            .create_collection(&coll_name)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let data_coll = self.data_db.collection::<StoredDoc>(&coll_name);

        // Create index based on sort key type
        if let Some((_, sk_type)) = sk_info(&input.key_schema, &input.attribute_definitions) {
            let sk_field = match sk_type {
                ScalarAttributeType::S => "sk_s",
                ScalarAttributeType::N => "sk_n",
                ScalarAttributeType::B => "sk_b",
            };
            let index_keys = doc! { "pk": 1, sk_field: 1 };
            let mut index_opts = IndexOptions::builder().unique(true).build();
            // Use simple collation for string sort keys (byte-order)
            if sk_type == ScalarAttributeType::S {
                index_opts.collation =
                    Some(Collation::builder().locale("simple".to_string()).build());
            }
            let index = IndexModel::builder()
                .keys(index_keys)
                .options(index_opts)
                .build();
            data_coll
                .create_index(index)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        } else {
            // PK-only index
            let index = IndexModel::builder()
                .keys(doc! { "pk": 1 })
                .options(IndexOptions::builder().unique(true).build())
                .build();
            data_coll
                .create_index(index)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Initialize stream shards if streaming is enabled. shard_id is
        // derived from table_id (UUID), never table_name, and names the
        // stream's label and view type (`extenddb_storage::stream_lineage`).
        if let (Some(label), Some(view_type)) = (
            stream_label_opt.as_deref(),
            input
                .stream_specification
                .as_ref()
                .and_then(|s| s.stream_view_type),
        ) {
            self.init_stream_shards(&table_id, label, view_type).await?;
        }

        // Handle GSI creation
        let gsi_descriptions = if let Some(ref gsis) = input.global_secondary_indexes {
            let mut descs = Vec::new();
            for gsi in gsis {
                let index_id = uuid::Uuid::new_v4().to_string();
                let index_arn_val =
                    index_arn(&self.region, account_id, &input.table_name, &gsi.index_name);

                // Store index metadata in catalog
                let key_schema_bson = bson::to_bson(&gsi.key_schema)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let projection_bson = bson::to_bson(&gsi.projection)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let index_pt_bson = gsi
                    .provisioned_throughput
                    .as_ref()
                    .map(bson::to_bson)
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                // A GSI that CreateTable creates has the table's status, and
                // becomes ACTIVE with the table in
                // `process_control_plane_transitions`: the service reports it
                // CREATING until the table is ACTIVE (measured in us-east-1 on
                // 2026-12-18). A restore target's GSIs are CREATING until the
                // restore's backfill fills them.
                let index_status = table_status;
                let backfill_mode = if defer_active { Some("restore") } else { None };
                let (gsi_warm_record, gsi_warm_bson) =
                    crate::warm_throughput::warm_record_bson_for_create(
                        gsi.warm_throughput.as_ref(),
                        delay_secs,
                    )?;
                let mut index_doc = doc! {
                    "_id": { "table_id": &table_id, "index_name": &gsi.index_name },
                    "index_id": &index_id,
                    "index_type": "GSI",
                    "key_schema": key_schema_bson,
                    "projection": projection_bson,
                    "index_status": index_status,
                    "provisioned_throughput": index_pt_bson.unwrap_or(bson::Bson::Null),
                    "warm_throughput": gsi_warm_bson,
                };
                if let Some(mode) = backfill_mode {
                    index_doc.insert("backfill_mode", mode);
                }

                self.catalog_db
                    .collection::<Document>("indexes")
                    .insert_one(index_doc)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                self.create_index_data_collection(
                    &index_id,
                    &gsi.key_schema,
                    &input.key_schema,
                    &input.attribute_definitions,
                )
                .await?;

                descs.push(GsiDescription {
                    index_name: gsi.index_name.clone(),
                    key_schema: gsi.key_schema.clone(),
                    projection: gsi.projection.clone(),
                    index_status: index_status.to_string(),
                    provisioned_throughput: Some(throughput_description(
                        gsi.provisioned_throughput.as_ref(),
                    )),
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn_val,
                    warm_throughput: None,
                    warm_throughput_record: gsi_warm_record,
                });
            }
            Some(descs)
        } else {
            None
        };

        // Handle LSI creation
        let lsi_descriptions = if let Some(ref lsis) = input.local_secondary_indexes {
            let mut descs = Vec::new();
            for lsi in lsis {
                let index_id = uuid::Uuid::new_v4().to_string();
                let index_arn_val =
                    index_arn(&self.region, account_id, &input.table_name, &lsi.index_name);

                let key_schema_bson = bson::to_bson(&lsi.key_schema)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let projection_bson = bson::to_bson(&lsi.projection)
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                let index_status = if defer_active { "CREATING" } else { "ACTIVE" };
                let backfill_mode = if defer_active { Some("restore") } else { None };
                let mut index_doc = doc! {
                    "_id": { "table_id": &table_id, "index_name": &lsi.index_name },
                    "index_id": &index_id,
                    "index_type": "LSI",
                    "key_schema": key_schema_bson,
                    "projection": projection_bson,
                    "index_status": index_status,
                    "provisioned_throughput": bson::Bson::Null,
                };
                if let Some(mode) = backfill_mode {
                    index_doc.insert("backfill_mode", mode);
                }

                self.catalog_db
                    .collection::<Document>("indexes")
                    .insert_one(index_doc)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                self.create_index_data_collection(
                    &index_id,
                    &lsi.key_schema,
                    &input.key_schema,
                    &input.attribute_definitions,
                )
                .await?;

                descs.push(LsiDescription {
                    index_name: lsi.index_name.clone(),
                    key_schema: lsi.key_schema.clone(),
                    projection: lsi.projection.clone(),
                    index_size_bytes: 0,
                    item_count: 0,
                    index_arn: index_arn_val,
                });
            }
            Some(descs)
        } else {
            None
        };

        // Build stream ARN from pre-computed label
        let stream_arn_opt = stream_label_opt
            .as_ref()
            .map(|label| stream_arn(&self.region, account_id, &input.table_name, label));

        let pt_desc = throughput_description(input.provisioned_throughput.as_ref());

        let billing_summary = if billing_mode == BillingMode::PayPerRequest {
            Some(BillingModeSummary {
                billing_mode: BillingMode::PayPerRequest,
                last_update_to_pay_per_request_date_time: Some(creation_epoch),
            })
        } else {
            None
        };

        // Store initial tags if provided
        if let Some(ref tags) = input.tags {
            let tags_coll = self.catalog_db.collection::<Document>("tags");
            for tag in tags {
                tags_coll
                    .update_one(
                        doc! { "resource_arn": &table_arn_val, "tag_key": &tag.key },
                        doc! { "$set": { "resource_arn": &table_arn_val, "tag_key": &tag.key, "tag_value": &tag.value } },
                    )
                    .upsert(true)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
        }

        // Every index document exists now, so the transition becomes due: a
        // pass that activated the table before the last one was written
        // would leave that GSI CREATING on an ACTIVE table
        // (`worker_store::CREATE_FINISH_AFTER`). A table that a DeleteTable
        // marked meanwhile keeps its mark.
        if matches!(status_transition_at, bson::Bson::DateTime(_)) {
            tables_coll
                .update_one(
                    doc! {
                        "_id": { "account_id": account_id, "table_name": &input.table_name },
                        "table_id": &table_id,
                        "table_status": "CREATING",
                    },
                    doc! { "$set": { "status_transition_at": status_transition_at } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // A restore target's DDL is complete here: the data collection, its
        // unique key index and every GSI and LSI metadata document and data
        // collection exist. The record was committed before any of them (the
        // registration's transaction ends at the catalog insert), so the
        // record carries `restore_job.ddl_done = false` until this write,
        // and the reconciler's resume refuses a record left unmarked by an
        // owner that died in between (`restore_target_ready`), rather than
        // resuming into a target that is missing its indexes.
        if for_restore {
            tables_coll
                .update_one(
                    doc! { "table_id": &table_id },
                    doc! { "$set": { crate::backup_catalog::RESTORE_JOB_DDL_DONE: true } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Derive the SSEDescription from the SSESpecification, mirroring the
        // postgres backend (table_helpers.rs:329-346). The specification's
        // `Enabled: true` becomes a KMS-status ENABLED description with a
        // synthesized ARN. Anything else omits the field.
        let sse_description = input.sse_specification.as_ref().and_then(|spec| {
            let enabled = spec
                .get("Enabled")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if enabled {
                Some(SseDescription {
                    status: "ENABLED".to_owned(),
                    sse_type: Some(SseType::KMS),
                    kms_master_key_arn: Some(format!(
                        "arn:aws:kms:{}:{}:key/default",
                        self.region, account_id
                    )),
                })
            } else {
                None
            }
        });
        let table_class_summary = input
            .table_class
            .as_deref()
            .map(|tc| serde_json::json!({ "TableClass": tc }));

        Ok(TableDescription {
            table_name: input.table_name,
            key_schema: input.key_schema,
            attribute_definitions: input.attribute_definitions,
            table_status: if table_status == "CREATING" {
                TableStatus::Creating
            } else {
                TableStatus::Active
            },
            creation_date_time: Some(creation_epoch),
            table_size_bytes: 0,
            item_count: 0,
            table_arn: table_arn_val,
            table_id,
            provisioned_throughput: pt_desc,
            billing_mode_summary: billing_summary,
            table_throughput_mode_summary: None,
            global_secondary_indexes: gsi_descriptions,
            local_secondary_indexes: lsi_descriptions,
            stream_specification: input.stream_specification,
            latest_stream_arn: stream_arn_opt,
            latest_stream_label: stream_label_opt,
            deletion_protection_enabled: deletion_protection,
            sse_description,
            table_class_summary,
            on_demand_throughput: input.on_demand_throughput,
            warm_throughput_record: warm_record,
            // Fields for features this backend does not implement, vector
            // indexes today, take their defaults. Adding one to
            // TableDescription then does not break this build.
            ..Default::default()
        })
    }

    async fn delete_table_impl(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;

        // Fetch the table first
        let desc = self
            .describe_table_impl(account_id, &input.table_name)
            .await?;

        // The document stays, marked DELETING, while the collections drop
        // below. A second DeleteTable in that window is refused the way the
        // service refuses it (measured 2026-10-24), before the deletion
        // protection check, as the SQL backends order it.
        if desc.table_status == TableStatus::Deleting {
            return Err(StorageError::TableBeingDeleted(input.table_name.clone()));
        }

        // Check deletion protection
        if desc.deletion_protection_enabled {
            return Err(StorageError::DeletionProtected(input.table_name.clone()));
        }

        // Restore targets have no ordinary timed CREATING transition: the
        // restore worker owns the name until the item and index copy completes.
        // Deleting one mid-copy can leave orphaned physical collections, so
        // match the SQL backends and DynamoDB by refusing it while CREATING.
        if desc.table_status == TableStatus::Creating && desc.restore_summary.is_some() {
            return Err(StorageError::IndexesInUse(format!(
                "Attempt to change a resource which is still in use: Table is being restored: {}",
                input.table_name
            )));
        }

        // Mark as DELETING, conditioned on the document still being the one
        // described above and not yet DELETING. Two concurrent DeleteTable
        // calls both read the ACTIVE document; only one update matches. The
        // table id in the filter keeps a stalled call from marking a table
        // created into the same name after this one was gone. The mark also
        // sets the time from which the control plane finishes the delete if
        // this call stops before it does (`worker_store.rs`).
        let tables_coll = self.catalog_db.collection::<Document>("tables");
        let marked = tables_coll
            .update_one(
                doc! {
                    "_id": { "account_id": account_id, "table_name": &input.table_name },
                    "table_id": &desc.table_id,
                    "table_status": { "$ne": "DELETING" },
                },
                doc! { "$set": {
                    "table_status": "DELETING",
                    "status_transition_at": crate::worker_store::delete_finish_due(),
                } },
            )
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        if marked.matched_count == 0 {
            // The document this call read is now DELETING or already removed,
            // and only a concurrent DeleteTable does either: this call lost the
            // race. The service answers the second of two concurrent calls on
            // an ACTIVE table with the DELETING sentence (measured 2026-10-25,
            // five rounds of five), whether or not the first has finished by
            // the time the second looks again.
            return Err(StorageError::TableBeingDeleted(input.table_name.clone()));
        }

        // The rest of the delete runs in a task of its own, which the request
        // awaits. A client that gives up on the call (a read timeout, a closed
        // connection) drops the request future, and dropping it detaches the
        // task rather than cancelling it, so a delete stalled behind a lock
        // still finishes once the lock is released. A step that fails, or a
        // process that dies, leaves the document DELETING for the control
        // plane to finish.
        let engine = self.clone();
        let (account, name) = (account_id.to_owned(), input.table_name.clone());
        let (table_id, table_arn) = (desc.table_id.clone(), desc.table_arn.clone());
        tokio::spawn(async move {
            engine
                .finish_table_delete(&account, &name, &table_id, &table_arn)
                .await
        })
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))??;

        Ok(TableDescription {
            table_status: TableStatus::Deleting,
            ..desc
        })
    }

    /// The steps of a `DeleteTable` after its document is marked `DELETING`:
    /// drop the data and index collections, remove the stream state, then
    /// remove the document and the tags together. `DeleteTable` runs them in
    /// the request, and the control plane runs them for a document a
    /// `DeleteTable` left `DELETING` (`worker_store.rs`). Two runs of one
    /// delete can overlap: the request's task, still waiting on a drop when
    /// the mark's due time passes, and a control-plane pass. Each step is
    /// idempotent and keyed by the table id, except the tags, which are keyed
    /// by the ARN and go only with this table id's `DELETING` document. A
    /// second run, alongside the first or after a table was created into the
    /// same name, removes what is left of this table and nothing of the new
    /// one.
    pub(crate) async fn finish_table_delete(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        table_arn: &str,
    ) -> Result<(), StorageError> {
        // Drop the data collection
        self.drop_collection_if_exists(&data_collection_name(table_id))
            .await?;
        crate::metadata_engine::forget_ttl_cycle(
            &self
                .data_db
                .collection::<StoredDoc>(&data_collection_name(table_id)),
        );

        // The table is already DELETING, so data-plane readers are rejected;
        // unlike individual index deletion, physical cleanup can safely occur
        // before deleting the catalog metadata.
        // Drop each physical GSI/LSI collection before deleting its catalog
        // metadata. The index documents are stored separately from the table
        // document, so dropping the base collection alone does not remove
        // `_ddb_<index_id>` collections.
        self.drop_index_collections_for_table(table_id).await?;

        self.gsi_cache_invalidate(table_id);

        // Delete stream_shards, stream_records, and their sequence counters
        // for this table. Prevents a table recreated with the same name
        // (which will get a fresh table_id) from inheriting the deleted
        // table's stream history. RFC-0003 §8.2 (table-name reuse).
        self.cleanup_stream_state_for_table(table_id).await?;

        // Remove the document and the tags in one transaction, so no tag
        // outlives the document, and remove the tags only when this call
        // removed this table id's DELETING document: tags are keyed by the
        // ARN, which a table created into the same name shares. Until then
        // authorization's `aws:ResourceTag` reads see the tags while the table
        // reads DELETING (#604); ListTagsOfResource is unaffected, since its
        // existence check refuses a table that is not ACTIVE. A write
        // conflict aborts the transaction with nothing removed. The writer it
        // met is another run of these steps, claiming or removing the
        // document, so the document is left to that run, or to the control
        // plane if it stays DELETING.
        match self
            .remove_deleting_document(account_id, table_name, table_id, table_arn)
            .await
        {
            Ok(()) => Ok(()),
            Err(e) if crate::data_engine::is_transient_write_conflict(&e) => Ok(()),
            Err(e) => Err(StorageError::Internal(e.to_string())),
        }
    }

    /// The last step of [`Self::finish_table_delete`]: in one transaction,
    /// delete this table id's `DELETING` document and, only when that
    /// removed it, the tags of `table_arn`.
    async fn remove_deleting_document(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        table_arn: &str,
    ) -> mongodb::error::Result<()> {
        let mut session = self.client.start_session().await?;
        session
            .start_transaction()
            .with_options(
                mongodb::options::TransactionOptions::builder()
                    .write_concern(crate::majority_write_concern(self.client.write_concern()))
                    .build(),
            )
            .await?;
        let removed = self
            .catalog_db
            .collection::<Document>("tables")
            .delete_one(doc! {
                "_id": { "account_id": account_id, "table_name": table_name },
                "table_id": table_id,
                "table_status": "DELETING",
            })
            .session(&mut session)
            .await?;
        if removed.deleted_count == 1 {
            self.catalog_db
                .collection::<Document>("tags")
                .delete_many(doc! { "resource_arn": table_arn })
                .session(&mut session)
                .await?;
        }
        session.commit_transaction().await
    }

    /// An UpdateTable's `$set` of the table document (when `update_doc` has
    /// fields) and the new units of each index in `units`, in one session
    /// transaction. `Ok(false)` when `filter` matches no table document;
    /// `IndexNotFound` when an index is not a GSI of table `table_id`. Either
    /// way nothing is written. A transaction that lost a write conflict, for
    /// example to an index Delete, is re-run.
    async fn set_table_and_index_units(
        &self,
        filter: Document,
        update_doc: &Document,
        table_id: &str,
        units: &[(&String, extenddb_core::types::ProvisionedThroughput)],
    ) -> Result<bool, StorageError> {
        use crate::data_engine::{CommitOutcome, TRANSIENT_RETRY_ATTEMPTS, TxErr, backoff_sleep};
        let internal = |e: mongodb::error::Error| StorageError::Internal(e.to_string());
        let tables = self.catalog_db.collection::<Document>("tables");
        let indexes = self.catalog_db.collection::<Document>("indexes");
        let mut session = self.client.start_session().await.map_err(internal)?;
        let tx_options = self.write_transaction_options();
        for attempt in 0..TRANSIENT_RETRY_ATTEMPTS {
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(internal)?;
            let body: Result<bool, TxErr> = async {
                if !update_doc.is_empty() {
                    let set = tables
                        .update_one(filter.clone(), doc! { "$set": update_doc })
                        .session(&mut session)
                        .await?;
                    if set.matched_count == 0 {
                        return Ok(false);
                    }
                }
                for (index_name, pt) in units {
                    let pt_bson = bson::to_bson(pt)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let written = indexes
                        .update_one(
                            doc! {
                                "_id": { "table_id": table_id, "index_name": *index_name },
                                "index_type": "GSI",
                            },
                            doc! { "$set": { "provisioned_throughput": pt_bson } },
                        )
                        .session(&mut session)
                        .await?;
                    if written.matched_count == 0 {
                        return Err(StorageError::IndexNotFound((*index_name).clone()).into());
                    }
                }
                Ok(true)
            }
            .await;
            match body {
                Ok(false) => {
                    let _ = session.abort_transaction().await;
                    return Ok(false);
                }
                Ok(true) => match self.commit_write_transaction(&mut session, None).await? {
                    CommitOutcome::Committed => return Ok(true),
                    CommitOutcome::RerunBody(_) => backoff_sleep(attempt).await,
                },
                Err(TxErr::Transient(_)) => {
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                }
                Err(TxErr::Fatal(e)) => {
                    let _ = session.abort_transaction().await;
                    return Err(e);
                }
            }
        }
        Err(StorageError::Internal(format!(
            "UpdateTable of table {table_id} did not commit after {TRANSIENT_RETRY_ATTEMPTS} \
             conflicting attempts"
        )))
    }

    pub(crate) async fn describe_table_impl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;

        let tables_coll = self.catalog_db.collection::<Document>("tables");
        let table_doc = tables_coll
            .find_one(doc! { "_id": { "account_id": account_id, "table_name": table_name } })
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?
            .ok_or_else(|| StorageError::TableNotFound(table_name.to_string()))?;

        self.doc_to_table_description(&table_doc).await
    }

    async fn list_tables_impl(
        &self,
        account_id: &str,
        input: ListTablesInput,
    ) -> Result<ListTablesOutput, StorageError> {
        Self::validate_account_id(account_id)?;

        use futures::TryStreamExt;

        let limit = i64::from(input.limit.unwrap_or(100));
        let tables_coll = self.catalog_db.collection::<Document>("tables");

        let mut filter = doc! { "_id.account_id": account_id };
        if let Some(ref start) = input.exclusive_start_table_name {
            filter.insert("_id.table_name", doc! { "$gt": start });
        }

        let opts = mongodb::options::FindOptions::builder()
            .sort(doc! { "_id.table_name": 1 })
            .limit(limit + 1)
            .projection(doc! { "_id.table_name": 1 })
            .build();

        let cursor = tables_coll
            .find(filter)
            .with_options(opts)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let docs: Vec<Document> = cursor
            .try_collect()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let names: Vec<String> = docs
            .iter()
            .filter_map(|d| {
                d.get_document("_id")
                    .ok()
                    .and_then(|id| id.get_str("table_name").ok())
                    .map(std::string::ToString::to_string)
            })
            .collect();

        #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
        let limit_usize = limit as usize;

        if names.len() > limit_usize {
            Ok(ListTablesOutput {
                last_evaluated_table_name: Some(names[limit_usize - 1].clone()),
                table_names: names[..limit_usize].to_vec(),
            })
        } else {
            Ok(ListTablesOutput {
                table_names: names,
                last_evaluated_table_name: None,
            })
        }
    }

    async fn update_table_impl(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;

        let tables_coll = self.catalog_db.collection::<Document>("tables");
        let table_filter =
            doc! { "_id": { "account_id": account_id, "table_name": &input.table_name } };

        // Refuse a table that is not ACTIVE, as the other three backends do
        // under their row lock. Without this a CREATING restore target
        // accepted billing-mode, GSI, stream and deletion-protection changes
        // mid-copy and the finished table was not what the backup described.
        // This backend has no transaction around UpdateTable, so the check is
        // repeated as an ACTIVE filter on the catalog writes to the table
        // document below (the metadata `$set`, the on-demand ceilings and the
        // attribute-definitions `$set`): a table that leaves ACTIVE between
        // this read and any of these writes is refused there. The index inserts, the index collection
        // creation and the stream shard creation are not conditioned on the
        // table's status; only this first check guards them.
        let table_doc = self
            .require_active_table(&tables_coll, &table_filter, &input.table_name)
            .await?;
        // A capacity change is refused inside a window it reads here, and its
        // write below matches only the `status_transition_at` it read, so of
        // changes sent at the same moment one applies.
        let stored_units = table_doc
            .get("provisioned_throughput")
            .and_then(|b| {
                bson::from_bson::<extenddb_core::types::ProvisionedThroughput>(b.clone()).ok()
            })
            .map_or((0, 0), |pt| {
                (pt.read_capacity_units, pt.write_capacity_units)
            });
        let stored = StoredCapacity {
            pay_per_request: table_doc.get_str("billing_mode").ok() == Some("PAY_PER_REQUEST"),
            units: stored_units,
            table_class: table_doc.get_str("table_class").ok(),
        };
        let transition_read = table_doc.get_datetime("status_transition_at").ok().copied();
        let capacity_change = changes_capacity(&input, &stored);
        if capacity_change && transition_read.is_some_and(|at| at > bson::DateTime::now()) {
            return Err(capacity_change_in_window(&input.table_name));
        }
        // A request that sets units writes only over the units it read, so of
        // decreases sent at the same moment with no window (a delay of 0) each
        // one counts.
        let units_read = input.provisioned_throughput.is_some().then(|| {
            table_doc
                .get("provisioned_throughput")
                .cloned()
                .unwrap_or(bson::Bson::Null)
        });
        let opens_window = enters_updating(&input, &stored);
        // Counted on the document read here. The write below of a request that
        // names a TableClass matches only the value read, so of class changes
        // sent at the same moment no more than the limit apply, and none is
        // left uncounted.
        let class_read = table_doc.get_str("table_class_updates").ok();
        let updating = if input.table_class.is_some()
            && transition_read.is_some_and(|at| at > bson::DateTime::now())
        {
            Some(self.control_plane_delay_seconds().await)
        } else {
            None
        };
        let class_updates = match table_class_updates(
            &input,
            stored.table_class,
            class_read,
            time::OffsetDateTime::now_utc().unix_timestamp(),
            updating,
        ) {
            Ok(updates) => updates,
            Err((refusal, store)) => {
                // Matched on the value read, as the write of a counted change
                // below: a value that another request wrote since is kept.
                if let Some(updates) = store {
                    let mut filter = active_table_filter(&table_filter);
                    filter.insert(
                        "table_class_updates",
                        class_read.map_or(bson::Bson::Null, bson::Bson::from),
                    );
                    tables_coll
                        .update_one(filter, doc! { "$set": { "table_class_updates": updates } })
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                }
                return Err(refusal);
            }
        };

        // Reject ProvisionedThroughput when the effective billing mode is
        // PAY_PER_REQUEST. The effective mode is the requested billing_mode
        // when the request changes it, otherwise the table's current mode.
        // Real DynamoDB returns "Neither ReadCapacityUnits nor WriteCapacityUnits
        // can be specified when BillingMode is PAY_PER_REQUEST". Postgres does
        // this same check under a FOR UPDATE row lock in update_table.rs; mongo
        // reads the current billing_mode via find_one and relies on the fact
        // that any concurrent billing-mode change would then be rejected by its
        // own no-op check (not yet implemented — see R-8 followup).
        if input.provisioned_throughput.is_some() {
            let effective_ppr = match input.billing_mode {
                Some(BillingMode::PayPerRequest) => true,
                Some(BillingMode::Provisioned) => false,
                None => {
                    let table_doc = tables_coll
                        .find_one(doc! {
                            "_id": { "account_id": account_id, "table_name": &input.table_name },
                        })
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    table_doc
                        .and_then(|d| d.get_str("billing_mode").ok().map(str::to_owned))
                        .as_deref()
                        == Some("PAY_PER_REQUEST")
                }
            };
            if effective_ppr {
                return Err(StorageError::Validation(
                    "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST".to_owned(),
                ));
            }
        }

        // An index Delete naming no index of the table, or a Create naming
        // one, is refused before the first write, in the order of the index
        // loop below. This backend has no transaction around UpdateTable, so
        // a refusal in that loop leaves the table changes written before it
        // in place. The loop still refuses an index that another request
        // creates or deletes between this read and the loop's write, and the
        // table changes of this request then stay (#2150).
        if let Some(updates) = &input.global_secondary_index_updates {
            let table_id = table_doc
                .get_str("table_id")
                .map_err(|_| StorageError::Internal("missing table_id".to_owned()))?;
            for update in updates {
                let (name, deletes) = match (&update.create, &update.delete) {
                    (Some(create), _) => (&create.index_name, false),
                    (None, Some(delete)) => (&delete.index_name, true),
                    (None, None) => continue,
                };
                let exists = match self.index_info_by_table_id_impl(table_id, name).await {
                    Ok(_) => true,
                    Err(StorageError::IndexNotFound(_)) => false,
                    Err(e) => return Err(e),
                };
                match (deletes, exists) {
                    (true, false) => return Err(StorageError::IndexNotFound(name.clone())),
                    (false, true) => return Err(StorageError::IndexAlreadyExists(name.clone())),
                    _ => {}
                }
            }
        }

        // Build update document
        let mut update_doc = Document::new();

        let clear_provisioned_throughput =
            matches!(input.billing_mode, Some(BillingMode::PayPerRequest));
        if let Some(billing_mode) = &input.billing_mode {
            let billing_str = match billing_mode {
                BillingMode::Provisioned => "PROVISIONED",
                BillingMode::PayPerRequest => "PAY_PER_REQUEST",
            };
            update_doc.insert("billing_mode", billing_str);
            if clear_provisioned_throughput {
                update_doc.insert("provisioned_throughput", bson::Bson::Null);
            }
        }

        // The end of the UPDATING window this request opens, written to
        // `status_transition_at` below.
        let updating_until = if opens_window {
            let delay_secs = self.control_plane_delay_seconds().await;
            (delay_secs > 0.0).then(|| {
                bson::DateTime::from_millis(
                    bson::DateTime::now().timestamp_millis() + (delay_secs * 1000.0) as i64,
                )
            })
        } else {
            None
        };

        if let Some(pt) = &input.provisioned_throughput {
            let record = TableThroughputRecord::for_update(
                table_doc
                    .get("provisioned_throughput")
                    .and_then(|b| bson::from_bson(b.clone()).ok()),
                table_doc.get_str("billing_mode").ok() != Some("PAY_PER_REQUEST"),
                pt,
                updating_until.map(crate::backup_catalog::datetime_epoch_secs),
            );
            let pt_bson =
                bson::to_bson(&record).map_err(|e| StorageError::Internal(e.to_string()))?;
            update_doc.insert("provisioned_throughput", pt_bson);
        }

        if let Some(dp) = input.deletion_protection_enabled {
            update_doc.insert("deletion_protection_enabled", dp);
        }

        if let Some(tc) = &input.table_class {
            update_doc.insert("table_class", tc);
        }
        if let Some(updates) = &class_updates {
            update_doc.insert("table_class_updates", updates);
        }

        // A stream change is decided on the specification and label the table
        // document carries, and written only if they are still those values:
        // this backend has no transaction around UpdateTable, so of two
        // overlapping stream changes the one whose write finds the document
        // changed re-reads it and is refused by `stream_change` as a request
        // arriving after the other's commit would be.
        let mut pending_stream = None;
        let mut stream_guard = Document::new();
        if let Some(ss) = &input.stream_specification {
            let table_doc = tables_coll
                .find_one(
                    doc! { "_id": { "account_id": account_id, "table_name": &input.table_name } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;
            pending_stream = Some(
                self.prepare_stream_update_or_close(
                    &mut update_doc,
                    &table_doc,
                    &input.table_name,
                    ss,
                )
                .await?,
            );
            for field in ["stream_specification", "stream_label"] {
                stream_guard.insert(
                    field,
                    table_doc.get(field).cloned().unwrap_or(bson::Bson::Null),
                );
            }
        }

        if let Some(at) = updating_until {
            update_doc.insert("status_transition_at", at);
        }

        // A provisioned index's new ProvisionedThroughput, in the shape the
        // create path writes. The engine has checked the units, that the
        // table is PROVISIONED before and after the request, and that the
        // index exists. The units are written in one transaction with the
        // table document's `$set`, so an Update naming no GSI of the table
        // (one removed since that check) is IndexNotFound and writes nothing.
        let throughput_updates: Vec<_> = input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .filter_map(|u| u.update.as_ref())
            .filter_map(|u| {
                u.provisioned_throughput_units()
                    .map(|pt| (&u.index_name, pt))
            })
            .collect();
        if !update_doc.is_empty() || !throughput_updates.is_empty() {
            let mut filter = active_table_filter(&table_filter);
            filter.extend(stream_guard);
            if capacity_change {
                filter.insert(
                    "status_transition_at",
                    transition_read.map_or(bson::Bson::Null, bson::Bson::DateTime),
                );
            }
            if let Some(read) = &units_read {
                filter.insert("provisioned_throughput", read.clone());
            }
            if input.table_class.is_some() {
                filter.insert(
                    "table_class_updates",
                    class_read.map_or(bson::Bson::Null, bson::Bson::from),
                );
            }
            let matched = if throughput_updates.is_empty() {
                tables_coll
                    .update_one(filter, doc! { "$set": &update_doc })
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                    .matched_count
                    > 0
            } else {
                let table_id = table_doc
                    .get_str("table_id")
                    .map_err(|_| StorageError::Internal("missing table_id".to_owned()))?;
                self.set_table_and_index_units(filter, &update_doc, table_id, &throughput_updates)
                    .await?
            };
            if !matched {
                // Deleted or left ACTIVE since the check above, the stream
                // fields changed under a stream change, or another request
                // counted a class change under a TableClass; report which. A
                // TableClass that lost to another class change gets the
                // service's refusal of a TableClass while a class change
                // applies, with the class the table now holds. A stream
                // change the re-read state would still accept (a disable
                // that overlapped an enable) is reported as not ACTIVE, the
                // nearest of ExtendDB's answers to the service's in-progress
                // refusal.
                let current = self
                    .require_active_table(&tables_coll, &table_filter, &input.table_name)
                    .await?;
                let current_at = current.get_datetime("status_transition_at").ok().copied();
                if capacity_change && current_at.is_some() && current_at != transition_read {
                    return Err(capacity_change_in_window(&input.table_name));
                }
                if let Some(read) = &units_read
                    && current
                        .get("provisioned_throughput")
                        .unwrap_or(&bson::Bson::Null)
                        != read
                {
                    return Err(capacity_change_in_window(&input.table_name));
                }
                if input.table_class.is_some()
                    && current.get_str("table_class_updates").ok() != class_read
                {
                    return Err(class_change_in_window(
                        &input.table_name,
                        current.get_str("table_class").ok(),
                    ));
                }
                if let Some(ss) = &input.stream_specification {
                    let table_doc = tables_coll
                        .find_one(doc! {
                            "_id": { "account_id": account_id, "table_name": &input.table_name }
                        })
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?
                        .ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;
                    let _would_apply = Self::prepare_stream_update(
                        &mut Document::new(),
                        &table_doc,
                        &input.table_name,
                        ss,
                    )?;
                }
                return Err(StorageError::TableNotActive(input.table_name.clone()));
            }
        }
        if let Some(pending) = pending_stream {
            pending.apply(self, account_id, &input.table_name).await?;
        }

        // The on-demand ceilings, merged over the stored ones by a write
        // conditional on the value read (`merge_field`), so of two one-member
        // updates sent at the same moment each keeps its member.
        let ceilings = |read: &bson::Bson| {
            input.on_demand_after(
                stored.pay_per_request,
                bson::from_bson(read.clone()).ok().as_ref(),
            )
        };
        let on_demand_read = table_doc
            .get("on_demand_throughput")
            .cloned()
            .unwrap_or(bson::Bson::Null);
        if ceilings(&on_demand_read).is_some()
            && let Err(e) = crate::warm_throughput::merge_field(
                &tables_coll,
                &active_table_filter(&table_filter),
                "on_demand_throughput",
                on_demand_read,
                |read| {
                    bson::to_bson(&ceilings(read))
                        .map_err(|e| StorageError::Internal(e.to_string()))
                },
                || StorageError::TableNotActive(input.table_name.clone()),
            )
            .await
        {
            // Deleted or left ACTIVE since the first check: report which.
            self.require_active_table(&tables_coll, &table_filter, &input.table_name)
                .await?;
            return Err(e);
        }

        // WarmThroughput on the table and on updated indexes: stored as sent,
        // nothing acts on it. Validated by the engine against the current values.
        self.store_warm_throughput_updates(
            account_id,
            &input,
            updating_until.map(crate::backup_catalog::datetime_epoch_secs),
        )
        .await?;

        if clear_provisioned_throughput {
            let table_doc = tables_coll
                .find_one(doc! {
                    "_id": { "account_id": account_id, "table_name": &input.table_name },
                })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;
            let table_id = table_doc
                .get_str("table_id")
                .map_err(|_| StorageError::Internal("missing table_id".to_owned()))?;
            self.catalog_db
                .collection::<Document>("indexes")
                .update_many(
                    doc! { "_id.table_id": table_id, "index_type": "GSI" },
                    doc! { "$set": { "provisioned_throughput": bson::Bson::Null } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Handle GSI updates
        if let Some(gsi_updates) = &input.global_secondary_index_updates {
            // Persist the request's attribute definitions, merged into the stored
            // set. This backend previously never wrote them at all, so a created
            // index's key attributes were missing from the catalog and `sk_info`
            // resolved the index's own sort key to `None`, making it behave as
            // hash-only. Merging (rather than replacing) is what keeps the base
            // table's pk/sk definitions intact, which is issue #259 on the SQL
            // backends. Read-modify-write without a transaction, matching the rest
            // of this method; the catalog row is only written by UpdateTable.
            let merged_attr_defs = if let Some(new_attr_defs) = &input.attribute_definitions {
                // Read just the stored definitions rather than a full describe_table_impl,
                // which would also load every index. Two concurrent UpdateTables on one
                // table can still interleave here and lose one side's additions; that is
                // inherent to this backend's UpdateTable, which is non-transactional
                // throughout (the index inserts and collection creation below are not
                // atomic with this write either), so the window is narrowed rather than
                // closed.
                let current_defs: Vec<extenddb_core::types::AttributeDefinition> = tables_coll
                    .find_one(
                        doc! { "_id": { "account_id": account_id, "table_name": &input.table_name } },
                    )
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                    .as_ref()
                    .and_then(|d| d.get("attribute_definitions"))
                    .map(|b| bson::from_bson(b.clone()))
                    .transpose()
                    .map_err(|e| StorageError::Internal(format!("attr_defs parse error: {e}")))?
                    .unwrap_or_default();
                let merged = merge_attribute_definitions(&current_defs, new_attr_defs);
                let merged_bson =
                    bson::to_bson(&merged).map_err(|e| StorageError::Internal(e.to_string()))?;
                let result = tables_coll
                    .update_one(
                        active_table_filter(&table_filter),
                        doc! { "$set": { "attribute_definitions": merged_bson } },
                    )
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                if result.matched_count == 0 {
                    // Deleted or left ACTIVE since the first check; report
                    // which, before any index is inserted.
                    self.require_active_table(&tables_coll, &table_filter, &input.table_name)
                        .await?;
                    return Err(StorageError::TableNotActive(input.table_name.clone()));
                }
                Some(merged)
            } else {
                None
            };
            for update in gsi_updates {
                if let Some(create) = &update.create {
                    // Fetch table_id
                    let desc = self
                        .describe_table_impl(account_id, &input.table_name)
                        .await?;
                    let index_id = uuid::Uuid::new_v4().to_string();

                    let key_schema_bson = bson::to_bson(&create.key_schema)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let projection_bson = bson::to_bson(&create.projection)
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let pt_bson = create
                        .provisioned_throughput
                        .as_ref()
                        .map(bson::to_bson)
                        .transpose()
                        .map_err(|e| StorageError::Internal(e.to_string()))?;

                    // Enter CREATING; the background gsi_backfill_worker
                    // in ttl_worker.rs discovers this row, backfills the
                    // base table, and flips the status to ACTIVE. Matches
                    // DDB's async UpdateTable contract (§2.4 in RFC-0003).
                    // Live writes during the backfill window sync through
                    // sync_indexes (upserts) so the eventual state is
                    // convergent regardless of interleaving.
                    let (_, gsi_warm_bson) = crate::warm_throughput::warm_record_bson_for_create(
                        create.warm_throughput.as_ref(),
                        self.control_plane_delay_seconds().await,
                    )?;
                    let index_doc = doc! {
                        "_id": { "table_id": &desc.table_id, "index_name": &create.index_name },
                        "index_id": &index_id,
                        "index_type": "GSI",
                        "key_schema": key_schema_bson,
                        "projection": projection_bson,
                        "index_status": "CREATING",
                        "provisioned_throughput": pt_bson.unwrap_or(bson::Bson::Null),
                        "warm_throughput": gsi_warm_bson,
                    };

                    self.catalog_db
                        .collection::<Document>("indexes")
                        .insert_one(index_doc)
                        .await
                        .map_err(|e| {
                            if e.to_string().contains("E11000") {
                                StorageError::IndexAlreadyExists(create.index_name.clone())
                            } else {
                                StorageError::Internal(e.to_string())
                            }
                        })?;

                    // Pre-create the mongo collection + query indexes
                    // before the backfill worker starts writing — the
                    // worker's upserts would work on an un-indexed
                    // collection but subsequent GetItem/Query traffic
                    // on the CREATING index would run coll-scans. D-m7.
                    self.create_index_data_collection(
                        &index_id,
                        &create.key_schema,
                        &desc.key_schema,
                        merged_attr_defs
                            .as_deref()
                            .unwrap_or(&desc.attribute_definitions),
                    )
                    .await?;

                    self.gsi_cache_set(&desc.table_id, true);
                }

                if let Some(delete) = &update.delete {
                    let desc = self
                        .describe_table_impl(account_id, &input.table_name)
                        .await?;
                    let indexes_coll = self.catalog_db.collection::<Document>("indexes");
                    let index_filter = doc! { "_id": { "table_id": &desc.table_id, "index_name": &delete.index_name } };
                    let index_doc = indexes_coll
                        .find_one_and_delete(index_filter)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;

                    let index_id = index_doc
                        .and_then(|doc| doc.get_str("index_id").ok().map(str::to_owned))
                        .ok_or_else(|| StorageError::IndexNotFound(delete.index_name.clone()))?;

                    // Atomically remove the catalog entry before dropping the
                    // physical collection. Otherwise a concurrent Query can
                    // observe an ACTIVE index in the catalog after its
                    // collection has already been dropped; MongoDB treats a
                    // missing collection as an empty result rather than a
                    // missing resource. A concurrent delete that loses this
                    // atomic claim gets IndexNotFound above.

                    // Invalidate cache — may still have other GSIs
                    self.gsi_cache_invalidate(&desc.table_id);

                    // The physical cleanup is still reported to the caller if
                    // it fails, but readers no longer observe the deleted
                    // index as available while that cleanup is in progress.
                    self.drop_index_collection(&index_id).await?;
                }
            }

            // Prune definitions that no key and no surviving index references.
            //
            // The merge above is only half of DynamoDB's behaviour: the stored set
            // is also pruned to the attributes still referenced by the table key
            // schema or by an index that survives this update, so an unused
            // definition supplied with a GSI add is not stored and deleting a GSI
            // drops the definitions only that index used. See
            // effective_attribute_definitions.
            //
            // This runs after the create/delete loop, which is what makes a
            // deletion prune: describe_table_impl reports exactly the indexes that
            // exist now. It is a second write rather than being folded into the
            // merge above because index creation inside the loop needs the merged
            // set before the surviving set is known. This backend's UpdateTable is
            // non-transactional throughout, so this widens no window the merge did
            // not already have.
            let desc = self
                .describe_table_impl(account_id, &input.table_name)
                .await?;
            let mut surviving_index_key_schemas: Vec<Vec<KeySchemaElement>> = Vec::new();
            for gsi in desc.global_secondary_indexes.iter().flatten() {
                surviving_index_key_schemas.push(gsi.key_schema.clone());
            }
            for lsi in desc.local_secondary_indexes.iter().flatten() {
                surviving_index_key_schemas.push(lsi.key_schema.clone());
            }

            // The request's definitions are already folded into the stored set by
            // the merge above, so nothing further is contributed here.
            let effective = effective_attribute_definitions(
                &desc.attribute_definitions,
                &[],
                &desc.key_schema,
                &surviving_index_key_schemas,
            );
            if effective != desc.attribute_definitions {
                let effective_bson =
                    bson::to_bson(&effective).map_err(|e| StorageError::Internal(e.to_string()))?;
                tables_coll
                    .update_one(
                        doc! { "_id": { "account_id": account_id, "table_name": &input.table_name } },
                        doc! { "$set": { "attribute_definitions": effective_bson } },
                    )
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
        }

        let mut desc = self
            .describe_table_impl(account_id, &input.table_name)
            .await?;
        answer_status(&mut desc, opens_window);
        Ok(desc)
    }

    /// The error for a CreateTable or restore whose catalog insert hit the
    /// name's unique index. A restore (`for_restore`) into a name that is a
    /// CREATING restore target is `TableBeingRestored`, naming that target's
    /// source backup (the service: `TableInUseException`); any other taken
    /// name is `TableAlreadyExists`.
    async fn name_taken_error(
        &self,
        tables_coll: &mongodb::Collection<Document>,
        account_id: &str,
        table_name: &str,
        for_restore: bool,
    ) -> StorageError {
        if for_restore {
            let existing = tables_coll
                .find_one(doc! { "_id": { "account_id": account_id, "table_name": table_name } })
                .await;
            if let Ok(Some(existing)) = existing
                && existing.get_str("table_status") == Ok("CREATING")
                && let Ok(backup_arn) = existing.get_str("restore_source_backup_arn")
            {
                return StorageError::TableBeingRestored {
                    table_name: table_name.to_owned(),
                    backup_arn: backup_arn.to_owned(),
                };
            }
        }
        StorageError::TableAlreadyExists(table_name.to_owned())
    }

    /// The table's catalog document. `TableNotFound` when no catalog document
    /// matches `filter`, and `refuse_unless_active`'s refusal of its
    /// `table_status` when that is not `ACTIVE`. UpdateTable's guard; also
    /// used after a conditional write matched nothing to report which of
    /// these happened.
    async fn require_active_table(
        &self,
        tables_coll: &mongodb::Collection<Document>,
        filter: &Document,
        table_name: &str,
    ) -> Result<Document, StorageError> {
        let table_doc = tables_coll
            .find_one(filter.clone())
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?
            .ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;
        extenddb_storage::util::refuse_unless_active(
            table_doc.get_str("table_status").unwrap_or("ACTIVE"),
            table_doc.get_str("restore_source_backup_arn").is_ok(),
            table_name,
        )?;
        Ok(table_doc)
    }

    pub(crate) async fn table_key_info_impl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<TableKeyInfo, StorageError> {
        Self::validate_account_id(account_id)?;

        let tables_coll = self.catalog_db.collection::<Document>("tables");
        let table_doc = tables_coll
            .find_one(doc! { "_id": { "account_id": account_id, "table_name": table_name } })
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?
            .ok_or_else(|| StorageError::TableNotFound(table_name.to_string()))?;

        self.table_key_info_from_doc(&table_doc, true).await
    }

    /// Load `TableKeyInfo` by `table_id`. The tables catalog has a
    /// unique index on `table_id`, so this is a single-doc lookup.
    /// Used by the GSI backfill worker, which discovers work items
    /// keyed by `table_id`. Skips the ACTIVE-status guard so a table
    /// that is temporarily in a transient state (CREATING, UPDATING)
    /// can still be backfilled — backfill is decoupled from data-plane
    /// availability.
    pub(crate) async fn table_key_info_by_table_id_impl(
        &self,
        table_id: &str,
    ) -> Result<TableKeyInfo, StorageError> {
        let tables_coll = self.catalog_db.collection::<Document>("tables");
        let table_doc = tables_coll
            .find_one(doc! { "table_id": table_id })
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?
            .ok_or_else(|| StorageError::TableNotFound(table_id.to_string()))?;

        self.table_key_info_from_doc(&table_doc, false).await
    }

    async fn table_key_info_from_doc(
        &self,
        table_doc: &Document,
        require_active: bool,
    ) -> Result<TableKeyInfo, StorageError> {
        let id_doc = table_doc
            .get_document("_id")
            .map_err(|_| StorageError::Internal("missing _id".to_string()))?;
        let table_name = id_doc
            .get_str("table_name")
            .map_err(|_| StorageError::Internal("missing _id.table_name".to_string()))?
            .to_string();
        let account_id = id_doc
            .get_str("account_id")
            .map_err(|_| StorageError::Internal("missing _id.account_id".to_string()))?
            .to_string();

        let status = table_doc.get_str("table_status").unwrap_or("ACTIVE");
        if require_active && status != "ACTIVE" {
            // This guard gates data-plane key-schema resolution. DynamoDB
            // returns ResourceNotFoundException (not ResourceInUse) for a
            // data-plane op against a table that is not yet ACTIVE, matching
            // the postgres backend; TableNotActive would map to ResourceInUse.
            return Err(StorageError::TableNotFound(table_name));
        }

        let table_id = table_doc
            .get_str("table_id")
            .map_err(|_| StorageError::Internal("missing table_id".to_string()))?
            .to_string();

        let key_schema_bson = table_doc
            .get("key_schema")
            .ok_or_else(|| StorageError::Internal("missing key_schema".to_string()))?;
        let key_schema: Vec<extenddb_core::types::KeySchemaElement> =
            bson::from_bson(key_schema_bson.clone())
                .map_err(|e| StorageError::Internal(format!("key_schema parse error: {e}")))?;

        let attr_defs_bson = table_doc
            .get("attribute_definitions")
            .ok_or_else(|| StorageError::Internal("missing attribute_definitions".to_string()))?;
        let attribute_definitions: Vec<extenddb_core::types::AttributeDefinition> =
            bson::from_bson(attr_defs_bson.clone())
                .map_err(|e| StorageError::Internal(format!("attr_defs parse error: {e}")))?;

        let stream_spec_bson = table_doc.get("stream_specification");
        let stream_specification = stream_spec_bson.and_then(|b| {
            if b.as_null().is_some() {
                None
            } else {
                bson::from_bson(b.clone()).ok()
            }
        });

        // Load all secondary indexes so per-index consumed capacity can be
        // computed from the cached TableKeyInfo without an extra describe_table
        // round-trip per write (matches the fields upstream added).
        use futures::TryStreamExt;
        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        let mut idx_cursor = indexes_coll
            .find(doc! { "_id.table_id": &table_id })
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?;
        let mut infos = Vec::new();
        while let Some(idx_doc) = idx_cursor
            .try_next()
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?
        {
            infos.push(index_info_from_doc(&idx_doc)?);
        }
        // Grouped by core rather than matched here, so a new IndexType variant
        // does not break this backend. `index_info_from_doc` already rejects any
        // kind this backend cannot have created.
        let grouped = extenddb_core::types::partition_indexes(infos);
        let global_secondary_indexes = grouped.gsis;
        let local_secondary_indexes = grouped.lsis;
        let has_lsi = !local_secondary_indexes.is_empty();
        let creation_date_time = table_doc
            .get_datetime("creation_date_time")
            .map(|dt| dt.timestamp_millis() as f64 / 1000.0)
            .unwrap_or(0.0);

        let key_info = TableKeyInfo {
            table_name,
            account_id,
            table_id,
            base_key_schema: key_schema.clone(),
            key_schema,
            attribute_definitions,
            has_lsi,
            global_secondary_indexes,
            local_secondary_indexes,
            stream_specification,
            creation_date_time,
            // Fields for features this backend does not implement, vector
            // indexes today, take their defaults. Adding one to TableKeyInfo
            // then does not break this build.
            ..Default::default()
        };
        // Catalog metadata that cannot describe its own sort key would make the
        // keyed read paths fall back to a partition-only lookup and return the
        // wrong item, so refuse it here rather than serve a wrong answer (#259).
        key_info
            .validate_sort_key_definitions()
            .map_err(StorageError::Internal)?;
        Ok(key_info)
    }

    async fn index_info_impl(
        &self,
        account_id: &str,
        table_name: &str,
        index_name: &str,
    ) -> Result<IndexInfo, StorageError> {
        // First, get the table_id
        let key_info = self.table_key_info_impl(account_id, table_name).await?;
        self.index_info_by_table_id_impl(&key_info.table_id, index_name)
            .await
    }

    pub(crate) async fn index_info_by_table_id_impl(
        &self,
        table_id: &str,
        index_name: &str,
    ) -> Result<IndexInfo, StorageError> {
        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        let index_doc = indexes_coll
            .find_one(doc! { "_id": { "table_id": table_id, "index_name": index_name } })
            .await
            .map_err(|e| crate::error_class::catalog_read_err(&e))?
            .ok_or_else(|| StorageError::IndexNotFound(index_name.to_string()))?;

        let index_id = index_doc
            .get_str("index_id")
            .map_err(|_| StorageError::Internal("missing index_id".to_string()))?
            .to_string();
        let index_type_str = index_doc
            .get_str("index_type")
            .map_err(|_| StorageError::Internal("missing index_type".to_string()))?;
        let index_type = match index_type_str {
            "GSI" => IndexType::Gsi,
            "LSI" => IndexType::Lsi,
            _ => {
                return Err(StorageError::Internal(format!(
                    "unknown index type: {index_type_str}"
                )));
            }
        };

        let key_schema_bson = index_doc
            .get("key_schema")
            .ok_or_else(|| StorageError::Internal("missing key_schema in index".to_string()))?;
        let key_schema: Vec<extenddb_core::types::KeySchemaElement> =
            bson::from_bson(key_schema_bson.clone())
                .map_err(|e| StorageError::Internal(format!("index key_schema parse: {e}")))?;

        let projection_bson = index_doc
            .get("projection")
            .ok_or_else(|| StorageError::Internal("missing projection in index".to_string()))?;
        let projection: extenddb_core::types::Projection = bson::from_bson(projection_bson.clone())
            .map_err(|e| StorageError::Internal(format!("index projection parse: {e}")))?;

        Ok(IndexInfo {
            index_name: index_name.to_string(),
            index_id,
            index_type,
            key_schema,
            projection,
        })
    }

    /// Convert a catalog table document to a `TableDescription`.
    async fn doc_to_table_description(
        &self,
        doc: &Document,
    ) -> Result<TableDescription, StorageError> {
        self.doc_to_table_description_in(doc, None).await
    }

    /// Build the description from a `tables` document. When `session` is a
    /// snapshot session (see `snapshot_engine`), the index documents are read
    /// through it so they come from the same snapshot as `doc`. (The body is
    /// the former `doc_to_table_description`, long before the session
    /// parameter; splitting it is not part of the snapshot change.)
    #[allow(clippy::too_many_lines)]
    pub(crate) async fn doc_to_table_description_in(
        &self,
        doc: &Document,
        session: Option<&mut mongodb::ClientSession>,
    ) -> Result<TableDescription, StorageError> {
        let id_doc = doc
            .get_document("_id")
            .map_err(|_| StorageError::Internal("missing _id".to_string()))?;
        let table_name = id_doc
            .get_str("table_name")
            .map_err(|_| StorageError::Internal("missing table_name".to_string()))?
            .to_string();
        let account_id = id_doc
            .get_str("account_id")
            .map_err(|_| StorageError::Internal("missing account_id".to_string()))?;

        let table_id = doc
            .get_str("table_id")
            .map_err(|_| StorageError::Internal("missing table_id".to_string()))?
            .to_string();
        let table_arn_val = doc
            .get_str("table_arn")
            .map_err(|_| StorageError::Internal("missing table_arn".to_string()))?
            .to_string();

        let status_str = doc.get_str("table_status").unwrap_or("ACTIVE");
        let stored_status = match status_str {
            "CREATING" => TableStatus::Creating,
            "ACTIVE" => TableStatus::Active,
            "DELETING" => TableStatus::Deleting,
            "UPDATING" => TableStatus::Updating,
            _ => TableStatus::Active,
        };
        let table_status = reported_status(
            stored_status,
            doc.get_datetime("status_transition_at").ok().copied(),
            bson::DateTime::now(),
        );

        let creation_dt = doc
            .get_datetime("creation_date_time")
            .map(|dt| dt.timestamp_millis() as f64 / 1000.0)
            .unwrap_or(0.0);

        let table_size_bytes = doc.get_i64("table_size_bytes").unwrap_or(0);
        let item_count = doc.get_i64("item_count").unwrap_or(0);
        let deletion_protection = doc.get_bool("deletion_protection_enabled").unwrap_or(false);

        let key_schema_bson = doc
            .get("key_schema")
            .ok_or_else(|| StorageError::Internal("missing key_schema".to_string()))?;
        let key_schema: Vec<extenddb_core::types::KeySchemaElement> =
            bson::from_bson(key_schema_bson.clone())
                .map_err(|e| StorageError::Internal(format!("key_schema: {e}")))?;

        let attr_defs_bson = doc
            .get("attribute_definitions")
            .ok_or_else(|| StorageError::Internal("missing attribute_definitions".to_string()))?;
        let attribute_definitions: Vec<extenddb_core::types::AttributeDefinition> =
            bson::from_bson(attr_defs_bson.clone())
                .map_err(|e| StorageError::Internal(format!("attr_defs: {e}")))?;

        let stream_specification = doc.get("stream_specification").and_then(|b| {
            if b.as_null().is_some() {
                None
            } else {
                bson::from_bson(b.clone()).ok()
            }
        });

        let billing_str = doc.get_str("billing_mode").unwrap_or("PROVISIONED");
        let billing_mode = match billing_str {
            "PAY_PER_REQUEST" => BillingMode::PayPerRequest,
            _ => BillingMode::Provisioned,
        };

        let pt_desc = table_throughput_description(
            doc.get("provisioned_throughput")
                .and_then(|b| bson::from_bson(b.clone()).ok()),
        );

        let billing_summary = if billing_mode == BillingMode::PayPerRequest {
            Some(BillingModeSummary {
                billing_mode: BillingMode::PayPerRequest,
                last_update_to_pay_per_request_date_time: Some(creation_dt),
            })
        } else {
            None
        };

        // Fetch indexes
        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        use futures::TryStreamExt;
        let index_filter = doc! { "_id.table_id": &table_id };
        let index_docs: Vec<Document> = match session {
            Some(session) => {
                let mut cursor = indexes_coll
                    .find(index_filter)
                    .read_concern(mongodb::options::ReadConcern::snapshot())
                    .session(&mut *session)
                    .await
                    .map_err(|e| crate::snapshot_engine::map_mongo_error(&e))?;
                let mut docs = Vec::new();
                while let Some(d) = cursor
                    .next(&mut *session)
                    .await
                    .transpose()
                    .map_err(|e| crate::snapshot_engine::map_mongo_error(&e))?
                {
                    docs.push(d);
                }
                docs
            }
            None => indexes_coll
                .find(index_filter)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .try_collect()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?,
        };

        let mut gsis = Vec::new();
        let mut lsis = Vec::new();

        for idx_doc in &index_docs {
            let idx_id_doc = idx_doc
                .get_document("_id")
                .map_err(|_| StorageError::Internal("missing index _id".to_string()))?;
            let idx_name = idx_id_doc
                .get_str("index_name")
                .map_err(|_| StorageError::Internal("missing index_name".to_string()))?
                .to_string();
            let idx_type = idx_doc.get_str("index_type").unwrap_or("GSI");

            let idx_ks_bson = idx_doc
                .get("key_schema")
                .ok_or_else(|| StorageError::Internal("missing index key_schema".to_string()))?;
            let idx_key_schema: Vec<extenddb_core::types::KeySchemaElement> =
                bson::from_bson(idx_ks_bson.clone())
                    .map_err(|e| StorageError::Internal(format!("index key_schema: {e}")))?;

            let idx_proj_bson = idx_doc
                .get("projection")
                .ok_or_else(|| StorageError::Internal("missing index projection".to_string()))?;
            let idx_projection: extenddb_core::types::Projection =
                bson::from_bson(idx_proj_bson.clone())
                    .map_err(|e| StorageError::Internal(format!("index projection: {e}")))?;

            let idx_arn = index_arn(&self.region, account_id, &table_name, &idx_name);

            match idx_type {
                "GSI" => {
                    let idx_pt = idx_doc
                        .get("provisioned_throughput")
                        .and_then(|b| bson::from_bson::<ProvisionedThroughput>(b.clone()).ok());

                    // A GSI with no `backfill_mode` on a CREATING table was
                    // created with it (UpdateTable adds an index only to an
                    // ACTIVE table), and reports the table's status: a
                    // description that read the table document before the
                    // activation committed and reads this document after it
                    // reports both CREATING, as the service does. A restore
                    // target's GSI reports its own status.
                    let index_status = if table_status == TableStatus::Creating
                        && idx_doc.get_str("backfill_mode").is_err()
                    {
                        "CREATING"
                    } else {
                        idx_doc.get_str("index_status").unwrap_or("ACTIVE")
                    };
                    gsis.push(GsiDescription {
                        index_name: idx_name,
                        key_schema: idx_key_schema,
                        projection: idx_projection,
                        index_status: index_status.to_string(),
                        provisioned_throughput: Some(throughput_description(idx_pt.as_ref())),
                        index_size_bytes: 0,
                        item_count: 0,
                        index_arn: idx_arn,
                        warm_throughput: None,
                        warm_throughput_record: crate::warm_throughput::warm_record_from_doc(
                            idx_doc,
                        ),
                    });
                }
                "LSI" => {
                    lsis.push(LsiDescription {
                        index_name: idx_name,
                        key_schema: idx_key_schema,
                        projection: idx_projection,
                        index_size_bytes: 0,
                        item_count: 0,
                        index_arn: idx_arn,
                    });
                }
                _ => {}
            }
        }

        // Stream info
        let stream_label = doc
            .get_str("stream_label")
            .ok()
            .map(std::string::ToString::to_string);
        let stream_arn_opt = stream_label
            .as_ref()
            .map(|label| stream_arn(&self.region, account_id, &table_name, label));

        // TableClass / SSEDescription / OnDemandThroughput — read back the
        // fields persisted at CreateTable time. Same shape as postgres'
        // table_helpers.rs:329-353.
        let table_class_summary = doc
            .get_str("table_class")
            .ok()
            .map(|tc| serde_json::json!({ "TableClass": tc }));
        let sse_description = doc.get("sse_specification").and_then(|b| {
            let spec: serde_json::Value = bson::from_bson(b.clone()).ok()?;
            let enabled = spec
                .get("Enabled")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if enabled {
                Some(SseDescription {
                    status: "ENABLED".to_owned(),
                    sse_type: Some(SseType::KMS),
                    kms_master_key_arn: Some(format!(
                        "arn:aws:kms:{}:{}:key/default",
                        self.region, account_id
                    )),
                })
            } else {
                None
            }
        });
        let on_demand_throughput: Option<OnDemandThroughput> = doc
            .get("on_demand_throughput")
            .and_then(|b| bson::from_bson(b.clone()).ok());
        // Set on a table created by RestoreTableFromBackup; in progress until
        // the table is ACTIVE (the restore's index backfill runs while it is
        // CREATING).
        #[allow(clippy::cast_precision_loss)]
        let restore_summary = doc.get_str("restore_source_backup_arn").ok().map(|arn| {
            extenddb_core::types::RestoreSummary {
                source_backup_arn: Some(arn.to_owned()),
                source_table_arn: doc
                    .get_str("restore_source_table_arn")
                    .ok()
                    .map(str::to_owned),
                restore_date_time: doc
                    .get_datetime("restore_date_time")
                    .map(|d| d.timestamp_millis() as f64 / 1000.0)
                    .unwrap_or(0.0),
                restore_in_progress: table_status == TableStatus::Creating,
            }
        });

        Ok(TableDescription {
            table_name,
            key_schema,
            attribute_definitions,
            table_status,
            creation_date_time: Some(creation_dt),
            table_size_bytes,
            item_count,
            table_arn: table_arn_val,
            table_id,
            provisioned_throughput: pt_desc,
            billing_mode_summary: billing_summary,
            table_throughput_mode_summary: None,
            global_secondary_indexes: if gsis.is_empty() { None } else { Some(gsis) },
            local_secondary_indexes: if lsis.is_empty() { None } else { Some(lsis) },
            stream_specification,
            latest_stream_arn: stream_arn_opt,
            latest_stream_label: stream_label,
            deletion_protection_enabled: deletion_protection,
            sse_description,
            table_class_summary,
            on_demand_throughput,
            restore_summary,
            warm_throughput_record: crate::warm_throughput::warm_record_from_doc(doc),
            // Fields for features this backend does not implement, vector
            // indexes today, take their defaults. Adding one to
            // TableDescription then does not break this build.
            ..Default::default()
        })
    }

    /// Create the mongo collection for a GSI/LSI and add the indexes
    /// its query path relies on. Every read against the index goes
    /// through `find` predicates on `(pk, sk_*, base_pk, base_sk_*)`
    /// with sorts on the same fields — without indexes those queries
    /// devolve to a collection scan per read. Called from
    /// `create_table_impl` (initial GSI/LSI) and the UpdateTable GSI-
    /// create path (D-m7).
    pub(crate) async fn create_index_data_collection(
        &self,
        index_id: &str,
        index_key_schema: &[KeySchemaElement],
        base_key_schema: &[KeySchemaElement],
        attribute_definitions: &[AttributeDefinition],
    ) -> Result<(), StorageError> {
        let coll_name = data_collection_name(index_id);
        // create_collection is idempotent on recent MongoDB; a duplicate
        // means we retried through a crash after the first success. Log
        // + continue rather than surfacing an error to the caller.
        if let Err(e) = self.data_db.create_collection(&coll_name).await {
            tracing::debug!("index collection {coll_name} pre-exists or race: {e}");
        }
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        // Sort/paginate key: (pk, sk?, base_pk, base_sk?). Same tuple
        // that scan_impl / query_impl sort by post-D-C1. Not unique —
        // GSI keys are non-unique across base items; index docs are
        // disambiguated by base-key components in the _id.
        let idx_sk_field = sk_info(index_key_schema, attribute_definitions).map(|(_, t)| match t {
            ScalarAttributeType::S => ("sk_s", true),
            ScalarAttributeType::N => ("sk_n", false),
            ScalarAttributeType::B => ("sk_b", false),
        });
        let base_sk_field = sk_info(base_key_schema, attribute_definitions).map(|(_, t)| match t {
            ScalarAttributeType::S => "base_sk_s",
            ScalarAttributeType::N => "base_sk_n",
            ScalarAttributeType::B => "base_sk_b",
        });

        let mut keys = doc! { "pk": 1 };
        if let Some((sk_f, _)) = idx_sk_field {
            keys.insert(sk_f, 1);
        }
        keys.insert("base_pk", 1);
        if let Some(base_sk_f) = base_sk_field {
            keys.insert(base_sk_f, 1);
        }

        // String sort keys need the `simple` collation so range
        // comparisons behave as byte-wise, matching the query path.
        let uses_string_sort =
            matches!(idx_sk_field, Some((_, true))) || matches!(base_sk_field, Some("base_sk_s"));
        let mut opts = IndexOptions::builder().build();
        if uses_string_sort {
            opts.collation = Some(Collation::builder().locale("simple".to_string()).build());
        }

        coll.create_index(IndexModel::builder().keys(keys).options(opts).build())
            .await
            .map_err(|e| StorageError::Internal(format!("index-coll index: {e}")))?;

        Ok(())
    }

    /// Drop the physical collection backing one secondary index.
    pub(crate) async fn drop_index_collection(&self, index_id: &str) -> Result<(), StorageError> {
        let coll_name = data_collection_name(index_id);
        self.drop_collection_if_exists(&coll_name).await
    }

    /// Drop a physical collection, treating an already-missing namespace as
    /// successful so lifecycle retries can continue their cleanup.
    pub(crate) async fn drop_collection_if_exists(
        &self,
        coll_name: &str,
    ) -> Result<(), StorageError> {
        match self.data_db.collection::<Document>(coll_name).drop().await {
            Ok(()) => {}
            Err(e) if matches!(*e.kind, mongodb::error::ErrorKind::Command(ref c) if c.code == 26) =>
                {}
            Err(e) => return Err(StorageError::Internal(e.to_string())),
        }

        Ok(())
    }

    /// Drop all physical secondary-index collections for a table before its
    /// catalog index documents are removed.
    pub(crate) async fn drop_index_collections_for_table(
        &self,
        table_id: &str,
    ) -> Result<(), StorageError> {
        use futures::TryStreamExt;

        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        let mut cursor = indexes_coll
            .find(doc! { "_id.table_id": table_id })
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut index_ids = Vec::new();
        while let Some(index_doc) = cursor
            .try_next()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?
        {
            let index_id = index_doc.get_str("index_id").map_err(|_| {
                StorageError::Internal("index document missing index_id".to_owned())
            })?;
            index_ids.push(index_id.to_owned());
        }

        for index_id in index_ids {
            self.drop_index_collection(&index_id).await?;
        }

        indexes_coll
            .delete_many(doc! { "_id.table_id": table_id })
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        Ok(())
    }
}

/// Build an `IndexInfo` from an `indexes` catalog document whose `_id` is
/// `{ table_id, index_name }`. Used to populate the GSI/LSI lists carried on
/// `TableKeyInfo` for per-index consumed-capacity computation.
fn index_info_from_doc(index_doc: &Document) -> Result<IndexInfo, StorageError> {
    let index_name = index_doc
        .get_document("_id")
        .ok()
        .and_then(|id| id.get_str("index_name").ok())
        .ok_or_else(|| StorageError::Internal("missing _id.index_name".to_string()))?
        .to_string();
    let index_id = index_doc
        .get_str("index_id")
        .map_err(|_| StorageError::Internal("missing index_id".to_string()))?
        .to_string();
    let index_type = match index_doc.get_str("index_type") {
        Ok("GSI") => IndexType::Gsi,
        Ok("LSI") => IndexType::Lsi,
        other => {
            return Err(StorageError::Internal(format!(
                "unknown index type: {other:?}"
            )));
        }
    };
    let key_schema_bson = index_doc
        .get("key_schema")
        .ok_or_else(|| StorageError::Internal("missing key_schema in index".to_string()))?;
    let key_schema: Vec<extenddb_core::types::KeySchemaElement> =
        bson::from_bson(key_schema_bson.clone())
            .map_err(|e| StorageError::Internal(format!("index key_schema parse: {e}")))?;
    let projection_bson = index_doc
        .get("projection")
        .ok_or_else(|| StorageError::Internal("missing projection in index".to_string()))?;
    let projection: extenddb_core::types::Projection = bson::from_bson(projection_bson.clone())
        .map_err(|e| StorageError::Internal(format!("index projection parse: {e}")))?;
    Ok(IndexInfo {
        index_name,
        index_id,
        index_type,
        key_schema,
        projection,
    })
}

/// The `ProvisionedThroughput` that the `CreateTable` answer lists on the
/// table and on each GSI, and `DescribeTable` on each GSI: `units`, the
/// request's or the catalog document's, and 0 and 0 when there are none. The
/// service lists the member on every GSI, with 0 and 0 on an on-demand table
/// (measured in us-east-1 on 18 Dec 2026).
fn throughput_description(
    units: Option<&ProvisionedThroughput>,
) -> ProvisionedThroughputDescription {
    units.map_or_else(ProvisionedThroughputDescription::default, |pt| {
        ProvisionedThroughputDescription {
            read_capacity_units: pt.read_capacity_units,
            write_capacity_units: pt.write_capacity_units,
            ..ProvisionedThroughputDescription::default()
        }
    })
}

/// `filter` narrowed to a table that is `ACTIVE`: the predicate UpdateTable's
/// writes to the table document use, so a write matches nothing when the
/// table left ACTIVE after the first check.
fn active_table_filter(filter: &Document) -> Document {
    let mut active = filter.clone();
    active.insert("table_status", "ACTIVE");
    active
}

#[cfg(test)]
#[path = "deleting_window_tests.rs"]
mod deleting_window_tests;

#[cfg(test)]
mod tests {
    use super::{StorageError, active_table_filter};
    use mongodb::bson::doc;

    #[test]
    fn update_table_writes_match_only_an_active_table() {
        let filter = doc! { "_id": { "account_id": "123456789012", "table_name": "t" } };
        let active = active_table_filter(&filter);
        assert_eq!(active.get_str("table_status"), Ok("ACTIVE"));
        assert_eq!(active.get_document("_id"), filter.get_document("_id"));
        assert_eq!(active.len(), 2);
    }

    /// The `indexes` read of `table_key_info_from_doc`. Through the lookups
    /// the closed-port engine fails at the `tables` read before it, so this
    /// test hands the function a catalog document as `create_table` writes
    /// one, and the index list is then the first read that reaches the driver.
    #[tokio::test]
    async fn an_unreachable_deployment_makes_the_index_list_read_transient() {
        let engine = crate::error_class::engine_on_a_closed_port().await;
        let table_doc = doc! {
            "_id": { "account_id": "444455556666", "table_name": "t" },
            "table_id": "t-id",
            "table_status": "ACTIVE",
            "key_schema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
            "attribute_definitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        };
        let err = engine
            .table_key_info_from_doc(&table_doc, true)
            .await
            .expect_err("no server is listening on port 1");
        assert!(
            matches!(err, StorageError::Transient(_)),
            "the index list read must report an unreachable deployment as Transient, got {err:?}"
        );
    }
}
