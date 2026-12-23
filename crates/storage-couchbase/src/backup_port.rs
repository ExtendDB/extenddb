// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The backup surface of ExtendDB main (`BackupCatalog`, `RestoreEngine`,
//! `LegacyBackupReader`), as this backend serves it.
//!
//! Decision (2026-12-10): minimal. This backend keeps no backup catalog and
//! takes no snapshot (`SnapshotEngine` answers `Unsupported`), so the catalog
//! and restore traits refuse every write and report nothing to maintain, and
//! `LegacyBackupReader` serves the in-catalog backups this crate wrote
//! (`engine.rs`, the local `BackupEngine`): create, describe, list, delete and
//! restore keep working on the documents that already exist.

#![allow(clippy::type_complexity, clippy::needless_lifetimes, unused_parens)]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::Duration;

use extenddb_core::backup_format::*;
use extenddb_core::types::*;
use extenddb_storage::backup_catalog::*;
use extenddb_storage::backup_definition::*;
use extenddb_storage::error::StorageError;
use extenddb_storage::restore_engine::*;
use serde_json::Value;

use crate::engine::{BackupEngine, CouchbaseEngine, RestoreShape};

fn no_catalog() -> StorageError {
    StorageError::Unsupported(
        "this storage backend keeps no backup catalog; backups made by this backend are \
         served through the legacy reader"
            .to_string(),
    )
}

impl BackupCatalog for CouchbaseEngine {
    fn catalog_id(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<std::string::String, StorageError>> {
        Box::pin(async { Err(no_catalog()) })
    }
    fn claim_backup<'a>(
        &'a self,
        _: &'a BackupRow,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<
                            Box<(dyn extenddb_storage::JobClaim + 'static)>,
                            StorageError,
                        >,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Err(no_catalog()) })
    }
    fn insert_backup_row<'a>(
        &'a self,
        _: &'a BackupRow,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
    fn list_backup_rows<'a>(
        &'a self,
        _: std::option::Option<BackupStatus>,
        _: &'a StoreIdentity,
    ) -> futures::stream::BoxStream<'a, Result<BackupRow, StorageError>> {
        Box::pin(futures::stream::empty())
    }
    fn list_backup_rows_by_root<'a>(
        &'a self,
        _: extenddb_storage::backup_catalog::StoreKind,
        _: &'a str,
        _: std::option::Option<BackupStatus>,
    ) -> futures::stream::BoxStream<'a, Result<BackupRow, StorageError>> {
        Box::pin(futures::stream::empty())
    }
    fn newest_available_backup_row<'a>(
        &'a self,
        _: &'a StoreIdentity,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<std::option::Option<BackupRow>, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn list_account_backup_rows<'a>(
        &'a self,
        _: &'a str,
        _: std::option::Option<&'a str>,
        _: &'a TimeBounds,
    ) -> futures::stream::BoxStream<'a, Result<BackupRow, StorageError>> {
        Box::pin(futures::stream::empty())
    }
    fn read_backup_row<'a>(
        &'a self,
        _: &'a BackupArn,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<std::option::Option<BackupRow>, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn row_holding_backup_id<'a>(
        &'a self,
        _: &'a str,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<std::option::Option<BackupRow>, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn start_backup_delete<'a>(
        &'a self,
        _: &'a BackupKey,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<DeleteStart, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Err(no_catalog()) })
    }
    fn set_backup_deleted<'a>(
        &'a self,
        _: &'a BackupKey,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
    fn remove_backup_row<'a>(
        &'a self,
        _: &'a BackupKey,
        _: extenddb_storage::backup_catalog::StoreKind,
        _: &'a str,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
    fn forget_available_backup_row<'a>(
        &'a self,
        _: &'a BackupKey,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<ForgetRow, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Err(no_catalog()) })
    }
    fn rewrite_store<'a>(
        &'a self,
        _: extenddb_storage::backup_catalog::StoreKind,
        _: &'a str,
        _: &'a [BackupKey],
        _: &'a StoreIdentity,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<u64, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(0) })
    }
    fn remove_dead_creating_backup_row<'a>(
        &'a self,
        _: &'a BackupKey,
        _: Duration,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
    fn claim_dead_backup<'a>(
        &'a self,
        _: &'a BackupKey,
        _: Duration,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<
                            std::option::Option<Box<(dyn extenddb_storage::JobClaim + 'static)>>,
                            StorageError,
                        >,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn list_backup_rows_older_than<'a>(
        &'a self,
        _: BackupStatus,
        _: &'a StoreIdentity,
        _: StaleClock,
        _: Duration,
    ) -> futures::stream::BoxStream<'a, Result<BackupRow, StorageError>> {
        Box::pin(futures::stream::empty())
    }
    fn backup_in_use<'a>(
        &'a self,
        _: &'a BackupKey,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<std::option::Option<std::string::String>, StorageError>,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn remove_restore_target<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
    fn list_dead_restore_jobs(
        &self,
        _: Duration,
    ) -> futures::future::BoxFuture<'_, Result<Vec<RestoreJobRow>, StorageError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn list_running_restore_jobs(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<Vec<RestoreJobRow>, StorageError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn fail_restore_job<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
        _: u64,
        _: f64,
        _: &'a str,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
    fn claim_restore<'a>(
        &'a self,
        _: &'a str,
        _: extenddb_core::types::CreateTableInput,
        _: &'a RestoreRegistrationRow,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<
                            (
                                extenddb_core::types::TableDescription,
                                Box<(dyn extenddb_storage::JobClaim + 'static)>,
                            ),
                            StorageError,
                        >,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Err(no_catalog()) })
    }
    fn claim_restore_dead<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
        _: Duration,
        _: std::option::Option<&'a str>,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<
                            std::option::Option<Box<(dyn extenddb_storage::JobClaim + 'static)>>,
                            StorageError,
                        >,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn read_restore_job<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<std::option::Option<RestoreJobRow>, StorageError>,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn list_restore_jobs<'a>(
        &'a self,
        _: std::option::Option<JobStatus>,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<Vec<RestoreJobRow>, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn read_store_ids<'a>(
        &'a self,
        _: extenddb_storage::backup_catalog::StoreKind,
        _: &'a str,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<Output = Result<Vec<std::string::String>, StorageError>>
                    + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn summarize_store_roots(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<Vec<StoreRootCount>, StorageError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn maintenance_claim<'a>(
        &'a self,
        _: &'a str,
        _: Duration,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<
                            Box<(dyn extenddb_storage::MaintenanceClaim + 'static)>,
                            StorageError,
                        >,
                    > + std::marker::Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async { Err(no_catalog()) })
    }
    fn check_maintenance_claim(
        &self,
        _: Duration,
    ) -> futures::future::BoxFuture<'_, Result<bool, StorageError>> {
        Box::pin(async { Ok(false) })
    }
}

impl RestoreEngine for CouchbaseEngine {
    fn bulk_load<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
        _: &'a (dyn extenddb_storage::JobClaim + 'a),
        _: BulkLoadFile,
        _: Pin<
            Box<
                (
                    dyn futures::Stream<
                            Item = Result<
                                BTreeMap<std::string::String, extenddb_core::types::AttributeValue>,
                                StorageError,
                            >,
                        > + std::marker::Send
                        + 'a
                ),
            >,
        >,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<u64, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(0) })
    }
    fn finish_restore<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
        _: &'a (dyn extenddb_storage::JobClaim + 'a),
        _: u64,
        _: u64,
    ) -> Pin<
        Box<
            (dyn futures::Future<Output = Result<Finished, StorageError>> + std::marker::Send + 'a),
        >,
    > {
        Box::pin(async { Err(no_catalog()) })
    }
    fn count_restore_target<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<u64, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(0) })
    }
    fn restore_target_ready<'a>(
        &'a self,
        _: &'a RestoreTargetKey,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + std::marker::Send + 'a)>>
    {
        Box::pin(async { Ok(false) })
    }
}

/// `status` as the catalog's enum; an unknown text is a corrupt document.
fn status_of(doc: &Value) -> Result<BackupStatus, StorageError> {
    BackupStatus::parse(
        doc.get("backup_status")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    )
}

fn key_of(doc: &Value) -> Result<LegacyBackupKey, StorageError> {
    let text = |k: &str| {
        doc.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    Ok(LegacyBackupKey {
        account_id: text("account_id"),
        backup_arn: text("backup_arn"),
        status: status_of(doc)?,
    })
}

impl CouchbaseEngine {
    /// Every backup document (a real backup has an ARN; PITR flag documents
    /// share the collection), optionally of one status.
    async fn legacy_backup_docs(&self, only_deleted: bool) -> Result<Vec<Value>, StorageError> {
        self.ensure_backups_collection().await?;
        let status = if only_deleted {
            "b.`backup_status` = 'DELETED'"
        } else {
            "b.`backup_status` != 'DELETED'"
        };
        self.conn
            .rows_consistent(&format!(
                "SELECT RAW b FROM {} b WHERE b.`backup_arn` IS NOT MISSING AND {status}",
                self.backups()
            ))
            .await
    }
}

impl LegacyBackupReader for CouchbaseEngine {
    fn create(
        &self,
        account_id: &str,
        table_name: &str,
        backup_name: &str,
        permit: JobPermit,
    ) -> futures::future::BoxFuture<'_, Result<BackupDetails, StorageError>> {
        let done = BackupEngine::create_backup(self, account_id, table_name, backup_name);
        Box::pin(async move {
            let _slot = permit;
            done.await
        })
    }

    fn describe(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> futures::future::BoxFuture<'_, Result<BackupDescription, StorageError>> {
        BackupEngine::describe_backup(self, account_id, backup_arn)
    }

    fn list(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> futures::future::BoxFuture<'_, Result<Vec<BackupSummary>, StorageError>> {
        BackupEngine::list_backups(self, account_id, table_name)
    }

    fn delete(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> futures::future::BoxFuture<'_, Result<BackupDescription, StorageError>> {
        BackupEngine::delete_backup(self, account_id, backup_arn)
    }

    fn restore_source(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> futures::future::BoxFuture<'_, Result<BackupRestoreSource, StorageError>> {
        let (this, account_id, backup_arn) =
            (self.clone(), account_id.to_string(), backup_arn.to_string());
        Box::pin(async move {
            let doc = this.load_backup(&account_id, &backup_arn).await?;
            let desc = CouchbaseEngine::backup_description_from(&doc)?;
            let s = &desc.source_table_details;
            let attribute_definitions: Vec<AttributeDefinition> = serde_json::from_value(
                doc.get("attribute_definitions")
                    .cloned()
                    .unwrap_or(Value::Null),
            )
            .map_err(|e| StorageError::Internal(format!("corrupt backup entry: {e}")))?;
            Ok(BackupRestoreSource {
                backup_arn: desc.backup_details.backup_arn.clone(),
                backup_creation_date_time: desc.backup_details.backup_creation_date_time,
                source_table_name: s.table_name.clone(),
                source_table_arn: s.table_arn.clone(),
                source_table_id: s.table_id.clone(),
                key_schema: s.key_schema.clone(),
                attribute_definitions,
                billing_mode: s.billing_mode.clone().unwrap_or_default(),
                provisioned_throughput: throughput_from_catalog(doc.get("provisioned_throughput")),
                item_count: s.item_count,
                table_size_bytes: s.table_size_bytes,
                table_creation_date_time: s.table_creation_date_time,
                // The definition is built from the backup document, so the engine
                // applies the billing, throughput, SSE and index overrides with
                // the service's refusal texts and reports the source's features
                // in DescribeBackup (CB-76).
                definition: Some(CouchbaseEngine::backup_definition_from(&doc)?),
                legacy_vector_index_count: 0,
            })
        })
    }

    fn restore(
        &self,
        account_id: &str,
        request: RestoreRequest,
        permit: JobPermit,
    ) -> futures::future::BoxFuture<'_, Result<TableDescription, StorageError>> {
        // The target, its indexes and its items come from the backup document
        // (`start_restore`), as before; the answer is the CREATING description.
        // The engine resolved the overrides into `request.input`; the table is
        // created with that shape (CB-76).
        let this = self.clone();
        let account_id = account_id.to_string();
        Box::pin(async move {
            let _slot = permit;
            let input = request.input;
            let shape = RestoreShape {
                attribute_definitions: input.attribute_definitions,
                billing_mode: input.billing_mode,
                provisioned_throughput: input.provisioned_throughput,
                global_secondary_indexes: input.global_secondary_indexes,
                local_secondary_indexes: input.local_secondary_indexes,
                sse_specification: input.sse_specification,
                on_demand_throughput: input.on_demand_throughput,
            };
            let (creating, _copy) = this
                .start_restore(
                    &account_id,
                    &input.table_name,
                    &request.backup_arn,
                    Some(shape),
                )
                .await?;
            Ok(creating)
        })
    }

    /// Nothing: this crate's own janitor fails an abandoned CREATING backup.
    fn abandoned_creating_backups(
        &self,
        _stale_after: Duration,
    ) -> futures::future::BoxFuture<'_, Result<Vec<AbandonedLegacyBackup>, StorageError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn list_all(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        let this = self.clone();
        Box::pin(async move {
            this.legacy_backup_docs(false)
                .await?
                .iter()
                .map(key_of)
                .collect()
        })
    }

    fn list_deleted(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        let this = self.clone();
        Box::pin(async move {
            this.legacy_backup_docs(true)
                .await?
                .iter()
                .map(key_of)
                .collect()
        })
    }

    fn holder_status<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> Pin<
        Box<(dyn futures::Future<Output = Result<Option<BackupStatus>, StorageError>> + Send + 'a)>,
    > {
        Box::pin(async move {
            self.ensure_backups_collection().await?;
            let rows = self
                .conn
                .rows_consistent(&format!(
                    "SELECT RAW b FROM {} b WHERE b.`backup_arn` = '{}' AND b.`account_id` = '{}'",
                    self.backups(),
                    crate::conn::escape(backup_arn),
                    crate::conn::escape(account_id)
                ))
                .await?;
            rows.first().map(status_of).transpose()
        })
    }

    fn remove_deleted<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> Pin<Box<(dyn futures::Future<Output = Result<bool, StorageError>> + Send + 'a)>> {
        Box::pin(async move {
            self.ensure_backups_collection().await?;
            let removed = self
                .conn
                .rows_consistent(&format!(
                    "DELETE FROM {} b WHERE b.`backup_arn` = '{}' AND b.`account_id` = '{}' \
                     AND b.`backup_status` = 'DELETED' RETURNING RAW 1",
                    self.backups(),
                    crate::conn::escape(backup_arn),
                    crate::conn::escape(account_id)
                ))
                .await?;
            Ok(!removed.is_empty())
        })
    }

    /// The items of an in-catalog backup are copied documents, not a stream
    /// this crate re-reads for a migration to the store-backed format.
    fn items(
        &self,
        _account_id: &str,
        _backup_arn: &str,
    ) -> futures::future::BoxFuture<'_, Result<LegacyBackupItems, StorageError>> {
        Box::pin(async {
            Err(StorageError::Unsupported(
                "this backend cannot export an in-catalog backup to a backup store".to_string(),
            ))
        })
    }

    fn replace_with_index_row<'a>(
        &'a self,
        _row: &'a BackupRow,
    ) -> Pin<
        Box<
            (
                dyn futures::Future<
                        Output = Result<extenddb_storage::backup_catalog::Replaced, StorageError>,
                    > + Send
                    + 'a
            ),
        >,
    > {
        Box::pin(async {
            Ok(extenddb_storage::backup_catalog::Replaced::NotAvailable(
                "this backend keeps no backup catalog".to_string(),
            ))
        })
    }
}

impl CouchbaseEngine {
    /// The table definition a backup document records, in the shape the engine
    /// restores and describes from: billing, throughput, GSIs and LSIs, and the
    /// features `backup_feature_fields` wrote. A document an
    /// older release wrote lacks the feature members and yields a definition
    /// without them (no SSE, on-demand throughput, TTL or stream to report).
    /// Vector indexes are left out of the definition: this backend restores
    /// them itself from the document.
    pub(crate) fn backup_definition_from(
        doc: &Value,
    ) -> Result<BackupTableDefinition, StorageError> {
        let (gsis, lsis, _vectors) = crate::engine::backup_index_inputs(doc)?;
        let features = crate::engine::backup_features_from(doc);
        let on_demand = doc.get("billing_mode").and_then(Value::as_str) != Some("PROVISIONED");
        Ok(BackupTableDefinition {
            version: BACKUP_DEFINITION_VERSION,
            billing_mode: if on_demand {
                "PAY_PER_REQUEST"
            } else {
                "PROVISIONED"
            }
            .to_string(),
            provisioned_throughput: (!on_demand)
                .then(|| throughput_from_catalog(doc.get("provisioned_throughput")))
                .flatten(),
            global_secondary_indexes: gsis.unwrap_or_default(),
            local_secondary_indexes: lsis.unwrap_or_default(),
            table_class: features.table_class,
            sse_specification: features.sse_specification,
            on_demand_throughput: features.on_demand_throughput,
            vector_index_names: Vec::new(),
            time_to_live: features
                .time_to_live
                .and_then(|v| serde_json::from_value(v).ok()),
            stream_specification: features.stream_specification,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn doc() -> Value {
        json!({
            "billing_mode": "PROVISIONED",
            "provisioned_throughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 9},
            "global_secondary_indexes": [{
                "IndexName": "by_gpk",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 4}
            }],
            "local_secondary_indexes": [],
            "sse_specification": {"Enabled": true, "SSEType": "KMS"},
            "table_class": "STANDARD_INFREQUENT_ACCESS",
            "time_to_live": {"AttributeName": "expires", "TimeToLiveStatus": "ENABLED"},
            "stream_specification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
            "on_demand_throughput": {"MaxReadRequestUnits": 50, "MaxWriteRequestUnits": 60}
        })
    }

    #[test]
    fn a_backup_document_yields_its_full_definition() {
        let d = CouchbaseEngine::backup_definition_from(&doc()).unwrap();
        assert_eq!(d.billing_mode, "PROVISIONED");
        assert_eq!(
            d.provisioned_throughput
                .as_ref()
                .unwrap()
                .read_capacity_units,
            7
        );
        assert_eq!(d.global_secondary_indexes.len(), 1);
        assert_eq!(
            d.global_secondary_indexes[0]
                .provisioned_throughput
                .as_ref()
                .unwrap()
                .write_capacity_units,
            4
        );
        assert_eq!(
            d.sse_specification,
            Some(json!({"Enabled": true, "SSEType": "KMS"}))
        );
        assert_eq!(d.table_class.as_deref(), Some("STANDARD_INFREQUENT_ACCESS"));
        assert_eq!(
            d.time_to_live.unwrap().attribute_name.as_deref(),
            Some("expires")
        );
        assert!(d.stream_specification.unwrap().stream_enabled);
        assert_eq!(
            d.on_demand_throughput.unwrap().max_read_request_units,
            Some(50)
        );
        assert!(d.vector_index_names.is_empty());
    }

    #[test]
    fn a_backup_from_an_older_release_still_yields_a_definition() {
        let mut old = doc();
        for k in [
            "sse_specification",
            "table_class",
            "time_to_live",
            "stream_specification",
            "on_demand_throughput",
        ] {
            old.as_object_mut().unwrap().remove(k);
        }
        let d = CouchbaseEngine::backup_definition_from(&old).unwrap();
        assert_eq!(d.global_secondary_indexes.len(), 1);
        assert!(d.sse_specification.is_none());
        assert!(d.time_to_live.is_none() && d.stream_specification.is_none());
        assert!(d.table_class.is_none() && d.on_demand_throughput.is_none());
        // And the engine can derive the restore input from it.
        let src_overrides = RestoreTableOverrides::default();
        let mut input = CreateTableInput::default();
        d.apply_to(&mut input, &src_overrides);
        assert_eq!(input.billing_mode, Some(BillingMode::Provisioned));
        assert_eq!(input.global_secondary_indexes.unwrap().len(), 1);
    }

    #[test]
    fn an_on_demand_backup_drops_stale_throughput() {
        let mut od = doc();
        od["billing_mode"] = json!("PAY_PER_REQUEST");
        od["provisioned_throughput"] = json!({"ReadCapacityUnits": 0, "WriteCapacityUnits": 0});
        let d = CouchbaseEngine::backup_definition_from(&od).unwrap();
        assert!(d.provisioned_throughput.is_none());
    }
}
