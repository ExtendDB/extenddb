// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A storage engine that passes every call to another one. While `gone` is
//! set, it answers as when the table is deleted after the index lookup of a
//! Query or Scan: the data reads and the parallel Scan start key check answer
//! `IndexNotFound`, and the table read answers `TableNotFound`. The index
//! lookup still finds the index. While `table_read_error` holds an error, the
//! table read answers it.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use extenddb_core::backup_format::BackupArn;
use extenddb_core::expression::*;
use extenddb_core::types::*;
use extenddb_storage::backup_catalog::*;
use extenddb_storage::error::StorageError;
use extenddb_storage::restore_engine::*;
use extenddb_storage::snapshot::*;
use extenddb_storage::*;
use futures::future::BoxFuture;
use futures::stream::BoxStream;

pub(super) struct DataReadMiss {
    pub(super) inner: Arc<dyn StorageEngine>,
    pub(super) gone: AtomicBool,
    pub(super) table_read_error: Mutex<Option<StorageError>>,
}

impl DataReadMiss {
    pub(super) fn new(inner: Arc<dyn StorageEngine>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            gone: AtomicBool::new(false),
            table_read_error: Mutex::new(None),
        })
    }

    fn missed(&self) -> bool {
        self.gone.load(Ordering::SeqCst)
    }
}

impl TableEngine for DataReadMiss {
    fn create_table(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        self.inner.create_table(account_id, input)
    }
    fn delete_table(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        self.inner.delete_table(account_id, input)
    }
    fn describe_table(
        &self,
        account_id: &str,
        input: DescribeTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        self.inner.describe_table(account_id, input)
    }
    fn list_tables(
        &self,
        account_id: &str,
        input: ListTablesInput,
    ) -> BoxFuture<'_, Result<ListTablesOutput, StorageError>> {
        self.inner.list_tables(account_id, input)
    }
    fn update_table(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        self.inner.update_table(account_id, input)
    }
    fn table_key_info(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TableKeyInfo, StorageError>> {
        if let Some(err) = self.table_read_error.lock().unwrap().clone() {
            return Box::pin(async { Err(err) });
        }
        if self.missed() {
            let gone = StorageError::TableNotFound(table_name.to_owned());
            return Box::pin(async { Err(gone) });
        }
        self.inner.table_key_info(account_id, table_name)
    }
    fn index_info(
        &self,
        account_id: &str,
        table_name: &str,
        index_name: &str,
    ) -> BoxFuture<'_, Result<IndexInfo, StorageError>> {
        self.inner.index_info(account_id, table_name, index_name)
    }
    fn index_info_by_table_id(
        &self,
        table_id: &str,
        index_name: &str,
    ) -> BoxFuture<'_, Result<IndexInfo, StorageError>> {
        self.inner.index_info_by_table_id(table_id, index_name)
    }
}
impl DataEngine for DataReadMiss {
    fn put_item(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        self.inner
            .put_item(key_info, item, return_old, condition, maps, stream)
    }
    fn put_items_batch(
        &self,
        key_info: &TableKeyInfo,
        rows: Vec<BatchRow>,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Vec<BatchRowResult>, StorageError>> {
        self.inner.put_items_batch(key_info, rows, stream)
    }
    fn bulk_row_outcome(
        &self,
        account_id: &str,
        operation_id: &str,
        file_index: i64,
        row_index: i64,
    ) -> BoxFuture<'_, Result<Option<RowOutcome>, StorageError>> {
        self.inner
            .bulk_row_outcome(account_id, operation_id, file_index, row_index)
    }
    fn delete_bulk_row_outcomes(
        &self,
        account_id: &str,
        operation_id: &str,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        self.inner
            .delete_bulk_row_outcomes(account_id, operation_id)
    }
    fn get_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        self.inner.get_item(key_info, key)
    }
    fn delete_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        self.inner
            .delete_item(key_info, key, return_old, condition, maps, stream)
    }
    fn update_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, ItemPairResult> {
        self.inner.update_item(
            key_info, key, actions, return_old, return_new, condition, maps, stream,
        )
    }
    fn query(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, QueryResult> {
        if self.missed() {
            return Box::pin(async { Err(StorageError::IndexNotFound(String::new())) });
        }
        self.inner.query(
            key_info,
            key_condition,
            maps,
            forward,
            limit,
            exclusive_start_key,
            index_name,
        )
    }
    fn scan(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, QueryResult> {
        if self.missed() {
            return Box::pin(async { Err(StorageError::IndexNotFound(String::new())) });
        }
        self.inner.scan(
            key_info,
            limit,
            exclusive_start_key,
            segment,
            total_segments,
            index_name,
        )
    }
    fn scan_key_in_segment(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, Result<bool, StorageError>> {
        if self.missed() {
            return Box::pin(async { Err(StorageError::IndexNotFound(String::new())) });
        }
        self.inner
            .scan_key_in_segment(key_info, key, segment, total_segments, index_name)
    }
    fn as_vector_search(&self) -> Option<&dyn VectorSearchEngine> {
        self.inner.as_vector_search()
    }
    fn transact_get_items(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>> {
        self.inner.transact_get_items(ops)
    }
    fn transact_write_items(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> BoxFuture<'_, Result<TransactWriteImages, StorageError>> {
        self.inner.transact_write_items(ops, idempotency)
    }
    fn cleanup_expired_idempotency_tokens(
        &self,
        max_age_seconds: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        self.inner
            .cleanup_expired_idempotency_tokens(max_age_seconds)
    }
}
impl MetadataEngine for DataReadMiss {
    fn describe_ttl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TimeToLiveDescription, StorageError>> {
        self.inner.describe_ttl(account_id, table_name)
    }
    fn update_ttl(
        &self,
        account_id: &str,
        table_name: &str,
        attribute_name: &str,
        enabled: bool,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner
            .update_ttl(account_id, table_name, attribute_name, enabled)
    }
    fn tag_resource(&self, arn: &str, tags: &[Tag]) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner.tag_resource(arn, tags)
    }
    fn untag_resource(
        &self,
        arn: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner.untag_resource(arn, tag_keys)
    }
    fn list_tags(&self, arn: &str) -> BoxFuture<'_, Result<Vec<Tag>, StorageError>> {
        self.inner.list_tags(arn)
    }
    fn tables_with_ttl(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        self.inner.tables_with_ttl(account_id)
    }
    fn all_tables_with_ttl(&self) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>> {
        self.inner.all_tables_with_ttl()
    }
    fn all_tables_with_ttl_index_ready(
        &self,
    ) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>> {
        self.inner.all_tables_with_ttl_index_ready()
    }
    fn create_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner
            .create_ttl_index(account_id, table_name, ttl_attribute)
    }
    fn drop_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner
            .drop_ttl_index(account_id, table_name, ttl_attribute)
    }
    fn find_expired_items_indexed(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<Item>, StorageError>> {
        self.inner
            .find_expired_items_indexed(account_id, table_name, ttl_attribute, limit)
    }
    fn refresh_table_size(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner.refresh_table_size(account_id, table_name)
    }
    fn list_active_table_names(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<String>, StorageError>> {
        self.inner.list_active_table_names(account_id)
    }
    fn all_active_tables(&self) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        self.inner.all_active_tables()
    }
}
impl StreamEngine for DataReadMiss {
    fn write_stream_record(
        &self,
        account_id: &str,
        record: &StreamRecord,
        shard_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        self.inner
            .write_stream_record(account_id, record, shard_id, table_name)
    }
    fn get_stream_records(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
        after_sequence: Option<&str>,
        limit: i64,
    ) -> BoxFuture<'_, StreamRecordsResult> {
        self.inner
            .get_stream_records(account_id, stream_arn, shard_id, after_sequence, limit)
    }
    fn describe_stream(
        &self,
        account_id: &str,
        input: &DescribeStreamInput,
    ) -> BoxFuture<'_, Result<StreamDescription, StorageError>> {
        self.inner.describe_stream(account_id, input)
    }
    fn list_streams(
        &self,
        account_id: &str,
        table_name: Option<&str>,
        limit: i64,
        exclusive_start_stream_arn: Option<&str>,
    ) -> BoxFuture<'_, StreamListResult> {
        self.inner
            .list_streams(account_id, table_name, limit, exclusive_start_stream_arn)
    }
    fn cleanup_expired_stream_records(
        &self,
        retention_hours: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        self.inner.cleanup_expired_stream_records(retention_hours)
    }
    fn assign_shard(
        &self,
        account_id: &str,
        table_name: &str,
        partition_key: &str,
    ) -> BoxFuture<'_, Result<String, StorageError>> {
        self.inner
            .assign_shard(account_id, table_name, partition_key)
    }
    fn next_sequence_number(&self, shard_id: &str) -> BoxFuture<'_, Result<String, StorageError>> {
        self.inner.next_sequence_number(shard_id)
    }
    fn sequence_number_width(&self) -> usize {
        self.inner.sequence_number_width()
    }
    fn validate_shard(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        self.inner.validate_shard(account_id, stream_arn, shard_id)
    }
    fn latest_sequence_number(
        &self,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        self.inner.latest_sequence_number(shard_id)
    }
    fn first_sequence_number_at_or_after(
        &self,
        shard_id: &str,
        at_ms: i64,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        self.inner
            .first_sequence_number_at_or_after(shard_id, at_ms)
    }
}
impl BackupCatalog for DataReadMiss {
    fn catalog_id(&self) -> BoxFuture<'_, Result<String, StorageError>> {
        self.inner.catalog_id()
    }
    fn claim_backup<'a>(
        &'a self,
        row: &'a BackupRow,
    ) -> BoxFuture<'a, Result<Box<dyn JobClaim>, StorageError>> {
        self.inner.claim_backup(row)
    }
    fn insert_backup_row<'a>(
        &'a self,
        row: &'a BackupRow,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.insert_backup_row(row)
    }
    fn list_backup_rows<'a>(
        &'a self,
        status: Option<BackupStatus>,
        store: &'a StoreIdentity,
    ) -> BoxStream<'a, Result<BackupRow, StorageError>> {
        self.inner.list_backup_rows(status, store)
    }
    fn list_backup_rows_by_root<'a>(
        &'a self,
        store_kind: StoreKind,
        store_root: &'a str,
        status: Option<BackupStatus>,
    ) -> BoxStream<'a, Result<BackupRow, StorageError>> {
        self.inner
            .list_backup_rows_by_root(store_kind, store_root, status)
    }
    fn newest_available_backup_row<'a>(
        &'a self,
        store: &'a StoreIdentity,
    ) -> BoxFuture<'a, Result<Option<BackupRow>, StorageError>> {
        self.inner.newest_available_backup_row(store)
    }
    fn list_account_backup_rows<'a>(
        &'a self,
        account_id: &'a str,
        table_name: Option<&'a str>,
        bounds: &'a TimeBounds,
    ) -> BoxStream<'a, Result<BackupRow, StorageError>> {
        self.inner
            .list_account_backup_rows(account_id, table_name, bounds)
    }
    fn read_backup_row<'a>(
        &'a self,
        arn: &'a BackupArn,
    ) -> BoxFuture<'a, Result<Option<BackupRow>, StorageError>> {
        self.inner.read_backup_row(arn)
    }
    fn row_holding_backup_id<'a>(
        &'a self,
        backup_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<BackupRow>, StorageError>> {
        self.inner.row_holding_backup_id(backup_id)
    }
    fn start_backup_delete<'a>(
        &'a self,
        key: &'a BackupKey,
    ) -> BoxFuture<'a, Result<DeleteStart, StorageError>> {
        self.inner.start_backup_delete(key)
    }
    fn set_backup_deleted<'a>(
        &'a self,
        key: &'a BackupKey,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.set_backup_deleted(key)
    }
    fn remove_backup_row<'a>(
        &'a self,
        key: &'a BackupKey,
        store_kind: StoreKind,
        store_root: &'a str,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.remove_backup_row(key, store_kind, store_root)
    }
    fn forget_available_backup_row<'a>(
        &'a self,
        key: &'a BackupKey,
    ) -> BoxFuture<'a, Result<ForgetRow, StorageError>> {
        self.inner.forget_available_backup_row(key)
    }
    fn rewrite_store<'a>(
        &'a self,
        from_kind: StoreKind,
        from_root: &'a str,
        keys: &'a [BackupKey],
        to: &'a StoreIdentity,
    ) -> BoxFuture<'a, Result<u64, StorageError>> {
        self.inner.rewrite_store(from_kind, from_root, keys, to)
    }
    fn rewrite_store_runs_key_by_key(&self) -> bool {
        self.inner.rewrite_store_runs_key_by_key()
    }
    fn remove_dead_creating_backup_row<'a>(
        &'a self,
        key: &'a BackupKey,
        stale_after: Duration,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.remove_dead_creating_backup_row(key, stale_after)
    }
    fn claim_dead_backup<'a>(
        &'a self,
        key: &'a BackupKey,
        stale_after: Duration,
    ) -> BoxFuture<'a, Result<Option<Box<dyn JobClaim>>, StorageError>> {
        self.inner.claim_dead_backup(key, stale_after)
    }
    fn list_backup_rows_older_than<'a>(
        &'a self,
        status: BackupStatus,
        store: &'a StoreIdentity,
        clock: StaleClock,
        age: Duration,
    ) -> BoxStream<'a, Result<BackupRow, StorageError>> {
        self.inner
            .list_backup_rows_older_than(status, store, clock, age)
    }
    fn sweep_restore_registrations(&self) -> BoxFuture<'_, Result<Vec<String>, StorageError>> {
        self.inner.sweep_restore_registrations()
    }
    fn backup_in_use<'a>(
        &'a self,
        key: &'a BackupKey,
    ) -> BoxFuture<'a, Result<Option<String>, StorageError>> {
        self.inner.backup_in_use(key)
    }
    fn remove_restore_target<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.remove_restore_target(key)
    }
    fn remove_restore_target_exclusive<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.remove_restore_target_exclusive(key)
    }
    fn list_dead_restore_jobs(
        &self,
        stale_after: Duration,
    ) -> BoxFuture<'_, Result<Vec<RestoreJobRow>, StorageError>> {
        self.inner.list_dead_restore_jobs(stale_after)
    }
    fn list_running_restore_jobs(&self) -> BoxFuture<'_, Result<Vec<RestoreJobRow>, StorageError>> {
        self.inner.list_running_restore_jobs()
    }
    fn fail_restore_job<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
        owner_generation: u64,
        heartbeat_at: f64,
        reason: &'a str,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner
            .fail_restore_job(key, owner_generation, heartbeat_at, reason)
    }
    fn claim_restore<'a>(
        &'a self,
        account_id: &'a str,
        input: CreateTableInput,
        registration: &'a RestoreRegistrationRow,
    ) -> BoxFuture<'a, Result<RestoreRegistered, StorageError>> {
        self.inner.claim_restore(account_id, input, registration)
    }
    fn claim_restore_dead<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
        stale_after: Duration,
        spool_host: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn JobClaim>>, StorageError>> {
        self.inner.claim_restore_dead(key, stale_after, spool_host)
    }
    fn read_restore_job<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
    ) -> BoxFuture<'a, Result<Option<RestoreJobRow>, StorageError>> {
        self.inner.read_restore_job(key)
    }
    fn list_restore_jobs<'a>(
        &'a self,
        status: Option<JobStatus>,
    ) -> BoxFuture<'a, Result<Vec<RestoreJobRow>, StorageError>> {
        self.inner.list_restore_jobs(status)
    }
    fn read_store_ids<'a>(
        &'a self,
        store_kind: StoreKind,
        store_root: &'a str,
    ) -> BoxFuture<'a, Result<Vec<String>, StorageError>> {
        self.inner.read_store_ids(store_kind, store_root)
    }
    fn summarize_store_roots(&self) -> BoxFuture<'_, Result<Vec<StoreRootCount>, StorageError>> {
        self.inner.summarize_store_roots()
    }
    fn summary_counts_status_entries(&self) -> bool {
        self.inner.summary_counts_status_entries()
    }
    fn remove_orphan_status_entries<'a>(
        &'a self,
        store_kind: StoreKind,
        store_root: &'a str,
    ) -> BoxFuture<'a, Result<StatusEntrySweep, StorageError>> {
        self.inner
            .remove_orphan_status_entries(store_kind, store_root)
    }
    fn maintenance_claim<'a>(
        &'a self,
        holder: &'a str,
        stale_after: Duration,
    ) -> BoxFuture<'a, Result<Box<dyn MaintenanceClaim>, StorageError>> {
        self.inner.maintenance_claim(holder, stale_after)
    }
    fn check_maintenance_claim(
        &self,
        stale_after: Duration,
    ) -> BoxFuture<'_, Result<bool, StorageError>> {
        self.inner.check_maintenance_claim(stale_after)
    }
}
impl LegacyBackupReader for DataReadMiss {
    fn create(
        &self,
        account_id: &str,
        table_name: &str,
        backup_name: &str,
        permit: JobPermit,
    ) -> BoxFuture<'_, Result<BackupDetails, StorageError>> {
        self.inner
            .create(account_id, table_name, backup_name, permit)
    }
    fn describe(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupDescription, StorageError>> {
        self.inner.describe(account_id, backup_arn)
    }
    fn list(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> BoxFuture<'_, Result<Vec<BackupSummary>, StorageError>> {
        self.inner.list(account_id, table_name)
    }
    fn delete(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupDescription, StorageError>> {
        self.inner.delete(account_id, backup_arn)
    }
    fn restore_source(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupRestoreSource, StorageError>> {
        self.inner.restore_source(account_id, backup_arn)
    }
    fn restore(
        &self,
        account_id: &str,
        request: RestoreRequest,
        permit: JobPermit,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        self.inner.restore(account_id, request, permit)
    }
    fn abandoned_creating_backups(
        &self,
        stale_after: Duration,
    ) -> BoxFuture<'_, Result<Vec<AbandonedLegacyBackup>, StorageError>> {
        self.inner.abandoned_creating_backups(stale_after)
    }
    fn delete_fenced<'a>(
        &'a self,
        _account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.inner.delete_fenced(_account_id, backup_arn)
    }
    fn list_all(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        self.inner.list_all()
    }
    fn list_deleted(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        self.inner.list_deleted()
    }
    fn holder_status<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<Option<BackupStatus>, StorageError>> {
        self.inner.holder_status(account_id, backup_arn)
    }
    fn finish_replacement<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.finish_replacement(account_id, backup_arn)
    }
    fn remove_deleted<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.remove_deleted(account_id, backup_arn)
    }
    fn items(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<LegacyBackupItems, StorageError>> {
        self.inner.items(account_id, backup_arn)
    }
    fn replace_with_index_row<'a>(
        &'a self,
        row: &'a BackupRow,
    ) -> BoxFuture<'a, Result<Replaced, StorageError>> {
        self.inner.replace_with_index_row(row)
    }
}
impl RestoreEngine for DataReadMiss {
    fn bulk_load<'a>(
        &'a self,
        target: &'a RestoreTargetKey,
        claim: &'a dyn JobClaim,
        file: BulkLoadFile,
        items: BoxStream<'a, Result<Item, StorageError>>,
    ) -> BoxFuture<'a, Result<u64, StorageError>> {
        self.inner.bulk_load(target, claim, file, items)
    }
    fn finish_restore<'a>(
        &'a self,
        target: &'a RestoreTargetKey,
        claim: &'a dyn JobClaim,
        item_count: u64,
        size_bytes: u64,
    ) -> BoxFuture<'a, Result<Finished, StorageError>> {
        self.inner
            .finish_restore(target, claim, item_count, size_bytes)
    }
    fn count_restore_target<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
    ) -> BoxFuture<'a, Result<u64, StorageError>> {
        self.inner.count_restore_target(key)
    }
    fn restore_target_ready<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        self.inner.restore_target_ready(key)
    }
    fn read_restore_progress<'a>(
        &'a self,
        key: &'a RestoreTargetKey,
    ) -> BoxFuture<'a, Result<Vec<(u32, u64)>, StorageError>> {
        self.inner.read_restore_progress(key)
    }
    fn sweep_restore_progress<'a>(
        &'a self,
        running: &'a [String],
    ) -> BoxFuture<'a, Result<u64, StorageError>> {
        self.inner.sweep_restore_progress(running)
    }
}
impl SnapshotEngine for DataReadMiss {
    fn open_table_snapshot(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TableSnapshot, StorageError>> {
        self.inner.open_table_snapshot(account_id, table_name)
    }
}
impl WorkerStore for DataReadMiss {
    fn process_control_plane_transitions(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, StorageError>> {
        self.inner.process_control_plane_transitions()
    }
}
// These tests start no bulk operation, so the trait's defaults answer here.
impl BulkOperationStore for DataReadMiss {}
