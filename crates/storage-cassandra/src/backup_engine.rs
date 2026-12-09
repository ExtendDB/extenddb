// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Backup and restore implementation for Cassandra storage.
//!
//! Cassandra's native snapshots are node-local operational artifacts and require
//! filesystem/JMX orchestration that is not available through CQL. This module
//! therefore implements the DynamoDB-facing API as a logical snapshot: immutable
//! item JSON is stored in bounded partitions in the owning account keyspace,
//! while metadata and list access paths are stored in the catalog keyspace.
//!
//! # Restore
//!
//! The engine resolves the backup into the target's `CreateTableInput` and runs
//! every refusal; this module creates exactly that table, registers the
//! restore, and copies the items in a detached task.
//!
//! Registration and DeleteBackup are serialized by lightweight transactions on
//! one partition, the backup's own `backups_by_arn` row:
//!
//! * a restore adds its target to `active_restores` with
//!   `IF backup_status = 'AVAILABLE'`;
//! * DeleteBackup moves the backup to DELETING with
//!   `IF backup_status = 'AVAILABLE' AND active_restores = null`.
//!
//! Paxos orders the two on that partition, so a restore can register only
//! while the backup is AVAILABLE, and the backup cannot leave AVAILABLE while a
//! restore is registered. What Cassandra cannot give is one transaction over
//! the target's `tables` row and the backup row (they are different
//! partitions, in general on different replicas). The target row is therefore
//! created first (its `IF NOT EXISTS` reserves the name), and the registration
//! second; if the registration finds the backup no longer AVAILABLE, the target
//! is removed and the restore fails with "Backup not found". Between the two
//! steps a concurrent DescribeTable can see a CREATING target for a restore
//! that then fails; no restore ever copies from a backup DeleteBackup has
//! claimed.
//!
//! A registration whose target is no longer a CREATING restore target of this
//! backup (the copy activated it and then crashed before unregistering, or a
//! cleanup removed the target and crashed before unregistering) is stale.
//! DeleteBackup removes stale registrations before claiming the backup, so one
//! never blocks it.
//!
//! The target's `tables` row is also its restore job record (`restore_status`
//! RUNNING, `restore_kind` legacy, `restore_owner_generation`,
//! `restore_heartbeat_at`), written by the one `INSERT ... IF NOT EXISTS`.
//! From that insert until the copy ends, the restoring process refreshes
//! `restore_heartbeat_at` every
//! [`extenddb_storage::backup_catalog::JOB_HEARTBEAT_INTERVAL`] (first refresh
//! immediately; the one period every backend's jobs heartbeat at, which
//! `[backup] heartbeat_interval_secs` reaches in a later release) with a
//! lightweight transaction conditioned on the generation,
//! the claim's fencing token; a refresh that does not apply means another
//! owner took the target, and the copy stops without touching it
//! ([`JobHeartbeat`] states when a copy stops). The
//! engine's reconciler fails and removes a target whose heartbeat is older
//! than its stale window, through the `BackupCatalog` methods of
//! `backup_catalog.rs`. The ACTIVE flip marks the record DONE in the same
//! lightweight transaction; a failed copy marks it FAILED, conditioned on the
//! generation and on RUNNING, before the target is removed.
//!
//! The in-catalog create holds the same kind of claim on its CREATING
//! `backups_by_arn` row (`owner_generation`, `heartbeat_at`) and heartbeats it
//! while it copies. [`LegacyBackupReader::abandoned_creating_backups`] reports
//! a CREATING row whose heartbeat is stale, fenced to DELETING, for the
//! reconciler to finish through [`LegacyBackupReader::delete_fenced`].
//!
//! `restore_table_from_backup` spawns one task that registers and then
//! copies; the request future waits only for the registration outcome and
//! returns the CREATING description, so a dropped request does not stop the
//! restore.
//!
//! # `extenddb backup migrate-legacy`
//!
//! `items` reads a backup's buckets in order, each in pages by `item_index`
//! (a copy of the restore's read, which fetches a bucket whole).
//! `replace_with_index_row` converts the `backups_by_arn` row into its
//! catalog index row in place with one lightweight transaction conditioned
//! as DeleteBackup's claim is plus `store_kind = null`
//! (`backup_catalog.rs`), then writes its list and status entries and
//! deletes the buckets; the row is never both kinds, and no DELETED row is
//! left. DeleteBackup's claim carries `store_kind = null` too, so a delete
//! that read the in-catalog row before the conversion does not claim the
//! index row after it.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cdrs_tokio::types::map::Map;
use cdrs_tokio::types::{AsRust, IntoRustByName, rows::Row};
use extenddb_core::types::{
    AttributeDefinition, BackupDescription, BackupDetails, BackupSummary, CreateTableInput,
    DeleteTableInput, GsiInput, Item, KeySchemaElement, LsiInput, ProvisionedThroughput,
    SourceTableDetails, TableDescription, TableKeyInfo,
};
use extenddb_storage::backup_catalog::{
    AbandonedLegacyBackup, BackupRow, BackupStatus, LegacyBackupItems, LegacyBackupKey, Replaced,
    RestoreRegistrationRow, new_generation,
};
use extenddb_storage::backup_definition::{
    BACKUP_DEFINITION_VERSION, BackupTableDefinition, LegacyVectorState, throughput_from_catalog,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    BackupRestoreSource, JobPermit, LegacyBackupReader, MetadataEngine, RestoreRequest,
};
use futures::future::BoxFuture;
use futures::{StreamExt, TryStreamExt};

use crate::CassandraEngine;
use crate::create_table::RestoreTargetColumns;
use crate::delete_table::DeleteTableCaller;

/// Maximum number of item payloads stored in one Cassandra partition.
///
/// DynamoDB items are at most 400 KiB, so 64 items bound a partition to roughly
/// 25 MiB before Cassandra overhead.
const BACKUP_ITEMS_PER_BUCKET: i64 = 64;
const BACKUP_SCAN_PAGE_SIZE: i64 = 1_000;

/// Items a restore copy writes concurrently. Shared by the legacy copy and
/// the store-backed `bulk_load`.
pub(crate) const RESTORE_WRITE_CONCURRENCY: usize = 8;

/// Backup payload buckets a restore copy reads ahead of its writes.
const RESTORE_READ_AHEAD_BUCKETS: usize = 2;

/// Heartbeats that error in a row after which a job stops: three beats could
/// not confirm the claim, so the row may already be another owner's. One
/// error under a loaded node does not stop a job. A beat that hangs rather
/// than erroring is not counted (the loop waits on it); the bound then is
/// the per-bucket poll of [`JobHeartbeat::is_lost`], set by the beat that
/// returns once the row carries another generation.
const HEARTBEAT_ERRORS_TO_STOP: u32 = 3;

/// Attempts a restore makes to register on its backup when a stale
/// registration (cleared between attempts) kept the previous one from
/// applying.
const REGISTRATION_ATTEMPTS: usize = 3;

fn bucket_count(item_count: i64) -> i64 {
    if item_count <= 0 {
        0
    } else {
        (item_count + BACKUP_ITEMS_PER_BUCKET - 1) / BACKUP_ITEMS_PER_BUCKET
    }
}

fn backup_not_found(backup_arn: &str) -> StorageError {
    StorageError::Validation(format!("Backup not found: {backup_arn}"))
}

/// The error of a copy whose row it can no longer call its own: a heartbeat
/// found another owner on it (the reconciler found the heartbeat stale), or
/// [`HEARTBEAT_ERRORS_TO_STOP`] heartbeats in a row could not confirm the
/// claim. Nothing of the row or its payload is touched: whoever claims the
/// row (the reconciler, once the heartbeat is stale) removes it.
fn claim_lost(backup_arn: &str) -> StorageError {
    StorageError::Internal(format!(
        "backup {backup_arn}: the claim on its row was lost or could not be confirmed while \
         the items copied; the row's owner removes it"
    ))
}

/// The shared text, [`extenddb_storage::backup_catalog::backup_in_use`].
fn backup_in_use(table_name: &str, backup_arn: &str) -> StorageError {
    extenddb_storage::backup_catalog::backup_in_use(table_name, backup_arn)
}

/// The error of a restore whose [`REGISTRATION_ATTEMPTS`] all found the
/// backup's registration taken by a restore that was just starting (or just
/// stopping, its stale entry cleared between attempts). The backup is
/// AVAILABLE, so this is `BackupInUse`, not a missing backup; the same text
/// as the MongoDB backend's for the same situation.
fn registration_exhausted(
    registered: Result<bool, StorageError>,
    backup_arn: &str,
) -> StorageError {
    match registered {
        Err(error) => error,
        Ok(_) => StorageError::BackupInUse(format!(
            "Backup is being used by another restore that is starting; retry: {backup_arn}"
        )),
    }
}

#[derive(Debug)]
pub(crate) struct StoredBackup {
    backup_arn: String,
    account_id: String,
    backup_name: String,
    table_id: String,
    table_name: String,
    table_arn: String,
    pub(crate) backup_status: String,
    backup_type: String,
    backup_size_bytes: i64,
    pub(crate) item_count: i64,
    key_schema: String,
    attribute_definitions: String,
    billing_mode: String,
    provisioned_throughput: Option<String>,
    table_created_at: i64,
    created_at: i64,
    /// `BackupTableDefinition` JSON; `None` for a row written before V005.
    definition: Option<String>,
    /// Restore target `table_id` -> target table name, while registered.
    pub(crate) active_restores: HashMap<String, String>,
    /// Set on a catalog index row (a backup whose bytes live in a store);
    /// unset on an in-catalog backup. The two readers never see each other's
    /// rows.
    pub(crate) store_kind: Option<String>,
    pub(crate) store_root: Option<String>,
    pub(crate) store_id: Option<String>,
}

impl StoredBackup {
    fn from_row(row: &Row) -> Result<Self, StorageError> {
        let active_restores: Result<Option<Map>, _> = row.get_by_name("active_restores");
        let active_restores = match active_restores {
            Ok(Some(map)) => map
                .as_rust::<HashMap<String, String>>()
                .map_err(|e| StorageError::Internal(format!("Parse active_restores: {e}")))?
                .unwrap_or_default(),
            // Null when empty. Every catalog this release serves has the
            // column (catalog migration 1 creates it).
            Ok(None) | Err(_) => HashMap::new(),
        };
        Ok(Self {
            backup_arn: row
                .get_r_by_name("backup_arn")
                .map_err(|e| StorageError::Internal(format!("Parse backup_arn: {e}")))?,
            account_id: row
                .get_r_by_name("account_id")
                .map_err(|e| StorageError::Internal(format!("Parse account_id: {e}")))?,
            backup_name: row
                .get_r_by_name("backup_name")
                .map_err(|e| StorageError::Internal(format!("Parse backup_name: {e}")))?,
            table_id: row
                .get_r_by_name("table_id")
                .map_err(|e| StorageError::Internal(format!("Parse table_id: {e}")))?,
            table_name: row
                .get_r_by_name("table_name")
                .map_err(|e| StorageError::Internal(format!("Parse table_name: {e}")))?,
            table_arn: row
                .get_r_by_name("table_arn")
                .map_err(|e| StorageError::Internal(format!("Parse table_arn: {e}")))?,
            backup_status: row
                .get_r_by_name("backup_status")
                .map_err(|e| StorageError::Internal(format!("Parse backup_status: {e}")))?,
            backup_type: row
                .get_r_by_name("backup_type")
                .map_err(|e| StorageError::Internal(format!("Parse backup_type: {e}")))?,
            backup_size_bytes: row.get_r_by_name("backup_size_bytes").unwrap_or(0),
            item_count: row.get_r_by_name("item_count").unwrap_or(0),
            key_schema: row
                .get_r_by_name("key_schema")
                .map_err(|e| StorageError::Internal(format!("Parse key_schema: {e}")))?,
            attribute_definitions: row
                .get_r_by_name("attribute_definitions")
                .map_err(|e| StorageError::Internal(format!("Parse attribute_definitions: {e}")))?,
            billing_mode: row
                .get_r_by_name("billing_mode")
                .map_err(|e| StorageError::Internal(format!("Parse billing_mode: {e}")))?,
            provisioned_throughput: row.get_by_name("provisioned_throughput").ok().flatten(),
            table_created_at: row
                .get_r_by_name("table_created_at")
                .map_err(|e| StorageError::Internal(format!("Parse table_created_at: {e}")))?,
            created_at: row
                .get_r_by_name("created_at")
                .map_err(|e| StorageError::Internal(format!("Parse created_at: {e}")))?,
            definition: row.get_by_name("definition").ok().flatten(),
            active_restores,
            store_kind: row.get_by_name("store_kind").ok().flatten(),
            store_root: row.get_by_name("store_root").ok().flatten(),
            store_id: row.get_by_name("store_id").ok().flatten(),
        })
    }

    /// Whether this row belongs to the in-catalog (legacy) format rather than
    /// the catalog index.
    pub(crate) fn is_in_catalog(&self) -> bool {
        self.store_kind.is_none()
    }

    fn details(&self) -> BackupDetails {
        BackupDetails {
            backup_arn: self.backup_arn.clone(),
            backup_name: self.backup_name.clone(),
            backup_status: self.backup_status.clone(),
            backup_type: self.backup_type.clone(),
            backup_size_bytes: self.backup_size_bytes,
            backup_creation_date_time: crate::cassandra_util::millis_to_seconds_f64(
                self.created_at,
            ),
        }
    }

    fn summary(&self) -> BackupSummary {
        BackupSummary {
            backup_arn: self.backup_arn.clone(),
            backup_name: self.backup_name.clone(),
            table_name: self.table_name.clone(),
            table_id: self.table_id.clone(),
            table_arn: self.table_arn.clone(),
            backup_status: self.backup_status.clone(),
            backup_type: self.backup_type.clone(),
            backup_size_bytes: self.backup_size_bytes,
            backup_creation_date_time: crate::cassandra_util::millis_to_seconds_f64(
                self.created_at,
            ),
        }
    }

    fn parsed_key_schema(&self) -> Result<Vec<KeySchemaElement>, StorageError> {
        serde_json::from_str(&self.key_schema)
            .map_err(|e| StorageError::Internal(format!("Parse key schema: {e}")))
    }

    fn parsed_attribute_definitions(&self) -> Result<Vec<AttributeDefinition>, StorageError> {
        serde_json::from_str(&self.attribute_definitions)
            .map_err(|e| StorageError::Internal(format!("Parse attributes: {e}")))
    }

    fn parsed_definition(&self) -> Result<Option<BackupTableDefinition>, StorageError> {
        self.definition
            .as_deref()
            .map(|text| {
                let value = serde_json::from_str(text).map_err(|e| {
                    StorageError::Internal(format!(
                        "backup {} table definition: {e}",
                        self.backup_arn
                    ))
                })?;
                BackupTableDefinition::from_json(value, &self.backup_arn)
            })
            .transpose()
    }

    fn description(&self) -> Result<BackupDescription, StorageError> {
        Ok(BackupDescription {
            backup_details: self.details(),
            source_table_details: SourceTableDetails {
                table_name: self.table_name.clone(),
                table_id: self.table_id.clone(),
                table_arn: self.table_arn.clone(),
                key_schema: self.parsed_key_schema()?,
                item_count: self.item_count,
                table_size_bytes: self.backup_size_bytes,
                billing_mode: Some(self.billing_mode.clone()),
                table_creation_date_time: crate::cassandra_util::millis_to_seconds_f64(
                    self.table_created_at,
                ),
                provisioned_throughput: None,
                on_demand_throughput: None,
            },
            source_table_feature_details: None,
        })
    }
}

/// Everything the detached restore copy needs, owned.
#[derive(Clone)]
struct RestoreJob {
    account_id: String,
    target_name: String,
    table_id: String,
    backup_arn: String,
    item_count: i64,
    backup_size_bytes: i64,
    key_schema: Vec<KeySchemaElement>,
    attribute_definitions: Vec<AttributeDefinition>,
    /// The claim's fencing token on the target row.
    generation: u64,
}

enum CopyError {
    /// The row is no longer this copy's (another owner claimed it). Whoever
    /// claimed it owns what happens to it.
    OwnershipLost,
    Failed(StorageError),
}

/// A spawned task that is aborted when this value is dropped. Dropping a bare
/// `JoinHandle` detaches its task; holding the handle in this guard instead
/// stops the task on every exit of its owner: return, `?`, panic unwinding,
/// or the owner's future being dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The heartbeat of one job's row (a restore target or an in-catalog
/// backup being created), running from the moment the row is inserted until
/// this value is dropped.
///
/// When a copy stops, in one place: a heartbeat that does not apply
/// (`Ok(false)`: another owner holds the row) stops the heartbeat and sets
/// [`Self::is_lost`]; so does the [`HEARTBEAT_ERRORS_TO_STOP`]th heartbeat
/// that errors in a row (three beats could not confirm the claim, which may
/// be another owner's by now); a heartbeat error before that is logged and
/// the next period tries again, so one error under a loaded node does not
/// stop a job. A beat that hangs is not an error and is not counted: the
/// loop waits on it, and the copy's own writes, on the same session, hang
/// with it; the beat that returns is conditioned on the row's generation, so
/// a row the reconciler fenced meanwhile sets [`Self::is_lost`] and the
/// copy's per-bucket poll stops it after at most one more bucket, its row
/// writes (activation, abandonment) conditioned on the generation too. The
/// copy polls [`Self::is_lost`] between units of work and, once it is set,
/// touches neither the row nor its data again.
pub(crate) struct JobHeartbeat {
    _task: AbortOnDrop,
    lost: Arc<AtomicBool>,
}

impl JobHeartbeat {
    /// The heartbeat of a job of `account_id`: [`Self::spawn_every`] at the
    /// period the jobs heartbeat at (`JOB_HEARTBEAT_INTERVAL`, or the period
    /// a test hook set for the account), the beats failing where a test hook
    /// asks them to.
    fn spawn<F, Fut>(account_id: &str, label: String, mut beat: F) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<bool, StorageError>> + Send,
    {
        let interval = crate::test_hooks::heartbeat_interval(account_id);
        let account_id = account_id.to_owned();
        Self::spawn_every(interval, label, move || {
            let injected = crate::test_hooks::heartbeat_error(&account_id);
            let real = beat();
            async move {
                match injected {
                    Some(error) => Err(error),
                    None => real.await,
                }
            }
        })
    }

    /// Run `beat` now and then every `interval` until this value is dropped
    /// or the heartbeat stops as the type's doc says. `beat` returns whether
    /// the row is still this job's.
    fn spawn_every<F, Fut>(interval: Duration, label: String, mut beat: F) -> Self
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<bool, StorageError>> + Send,
    {
        let lost = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&lost);
        let task = tokio::spawn(async move {
            // The first tick completes immediately.
            let mut ticker = tokio::time::interval(interval);
            let mut errors_in_a_row = 0_u32;
            loop {
                ticker.tick().await;
                match beat().await {
                    Ok(true) => errors_in_a_row = 0,
                    Ok(false) => {
                        flag.store(true, Ordering::Release);
                        break;
                    }
                    Err(error) => {
                        errors_in_a_row += 1;
                        if errors_in_a_row >= HEARTBEAT_ERRORS_TO_STOP {
                            tracing::error!(
                                "{label}: heartbeat failed {errors_in_a_row} times in a row \
                                 ({error}); the claim is unconfirmed and the copy stops"
                            );
                            flag.store(true, Ordering::Release);
                            break;
                        }
                        tracing::warn!("{label}: heartbeat failed: {error}");
                    }
                }
            }
        });
        Self {
            _task: AbortOnDrop(task),
            lost,
        }
    }

    /// Whether the heartbeat stopped: a beat found the row no longer owned by
    /// this job, or [`HEARTBEAT_ERRORS_TO_STOP`] beats in a row could not
    /// confirm it.
    fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }
}

/// What the heartbeat's lightweight transaction is conditioned on.
struct HeartbeatTarget {
    account_id: String,
    target_name: String,
    table_id: String,
    generation: u64,
}

impl CassandraEngine {
    /// The `backups_by_arn` row of either kind, read at quorum, if there is
    /// one.
    pub(crate) async fn load_stored_backup(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<Option<StoredBackup>, StorageError> {
        let query = format!(
            "SELECT * FROM {}.backups_by_arn WHERE account_id = ? AND backup_arn = ?",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows::<StorageError>(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, backup_arn),
            "backup",
        )
        .await?;
        rows.first()
            .map(StoredBackup::from_row)
            .transpose()
            .map(|row| row.filter(|backup| backup.account_id == account_id))
    }

    /// The in-catalog backup `backup_arn` names; a catalog index row (one
    /// with `store_kind` set) is not one, and is "not found" here.
    async fn load_backup(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<StoredBackup, StorageError> {
        self.load_stored_backup(account_id, backup_arn)
            .await?
            .filter(StoredBackup::is_in_catalog)
            .ok_or_else(|| backup_not_found(backup_arn))
    }

    async fn load_available_backup(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<StoredBackup, StorageError> {
        let backup = self.load_backup(account_id, backup_arn).await?;
        if backup.backup_status != "AVAILABLE" {
            return Err(backup_not_found(backup_arn));
        }
        Ok(backup)
    }

    /// The AVAILABLE catalog-index backup (`store_kind` set) `backup_arn`
    /// names; an in-catalog row is "not found" here, the mirror of
    /// [`Self::load_available_backup`]. A store-backed restore reads this
    /// row, not the legacy one.
    async fn load_available_index_backup(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<StoredBackup, StorageError> {
        let backup = self
            .load_stored_backup(account_id, backup_arn)
            .await?
            .filter(|backup| !backup.is_in_catalog())
            .ok_or_else(|| backup_not_found(backup_arn))?;
        if backup.backup_status != "AVAILABLE" {
            return Err(backup_not_found(backup_arn));
        }
        Ok(backup)
    }

    /// Delete a backup's `backup_items` buckets: the `bucket_count(item_count)`
    /// the row accounts for, then every further bucket until an empty one.
    /// The create writes buckets in order and publishes `item_count` last, so
    /// a create that died mid-copy leaves a row whose count is 0 and whose
    /// buckets are contiguous from 0; the probe finds them all.
    pub(crate) async fn cleanup_backup_payload(
        &self,
        account_id: &str,
        backup_arn: &str,
        item_count: i64,
    ) -> Result<(), StorageError> {
        let account_keyspace = self.account_keyspace(account_id);
        let delete = format!(
            "DELETE FROM {account_keyspace}.backup_items WHERE backup_arn = ? AND bucket = ?"
        );
        let probe = format!(
            "SELECT item_index FROM {account_keyspace}.backup_items \
             WHERE backup_arn = ? AND bucket = ? LIMIT 1"
        );
        let known = bucket_count(item_count);
        let mut bucket = 0_i64;
        loop {
            #[allow(clippy::cast_possible_truncation)]
            let bucket_i32 = bucket as i32;
            if bucket >= known {
                let rows = crate::cassandra_util::query_rows::<StorageError>(
                    &self.session,
                    &probe,
                    cdrs_tokio::query_values!(backup_arn, bucket_i32),
                    "probe backup payload",
                )
                .await?;
                if rows.is_empty() {
                    return Ok(());
                }
            }
            self.session
                .run(
                    Stmt::Write,
                    &delete,
                    cdrs_tokio::query_values!(backup_arn, bucket_i32),
                )
                .await
                .map_err(|e| StorageError::Internal(format!("Delete backup payload: {e}")))?;
            bucket += 1;
        }
    }

    /// The second half of a legacy delete, on a row that is DELETING: its
    /// list entries and payload go (idempotent, so a second caller that
    /// finds the row DELETING may run it too), then the row is marked
    /// DELETED under a lightweight transaction conditioned on DELETING.
    async fn finish_delete(&self, backup: &StoredBackup) -> Result<(), StorageError> {
        self.remove_backup_index_rows(backup).await?;
        self.cleanup_backup_payload(&backup.account_id, &backup.backup_arn, backup.item_count)
            .await?;
        let mark_deleted = format!(
            "UPDATE {}.backups_by_arn SET backup_status = 'DELETED' \
             WHERE account_id = ? AND backup_arn = ? \
             IF backup_status = 'DELETING'",
            self.catalog_keyspace()
        );
        crate::cassandra_util::query_lwt(
            &self.session,
            &mark_deleted,
            cdrs_tokio::query_values!(backup.account_id.as_str(), backup.backup_arn.as_str()),
        )
        .await
        .map_err(|e| StorageError::Internal(format!("Mark backup deleted: {e}")))?;
        Ok(())
    }

    async fn remove_backup_index_rows(&self, backup: &StoredBackup) -> Result<(), StorageError> {
        let catalog = self.catalog_keyspace();
        let by_account = format!(
            "DELETE FROM {catalog}.backups_by_account WHERE account_id = ? AND created_at = ? AND backup_arn = ?"
        );
        self.session
            .run(
                Stmt::Write,
                &by_account,
                cdrs_tokio::query_values!(
                    backup.account_id.as_str(),
                    backup.created_at,
                    backup.backup_arn.as_str()
                ),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Delete account backup index: {e}")))?;

        let by_table = format!(
            "DELETE FROM {catalog}.backups_by_table WHERE account_id = ? AND table_name = ? AND created_at = ? AND backup_arn = ?"
        );
        self.session
            .run(
                Stmt::Write,
                &by_table,
                cdrs_tokio::query_values!(
                    backup.account_id.as_str(),
                    backup.table_name.as_str(),
                    backup.created_at,
                    backup.backup_arn.as_str()
                ),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Delete table backup index: {e}")))?;
        Ok(())
    }

    /// The definition a backup of `table_name` records, read from the table's
    /// catalog row (billing, throughput, class, SSE, on-demand throughput),
    /// its description (indexes, stream specification), and DescribeTimeToLive.
    async fn backup_definition_for_table(
        &self,
        account_id: &str,
        table_name: &str,
        table: &TableDescription,
    ) -> Result<BackupTableDefinition, StorageError> {
        let query = format!(
            "SELECT billing_mode, provisioned_throughput, table_class, sse_specification, \
             on_demand_throughput FROM {}.tables WHERE account_id = ? AND table_name = ?",
            self.catalog_keyspace()
        );
        let row = crate::cassandra_util::query_optional::<StorageError>(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, table_name),
            "backup definition",
        )
        .await?
        .ok_or_else(|| StorageError::TableNotFound(table_name.to_owned()))?;
        let json_column = |name: &str| -> Result<Option<serde_json::Value>, StorageError> {
            let text: Option<String> = row.get_by_name(name).ok().flatten();
            text.map(|t| {
                serde_json::from_str(&t)
                    .map_err(|e| StorageError::Internal(format!("Parse {name}: {e}")))
            })
            .transpose()
        };
        let billing_mode: String = row
            .get_r_by_name("billing_mode")
            .map_err(|e| StorageError::Internal(format!("Parse billing_mode: {e}")))?;
        let provisioned_throughput =
            throughput_from_catalog(json_column("provisioned_throughput")?.as_ref());
        let sse_specification = json_column("sse_specification")?;
        let on_demand_throughput = json_column("on_demand_throughput")?
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("Parse on_demand_throughput: {e}")))?;
        let table_class: Option<String> = row.get_by_name("table_class").ok().flatten();

        let global_secondary_indexes = table
            .global_secondary_indexes
            .iter()
            .flatten()
            .map(|gsi| GsiInput {
                index_name: gsi.index_name.clone(),
                key_schema: gsi.key_schema.clone(),
                projection: gsi.projection.clone(),
                provisioned_throughput: gsi.provisioned_throughput.as_ref().map(|pt| {
                    ProvisionedThroughput {
                        read_capacity_units: pt.read_capacity_units,
                        write_capacity_units: pt.write_capacity_units,
                    }
                }),
                warm_throughput: None,
            })
            .collect();
        let local_secondary_indexes = table
            .local_secondary_indexes
            .iter()
            .flatten()
            .map(|lsi| LsiInput {
                index_name: lsi.index_name.clone(),
                key_schema: lsi.key_schema.clone(),
                projection: lsi.projection.clone(),
            })
            .collect();
        let time_to_live = MetadataEngine::describe_ttl(self, account_id, table_name).await?;

        Ok(BackupTableDefinition {
            version: BACKUP_DEFINITION_VERSION,
            billing_mode,
            provisioned_throughput,
            global_secondary_indexes,
            local_secondary_indexes,
            table_class,
            sse_specification,
            on_demand_throughput,
            // The Cassandra backend has no vector indexes (CreateTable does
            // not create them), so a Cassandra table never has any to record.
            vector_index_names: Vec::new(),
            time_to_live: Some(time_to_live),
            stream_specification: table.stream_specification.clone(),
        })
    }

    // ── Restore registration ────────────────────────────────────────────────

    /// Register a restore target on its source backup, only while the backup
    /// is AVAILABLE and no other restore is registered on it (one restore of
    /// a backup at a time, as the service: a second one while the first is
    /// CREATING is `BackupInUse`). A legacy restore's registration
    /// (`in_catalog`) is also conditioned on `store_kind = null`: the row
    /// `replace_with_index_row` converted into an index row after the
    /// restore read it is no longer the in-catalog backup the restore copies
    /// from. Returns whether it registered; when it did not,
    /// [`Self::registration_refusal`] tells which condition failed.
    async fn register_restore(
        &self,
        account_id: &str,
        backup_arn: &str,
        table_id: &str,
        target_name: &str,
        in_catalog: bool,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "UPDATE {}.backups_by_arn SET active_restores[?] = ? \
             WHERE account_id = ? AND backup_arn = ? \
             IF backup_status = 'AVAILABLE' AND active_restores = null{}",
            self.catalog_keyspace(),
            if in_catalog {
                " AND store_kind = null"
            } else {
                ""
            }
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(table_id, target_name, account_id, backup_arn),
        )
        .await?;
        crate::cassandra_util::lwt_applied(&result)
    }

    /// Why [`Self::register_restore`] did not apply, from a re-read of the
    /// backup: `BackupInUse` naming the target when a registered restore is
    /// still copying; after clearing stale registrations (a target that
    /// activated or was removed before unregistering) `Ok(())` so the caller
    /// can register again; `Backup not found` when it is no longer AVAILABLE.
    async fn registration_refusal(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<(), StorageError> {
        let backup = self.load_backup(account_id, backup_arn).await?;
        if backup.backup_status != "AVAILABLE" {
            return Err(backup_not_found(backup_arn));
        }
        self.ensure_backup_not_restoring(&backup).await
    }

    /// [`Self::registration_refusal`] for a store-backed (index) backup: it
    /// re-reads the catalog-index row rather than the in-catalog one.
    async fn registration_refusal_index(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<(), StorageError> {
        let backup = self
            .load_stored_backup(account_id, backup_arn)
            .await?
            .filter(|backup| !backup.is_in_catalog())
            .ok_or_else(|| backup_not_found(backup_arn))?;
        if backup.backup_status != "AVAILABLE" {
            return Err(backup_not_found(backup_arn));
        }
        self.ensure_backup_not_restoring(&backup).await
    }

    async fn unregister_restore(
        &self,
        account_id: &str,
        backup_arn: &str,
        table_id: &str,
    ) -> Result<(), StorageError> {
        let query = format!(
            "DELETE active_restores[?] FROM {}.backups_by_arn \
             WHERE account_id = ? AND backup_arn = ? IF EXISTS",
            self.catalog_keyspace()
        );
        crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(table_id, account_id, backup_arn),
        )
        .await?;
        Ok(())
    }

    /// True if `target_name` is, right now, a CREATING restore target with
    /// this `table_id` restoring from `backup_arn`.
    async fn restore_target_in_progress(
        &self,
        account_id: &str,
        backup_arn: &str,
        table_id: &str,
        target_name: &str,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "SELECT table_id, table_status, restore_source_backup_arn FROM {}.tables \
             WHERE account_id = ? AND table_name = ?",
            self.catalog_keyspace()
        );
        let row = crate::cassandra_util::query_rows::<StorageError>(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, target_name),
            "restore target",
        )
        .await?
        .into_iter()
        .next();
        let Some(row) = row else {
            return Ok(false);
        };
        let row_table_id: Option<String> = row.get_by_name("table_id").ok().flatten();
        let status: Option<String> = row.get_by_name("table_status").ok().flatten();
        let source: Option<String> = row.get_by_name("restore_source_backup_arn").ok().flatten();
        Ok(row_table_id.as_deref() == Some(table_id)
            && status.as_deref() == Some("CREATING")
            && source.as_deref() == Some(backup_arn))
    }

    /// The source backup ARN of the CREATING restore target named
    /// `table_name`, if there is one right now; `None` for no table, a table
    /// that is not CREATING, or a CREATING table that is not a restore target.
    async fn creating_restore_target_under_name(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<String>, StorageError> {
        let query = format!(
            "SELECT table_status, restore_source_backup_arn FROM {}.tables \
             WHERE account_id = ? AND table_name = ?",
            self.catalog_keyspace()
        );
        let row = crate::cassandra_util::query_rows::<StorageError>(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, table_name),
            "restore target",
        )
        .await?
        .into_iter()
        .next();
        let Some(row) = row else {
            return Ok(None);
        };
        let status: Option<String> = row.get_by_name("table_status").ok().flatten();
        let source: Option<String> = row.get_by_name("restore_source_backup_arn").ok().flatten();
        Ok(match (status.as_deref(), source) {
            (Some("CREATING"), Some(source)) => Some(source),
            _ => None,
        })
    }

    /// The name of a CREATING restore target whose `restore_source_backup_arn`
    /// is `backup_arn`, read from the `tables` rows directly rather than from
    /// the backup's `active_restores` map: a store-backed registration writes
    /// the target row before the map entry, so this catches an in-flight
    /// registration the map does not yet name (the in-use check would
    /// otherwise miss it and a second restore's own override validation
    /// would answer first). A table
    /// scan filtered on the two columns; the in-use check is a control-plane
    /// path (DeleteBackup, a restore's registration), not a hot path.
    pub(crate) async fn creating_restore_target_of_backup(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> Result<Option<String>, StorageError> {
        let query = format!(
            "SELECT table_name FROM {}.tables \
             WHERE account_id = ? AND restore_source_backup_arn = ? AND table_status = 'CREATING' \
             ALLOW FILTERING",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows::<StorageError>(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, backup_arn),
            "restore target of backup",
        )
        .await?;
        Ok(rows.first().and_then(|row| {
            let name: Option<String> = row.get_by_name("table_name").ok().flatten();
            name
        }))
    }

    /// The name of a CREATING restore target registered on `backup` and still
    /// being restored (the in-use rule: it reads the target's status, not the
    /// registration alone); `None` when there is none. Every registration
    /// whose target is no longer being restored is cleared on the way, so it
    /// cannot hold the row's lock against a delete.
    pub(crate) async fn creating_restore_target(
        &self,
        backup: &StoredBackup,
    ) -> Result<Option<String>, StorageError> {
        for (table_id, target_name) in &backup.active_restores {
            if self
                .restore_target_in_progress(
                    &backup.account_id,
                    &backup.backup_arn,
                    table_id,
                    target_name,
                )
                .await?
            {
                return Ok(Some(target_name.clone()));
            }
            tracing::info!(
                "Backup {}: clearing stale restore registration of table {target_name} \
                 ({table_id}); the target is no longer being restored",
                backup.backup_arn
            );
            self.unregister_restore(&backup.account_id, &backup.backup_arn, table_id)
                .await?;
        }
        Ok(None)
    }

    /// BackupInUse naming the target if a registered restore of `backup` is
    /// still copying; otherwise `Ok(())` with every stale registration
    /// cleared.
    async fn ensure_backup_not_restoring(&self, backup: &StoredBackup) -> Result<(), StorageError> {
        match self.creating_restore_target(backup).await? {
            Some(target_name) => Err(backup_in_use(&target_name, &backup.backup_arn)),
            None => Ok(()),
        }
    }

    // ── Restore copy (detached) ─────────────────────────────────────────────

    /// Start the heartbeat of the restore target `table_id`, whose row has
    /// just been inserted. Called by the restore path of `create_table` right
    /// after the insert, before the target's data and index DDL, so the time
    /// that DDL takes (each statement waits for schema agreement) does not
    /// count against the reconciler's stale window.
    pub(crate) fn start_restore_heartbeat(
        &self,
        account_id: &str,
        target_name: &str,
        table_id: &str,
        generation: u64,
    ) -> JobHeartbeat {
        let state = Arc::new((
            self.clone(),
            HeartbeatTarget {
                account_id: account_id.to_owned(),
                target_name: target_name.to_owned(),
                table_id: table_id.to_owned(),
                generation,
            },
        ));
        JobHeartbeat::spawn(
            account_id,
            format!("Restore of table {target_name}"),
            move || {
                let state = Arc::clone(&state);
                async move { state.0.heartbeat_restore_target(&state.1).await }
            },
        )
    }

    /// Refresh the target's `restore_heartbeat_at` on the coordinator's
    /// clock, conditioned on the claim's generation, on the record still
    /// RUNNING (a FAILED write, the reconciler's or the job's own, stops the
    /// copy at its next heartbeat, as on the other three backends) and on the
    /// target still CREATING (a target claimed to DELETING is the removal's);
    /// `false` when any of those moved.
    async fn heartbeat_restore_target(&self, job: &HeartbeatTarget) -> Result<bool, StorageError> {
        let query = format!(
            "UPDATE {}.tables SET restore_heartbeat_at = toTimestamp(now()) \
             WHERE account_id = ? AND table_name = ? \
             IF table_id = ? AND table_status = 'CREATING' AND restore_status = 'RUNNING' \
             AND restore_owner_generation = ?",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                job.account_id.as_str(),
                job.target_name.as_str(),
                job.table_id.as_str(),
                crate::backup_catalog::generation_column(job.generation)
            ),
        )
        .await?;
        crate::cassandra_util::lwt_applied(&result)
    }

    /// Flip the target ACTIVE and mark its job record DONE in one lightweight
    /// transaction, conditioned on the table still being a CREATING target
    /// whose record is RUNNING under this claim's generation. `false` when
    /// another owner (the reconciler) claimed the target first.
    async fn activate_restore_target(
        &self,
        job: &RestoreJob,
        item_count: i64,
        table_size_bytes: i64,
    ) -> Result<bool, StorageError> {
        self.activate_restore_target_row(
            &job.account_id,
            &job.target_name,
            &job.table_id,
            job.generation,
            item_count,
            table_size_bytes,
        )
        .await
    }

    /// The ACTIVE flip's lightweight transaction, by the target's address and
    /// the claim's generation. Shared by the legacy copy
    /// ([`Self::activate_restore_target`]) and the store-backed
    /// [`extenddb_storage::restore_engine::RestoreEngine::finish_restore`].
    pub(crate) async fn activate_restore_target_row(
        &self,
        account_id: &str,
        target_name: &str,
        table_id: &str,
        generation: u64,
        item_count: i64,
        table_size_bytes: i64,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "UPDATE {}.tables SET table_status = 'ACTIVE', status_transition_at = NULL, \
             item_count = ?, table_size_bytes = ?, restore_status = 'DONE', \
             restore_completed_at = toTimestamp(now()) \
             WHERE account_id = ? AND table_name = ? \
             IF table_id = ? AND table_status = 'CREATING' AND restore_owner_generation = ? \
             AND restore_status = 'RUNNING'",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                item_count,
                table_size_bytes,
                account_id,
                target_name,
                table_id,
                crate::backup_catalog::generation_column(generation)
            ),
        )
        .await?;
        crate::cassandra_util::lwt_applied(&result)
    }

    /// Remove a restore target this caller has claimed (or that never had a
    /// copy): unregister it from its backup first, so a crash between the two
    /// steps leaves a target the reconciler removes rather than a registration
    /// that names nothing; then drop the incarnation with this `table_id`.
    pub(crate) async fn drop_restore_target(
        &self,
        account_id: &str,
        target_name: &str,
        table_id: &str,
        backup_arn: &str,
    ) -> Result<(), StorageError> {
        self.unregister_restore(account_id, backup_arn, table_id)
            .await?;
        match self
            .delete_table_as(
                account_id,
                DeleteTableInput {
                    table_name: target_name.to_owned(),
                },
                DeleteTableCaller::RestoreCleanup { table_id },
            )
            .await
        {
            Ok(_) | Err(StorageError::TableNotFound(_)) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// The copy failed while this process still owned the target: mark the
    /// job record FAILED with the reason and claim the target for removal
    /// (CREATING to DELETING) in one lightweight transaction conditioned on
    /// the generation and on RUNNING, then remove it. A record another
    /// generation owns means the claim holder owns the target, and nothing
    /// further is touched.
    async fn abandon_restore_target(&self, job: &RestoreJob, reason: &str) {
        let query = format!(
            "UPDATE {}.tables SET table_status = 'DELETING', restore_status = 'FAILED', \
             restore_failure_reason = ?, restore_completed_at = toTimestamp(now()) \
             WHERE account_id = ? AND table_name = ? \
             IF table_id = ? AND table_status = 'CREATING' AND restore_owner_generation = ? \
             AND restore_status = 'RUNNING'",
            self.catalog_keyspace()
        );
        let claimed = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                reason,
                job.account_id.as_str(),
                job.target_name.as_str(),
                job.table_id.as_str(),
                crate::backup_catalog::generation_column(job.generation)
            ),
        )
        .await
        .and_then(|result| crate::cassandra_util::lwt_applied(&result));
        match claimed {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(
                    "Restore of table {} from {}: target no longer owned by this process; \
                     leaving it to its new owner",
                    job.target_name,
                    job.backup_arn
                );
                return;
            }
            Err(error) => {
                tracing::error!(
                    "Restore of table {} from {}: could not mark the failed restore FAILED \
                     ({error}); the reconciler removes the target once its heartbeat is stale",
                    job.target_name,
                    job.backup_arn
                );
                return;
            }
        }
        match self
            .drop_restore_target(
                &job.account_id,
                &job.target_name,
                &job.table_id,
                &job.backup_arn,
            )
            .await
        {
            Ok(()) => tracing::info!(
                "Restore of table {} from {}: removed the failed target",
                job.target_name,
                job.backup_arn
            ),
            Err(error) => tracing::error!(
                "Restore of table {} from {}: removing the failed target failed ({error}); \
                 the reconciler retries it",
                job.target_name,
                job.backup_arn
            ),
        }
    }

    /// The items of one payload bucket of `backup_arn`, each with the byte
    /// length of its stored JSON.
    async fn read_backup_bucket(
        &self,
        account_keyspace: &str,
        backup_arn: &str,
        bucket: i64,
    ) -> Result<Vec<(Item, usize)>, StorageError> {
        let query = format!(
            "SELECT item_data FROM {account_keyspace}.backup_items WHERE backup_arn = ? AND bucket = ?"
        );
        #[allow(clippy::cast_possible_truncation)]
        let bucket = bucket as i32;
        let rows = self
            .session
            .run(
                Stmt::Read,
                &query,
                cdrs_tokio::query_values!(backup_arn, bucket),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Read backup payload: {e}")))?
            .response_body()
            .map_err(|e| StorageError::Internal(format!("Parse backup payload: {e}")))?
            .into_rows()
            .unwrap_or_default();
        let mut items = Vec::with_capacity(rows.len());
        for row in rows {
            let item_data: String = row
                .get_r_by_name("item_data")
                .map_err(|e| StorageError::Internal(format!("Parse backup item: {e}")))?;
            let item: Item = serde_json::from_str(&item_data)
                .map_err(|e| StorageError::Internal(format!("Deserialize backup item: {e}")))?;
            items.push((item, item_data.len()));
        }
        Ok(items)
    }

    async fn copy_backup_into_target(
        &self,
        job: &RestoreJob,
        heartbeat: &JobHeartbeat,
    ) -> Result<(i64, i64), CopyError> {
        let key_info = TableKeyInfo {
            table_name: job.target_name.clone(),
            account_id: job.account_id.clone(),
            table_id: job.table_id.clone(),
            key_schema: job.key_schema.clone(),
            base_key_schema: job.key_schema.clone(),
            attribute_definitions: job.attribute_definitions.clone(),
            // The copy reads the target's indexes from the catalog by
            // table_id (below); the writer does not consult these routing
            // fields.
            has_lsi: false,
            global_secondary_indexes: Vec::new(),
            local_secondary_indexes: Vec::new(),
            stream_specification: None,
            vector_indexes: Vec::new(),
            creation_date_time: 0.0,
        };
        // The target's indexes, read at LOCAL_QUORUM: the restore wrote them
        // moments ago, and an index a lagging replica omits would be left
        // empty for every restored item. Every GSI is written in the item's
        // own batch, as LSIs always are: the target turns ACTIVE only after
        // its last item is written, and DynamoDB reports a restored table's
        // indexes as complete at ACTIVE.
        let mut indexes = crate::data::index::fetch_indexes_for_table(
            &job.table_id,
            &self.session,
            &self.catalog_keyspace(),
        )
        .await
        .map_err(CopyError::Failed)?;
        for index in &mut indexes {
            index.propagation_delay_ms = Some(0);
        }
        // One write timestamp for every restored row, read before the first
        // write: the lower of this host's clock (`data::version`) and the
        // Cassandra coordinator's, to the millisecond. A later write or
        // delete through the ACTIVE target takes one of those two clocks, so
        // it sorts above the restored rows whichever clock leads (#1529). A
        // legacy restore is never resumed (the reconciler marks a dead one
        // FAILED and removes its target), so no successor writes into its
        // target, and the copy needs no fresh reading per item, as the
        // store-backed restore's takeover fence does.
        let host = crate::data::version::now_micros().saturating_add(
            crate::test_hooks::restore_clock_lead_micros(&job.account_id),
        );
        let coordinator = crate::backup_catalog::coordinator_now_millis(self)
            .await
            .map_err(CopyError::Failed)?
            .saturating_mul(1_000);
        let stamp = host.min(coordinator);
        let account_keyspace = self.account_keyspace(&job.account_id);
        let read_bucket = |bucket: i64| {
            let account_keyspace = &account_keyspace;
            async move {
                if heartbeat.is_lost() {
                    return Err(CopyError::OwnershipLost);
                }
                let items = self
                    .read_backup_bucket(account_keyspace, &job.backup_arn, bucket)
                    .await
                    .map_err(CopyError::Failed)?;
                crate::test_hooks::after_legacy_restore_bucket_read(&job.backup_arn, bucket).await;
                Ok(items)
            }
        };
        // Buckets are read ahead of the writes so the copy is never waiting on
        // a payload read with nothing in flight; the write stage runs
        // RESTORE_WRITE_CONCURRENCY items at a time across bucket boundaries.
        let mut restored_count = 0_i64;
        let mut restored_size = 0_i64;
        let mut writes = futures::stream::iter(0..bucket_count(job.item_count))
            .map(read_bucket)
            .buffered(RESTORE_READ_AHEAD_BUCKETS)
            .map_ok(|items| futures::stream::iter(items.into_iter().map(Ok)))
            .try_flatten()
            .map_ok(|(item, item_len)| {
                let key_info = &key_info;
                let indexes = &indexes;
                async move {
                    // The read stage checks ownership per bucket; with the
                    // buckets read ahead and the writes in flight, items of
                    // up to three buckets would otherwise still be written
                    // into a target the sweep has claimed. After a loss,
                    // only the writes already in flight still land.
                    if heartbeat.is_lost() {
                        return Err(CopyError::OwnershipLost);
                    }
                    // A payload holds each key once: `create` writes it from
                    // one scan of the source table. So no item replaces
                    // another here, and the write has no old index rows to
                    // remove.
                    self.put_restored_item_at(key_info, indexes, &item, stamp)
                        .await
                        .map_err(CopyError::Failed)?;
                    Ok::<usize, CopyError>(item_len)
                }
            })
            .try_buffer_unordered(RESTORE_WRITE_CONCURRENCY);
        while let Some(result) = writes.next().await {
            let item_len = result?;
            #[allow(clippy::cast_possible_wrap)]
            let item_len = item_len as i64;
            restored_size = restored_size.saturating_add(item_len);
            restored_count += 1;
        }
        if restored_count != job.item_count {
            return Err(CopyError::Failed(StorageError::Internal(format!(
                "Backup item count mismatch: expected {}, restored {restored_count}",
                job.item_count
            ))));
        }
        Ok((restored_count, job.backup_size_bytes.max(restored_size)))
    }

    /// The detached restore task: copy, then activate or remove. `heartbeat`
    /// was started when the target row was inserted; it is dropped (which
    /// aborts it) when the copy ends, and on every other exit from this
    /// function, a panic or cancellation included.
    async fn run_restore_copy(self, job: RestoreJob, heartbeat: JobHeartbeat) {
        crate::test_hooks::before_legacy_restore_copy(&job.backup_arn).await;
        let outcome = self.copy_backup_into_target(&job, &heartbeat).await;
        drop(heartbeat);
        match outcome {
            Ok((count, size)) => match self.activate_restore_target(&job, count, size).await {
                Ok(true) => {
                    tracing::info!(
                        "Restored table {} from {} ({count} items); ACTIVE",
                        job.target_name,
                        job.backup_arn
                    );
                    if let Err(error) = self
                        .unregister_restore(&job.account_id, &job.backup_arn, &job.table_id)
                        .await
                    {
                        // Stale now; DeleteBackup clears it.
                        tracing::warn!(
                            "Restore of table {}: could not clear its registration on {}: {error}",
                            job.target_name,
                            job.backup_arn
                        );
                    }
                }
                Ok(false) => tracing::warn!(
                    "Restore of table {} from {}: target claimed by another owner before \
                     activation; not activating",
                    job.target_name,
                    job.backup_arn
                ),
                Err(error) => {
                    tracing::error!(
                        "Restore of table {} from {}: activation failed: {error}",
                        job.target_name,
                        job.backup_arn
                    );
                    self.abandon_restore_target(&job, &error.to_string()).await;
                }
            },
            Err(CopyError::OwnershipLost) => tracing::warn!(
                "Restore of table {} from {}: stopped; the claim on the target was lost or \
                 could not be confirmed (see JobHeartbeat), and its owner removes it",
                job.target_name,
                job.backup_arn
            ),
            Err(CopyError::Failed(error)) => {
                tracing::error!(
                    "Restore of table {} from {} failed: {error}",
                    job.target_name,
                    job.backup_arn
                );
                self.abandon_restore_target(&job, &error.to_string()).await;
            }
        }
    }

    /// Move a CREATING in-catalog row whose heartbeat was observed stale to
    /// DELETING under a fresh `owner_generation`, conditioned on the status
    /// and the heartbeat observed (a `null` heartbeat for a row from before
    /// migration 6). The fresh generation fences the dead create's generation out:
    /// a late heartbeat or publish of that create no longer applies. `heartbeat_at`
    /// is left as it was, so the row stays stale for the pass that finishes
    /// it. `false` when the row moved in between: its create beat, published,
    /// or removed it.
    async fn fence_abandoned_create(
        &self,
        account_id: &str,
        backup_arn: &str,
        observed_heartbeat: Option<i64>,
    ) -> Result<bool, StorageError> {
        let catalog = self.catalog_keyspace();
        let generation = crate::backup_catalog::generation_column(new_generation());
        let result = if let Some(heartbeat) = observed_heartbeat {
            let query = format!(
                "UPDATE {catalog}.backups_by_arn SET backup_status = 'DELETING', \
                 owner_generation = ? \
                 WHERE account_id = ? AND backup_arn = ? \
                 IF backup_status = 'CREATING' AND heartbeat_at = ?"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(generation, account_id, backup_arn, heartbeat),
            )
            .await?
        } else {
            let query = format!(
                "UPDATE {catalog}.backups_by_arn SET backup_status = 'DELETING', \
                 owner_generation = ? \
                 WHERE account_id = ? AND backup_arn = ? \
                 IF backup_status = 'CREATING' AND heartbeat_at = null"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(generation, account_id, backup_arn),
            )
            .await?
        };
        crate::cassandra_util::lwt_applied(&result)
    }

    /// Create the CREATING restore target described by `request.input` and
    /// register the restore on its source backup. Returns the target's
    /// description and the job the copy runs.
    ///
    /// Guarantee (Cassandra has no transaction spanning the target's `tables`
    /// row and the backup's `backups_by_arn` row, so this is two
    /// lightweight transactions, not one atomic step): the target row is
    /// inserted first with `IF NOT EXISTS` (reserving the name, already
    /// carrying the restore columns), then the restore is added to the
    /// backup's `active_restores` with `IF backup_status = 'AVAILABLE'`.
    /// DeleteBackup claims the backup with `IF backup_status = 'AVAILABLE'
    /// AND active_restores = null` on the same partition, so Paxos orders the
    /// two: either the registration lands first and DeleteBackup returns
    /// BackupInUse, or DeleteBackup lands first and the registration fails,
    /// the target is removed, and the restore returns "Backup not found". No
    /// copy starts from a backup DeleteBackup has claimed. What is not
    /// atomic: between the two steps a concurrent DescribeTable can see a
    /// CREATING target of a restore that then fails, and a process exit
    /// between them leaves a target that the reconciler removes once its
    /// heartbeat (refreshed from the insert until the process exited) is
    /// older than the stale window.
    async fn register_restore_target(
        &self,
        account_id: &str,
        request: RestoreRequest,
    ) -> Result<(TableDescription, RestoreJob, JobHeartbeat), StorageError> {
        let RestoreRequest {
            backup_arn,
            source_table_arn,
            restore_date_time,
            input,
        } = request;
        // Early, unfenced checks so a taken name or a missing or in-use
        // backup does not create and then remove a target. The name is
        // checked first, so a restore of a backup into its own CREATING
        // target's name is refused as the name (TableBeingRestored, the
        // service's TableInUseException) and not as the backup, as on the
        // other backends; the fenced re-checks are the IF NOT EXISTS insert
        // and the registration below. The backup check also clears
        // registrations whose target is no longer being restored (a stale
        // entry a crashed restore left), before this restore has created
        // anything.
        if let Some(source_backup_arn) = self
            .creating_restore_target_under_name(account_id, &input.table_name)
            .await?
        {
            return Err(StorageError::TableBeingRestored {
                table_name: input.table_name.clone(),
                backup_arn: source_backup_arn,
            });
        }
        let backup = self.load_available_backup(account_id, &backup_arn).await?;
        self.ensure_backup_not_restoring(&backup).await?;

        let target_name = input.table_name.clone();
        let key_schema = input.key_schema.clone();
        let attribute_definitions = input.attribute_definitions.clone();
        #[allow(clippy::cast_possible_truncation)]
        let restore_date_time_ms = (restore_date_time * 1_000.0).round() as i64;
        // The claim is the row itself: a fresh generation, written by the
        // IF NOT EXISTS insert, fences every later write of this copy.
        let generation = new_generation();
        let columns = RestoreTargetColumns {
            table_id: uuid::Uuid::new_v4().to_string(),
            source_backup_arn: backup_arn.clone(),
            source_table_arn,
            restore_date_time_ms,
            owner_generation: generation,
            kind: extenddb_storage::backup_catalog::RestoreKind::Legacy,
            store: None,
            spool_host: None,
        };
        let table_id = columns.table_id.clone();

        // Step 1: the target row (IF NOT EXISTS reserves the name), its
        // indexes, and its data tables, exactly as `input` describes. The
        // heartbeat starts at the row insert; on an error it has already
        // been dropped (and so stopped) when this match sees it.
        let (description, heartbeat) = match self
            .create_table_for_restore_impl(account_id, input, &columns)
            .await
        {
            Ok(created) => created,
            Err(StorageError::TableAlreadyExists(name)) => {
                return Err(StorageError::TableAlreadyExists(name));
            }
            Err(error) => {
                // Part of the target may exist under our table_id.
                if let Err(cleanup) = self
                    .drop_restore_target(account_id, &target_name, &table_id, &backup_arn)
                    .await
                {
                    tracing::warn!(
                        "Restore of table {target_name}: removing the partly created \
                         target failed ({cleanup}); the reconciler removes it"
                    );
                }
                return Err(error);
            }
        };

        // Step 2: register on the backup, fenced on AVAILABLE and on no other
        // registration. See the module docs for what this does and does not
        // guarantee. A refusal caused only by stale registrations is retried
        // once they are cleared, a bounded number of times.
        crate::test_hooks::before_legacy_restore_registration(&backup_arn).await;
        let mut registered = Ok(false);
        for _ in 0..REGISTRATION_ATTEMPTS {
            registered = self
                .register_restore(account_id, &backup_arn, &table_id, &target_name, true)
                .await;
            match registered {
                Ok(true) => break,
                Ok(false) => {
                    if let Err(refusal) = self.registration_refusal(account_id, &backup_arn).await {
                        registered = Err(refusal);
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        if !matches!(registered, Ok(true)) {
            drop(heartbeat);
            if let Err(cleanup) = self
                .drop_restore_target(account_id, &target_name, &table_id, &backup_arn)
                .await
            {
                tracing::warn!(
                    "Restore of table {target_name}: removing the unregistered target \
                     failed ({cleanup}); the reconciler removes it"
                );
            }
            return Err(registration_exhausted(registered, &backup_arn));
        }

        // The copy the caller's detached task runs next, with owned clones.
        let job = RestoreJob {
            account_id: account_id.to_owned(),
            target_name,
            table_id,
            backup_arn,
            item_count: backup.item_count,
            backup_size_bytes: backup.backup_size_bytes,
            key_schema,
            attribute_definitions,
            generation,
        };
        Ok((description, job, heartbeat))
    }

    /// Claim the target a registration created for its own removal: CREATING
    /// to DELETING and the record FAILED with `reason`, one lightweight
    /// transaction conditioned on the table id, on CREATING, on the
    /// registrant's generation and on RUNNING (the write
    /// [`Self::abandon_restore_target`] makes). `false` when the record is no
    /// longer this registration's: the registration ran no heartbeat during
    /// the target's DDL, a reconciler whose stale window the DDL outlasted
    /// took the record over, and the target is the successor's to load, so
    /// the registrant removes nothing. The state a crash between the claim
    /// and the drop leaves (DELETING with its registration and a FAILED
    /// record) is the one `remove_restore_target` and the FAILED-target duty
    /// resume from.
    async fn claim_registered_target_for_removal(
        &self,
        account_id: &str,
        target_name: &str,
        table_id: &str,
        generation: u64,
        reason: &str,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "UPDATE {}.tables SET table_status = 'DELETING', restore_status = 'FAILED', \
             restore_failure_reason = ?, restore_completed_at = toTimestamp(now()) \
             WHERE account_id = ? AND table_name = ? \
             IF table_id = ? AND table_status = 'CREATING' AND restore_owner_generation = ? \
             AND restore_status = 'RUNNING'",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                reason,
                account_id,
                target_name,
                table_id,
                crate::backup_catalog::generation_column(generation)
            ),
        )
        .await?;
        crate::cassandra_util::lwt_applied(&result)
    }

    /// The error of a registration whose record another generation took over
    /// while its target's DDL ran: the target is left to the record's owner.
    fn registration_claim_lost(target_name: &str, backup_arn: &str) -> StorageError {
        StorageError::Internal(format!(
            "restore of table {target_name} from {backup_arn}: the registration lost its \
             record to a takeover during the target's creation (the record is not RUNNING \
             under the registration's generation); the target is left to the record's owner, \
             which finishes the restore"
        ))
    }

    /// Register a store-backed (manifest) restore target and return the
    /// CREATING description and the claim's generation. The manifest analogue
    /// of [`Self::register_restore_target`]: it reads the catalog-index backup
    /// row (`store_kind` set) rather than the in-catalog one, writes the job
    /// record with `restore_kind = 'manifest'` and the store columns, and
    /// starts no self-managed heartbeat (the engine heartbeats through the
    /// claim). The ordering against DeleteBackup is the same `active_restores`
    /// lightweight transaction on the backup's partition, which
    /// [`crate::backup_catalog`]'s `start_backup_delete` conflicts with. Two
    /// concurrent registrations of one backup are ordered by that transaction
    /// too: the in-use pre-read (`ensure_backup_not_restoring`) is not atomic
    /// with it, so both may pass the pre-read and create their targets, but
    /// its `active_restores = null` condition admits one; the other finds the
    /// registered target in its re-read, is `BackupInUse` naming it, and
    /// removes its own target, so one target is left. With no heartbeat
    /// during the DDL, a registration whose DDL outlasts the stale window can
    /// lose its record to a reconciler's takeover; its removal of the target
    /// on a refusal is therefore conditioned on its own generation
    /// ([`Self::claim_registered_target_for_removal`]) and removes nothing
    /// then, answering the lost claim instead of the refusal.
    pub(crate) async fn register_manifest_restore_target(
        &self,
        account_id: &str,
        input: CreateTableInput,
        registration: &RestoreRegistrationRow,
    ) -> Result<(TableDescription, u64), StorageError> {
        let backup_arn = registration.backup.backup_arn.clone();
        // The name is checked first (unfenced), so a restore into a CREATING
        // restore target's name is refused as the name (TableBeingRestored),
        // not as the backup, as on the other backends and the legacy path.
        if let Some(source_backup_arn) = self
            .creating_restore_target_under_name(account_id, &input.table_name)
            .await?
        {
            return Err(StorageError::TableBeingRestored {
                table_name: input.table_name.clone(),
                backup_arn: source_backup_arn,
            });
        }
        let backup = self
            .load_available_index_backup(account_id, &backup_arn)
            .await?;
        self.ensure_backup_not_restoring(&backup).await?;

        let target_name = input.table_name.clone();
        // The claim is the row itself: a fresh generation, written by the
        // IF NOT EXISTS insert, fences every later write of this restore.
        let generation = new_generation();
        #[allow(clippy::cast_possible_truncation)]
        let restore_date_time_ms = (registration.restore_date_time * 1_000.0).round() as i64;
        let columns = RestoreTargetColumns {
            table_id: uuid::Uuid::new_v4().to_string(),
            source_backup_arn: backup_arn.clone(),
            source_table_arn: registration.source_table_arn.clone(),
            restore_date_time_ms,
            owner_generation: generation,
            kind: extenddb_storage::backup_catalog::RestoreKind::Manifest,
            store: Some(registration.store.clone()),
            spool_host: registration.spool_host.clone(),
        };
        let table_id = columns.table_id.clone();

        // Step 1: the target row (IF NOT EXISTS reserves the name), its
        // indexes and its data tables, exactly as `input` describes.
        let description = match self
            .create_table_for_restore_manifest(account_id, input, &columns)
            .await
        {
            Ok(description) => description,
            Err(StorageError::TableAlreadyExists(name)) => {
                return Err(StorageError::TableAlreadyExists(name));
            }
            Err(error) => {
                if let Err(cleanup) = self
                    .drop_restore_target(account_id, &target_name, &table_id, &backup_arn)
                    .await
                {
                    tracing::warn!(
                        "Restore of table {target_name}: removing the partly created \
                         target failed ({cleanup}); the reconciler removes it"
                    );
                }
                return Err(error);
            }
        };

        // Step 2: register on the backup, fenced on AVAILABLE and on no other
        // registration. A refusal caused only by stale registrations is
        // retried once they are cleared, a bounded number of times. A test
        // may hold here, between the target's creation and the fence, to
        // move the backup to DELETING.
        crate::test_hooks::before_restore_registration(&backup_arn).await;
        let mut registered = Ok(false);
        for _ in 0..REGISTRATION_ATTEMPTS {
            registered = self
                .register_restore(account_id, &backup_arn, &table_id, &target_name, false)
                .await;
            match registered {
                Ok(true) => break,
                Ok(false) => {
                    if let Err(refusal) = self
                        .registration_refusal_index(account_id, &backup_arn)
                        .await
                    {
                        registered = Err(refusal);
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        if !matches!(registered, Ok(true)) {
            // The removal is fenced on this registration's generation: a
            // record a reconciler took over during the DDL is the
            // successor's, and so is the target.
            let refusal = registration_exhausted(registered, &backup_arn);
            let owned = match self
                .claim_registered_target_for_removal(
                    account_id,
                    &target_name,
                    &table_id,
                    generation,
                    &format!("the registration was refused: {refusal}"),
                )
                .await
            {
                Ok(owned) => owned,
                Err(error) => {
                    tracing::warn!(
                        "Restore of table {target_name}: claiming the unregistered target \
                         for removal failed ({error}); the reconciler removes it"
                    );
                    return Err(refusal);
                }
            };
            if !owned {
                tracing::warn!(
                    "Restore of table {target_name} from {backup_arn}: the registration's \
                     record was taken over during the target's creation; the target is left \
                     to its new owner"
                );
                return Err(Self::registration_claim_lost(&target_name, &backup_arn));
            }
            if let Err(cleanup) = self
                .drop_restore_target(account_id, &target_name, &table_id, &backup_arn)
                .await
            {
                tracing::warn!(
                    "Restore of table {target_name}: removing the unregistered target \
                     failed ({cleanup}); the reconciler removes it"
                );
            }
            return Err(refusal);
        }

        Ok((description, generation))
    }
}

impl CassandraEngine {
    /// The in-catalog rows (`store_kind` null) of every account whose status
    /// `keep` keeps, by creation time and then ARN: a range read of
    /// `backups_by_arn` at quorum in pages of [`LEGACY_KEYS_PAGE`] rows (the
    /// table keeps the converted rows and every other backup's row too, so
    /// one response of the whole table could pass the coordinator's range
    /// timeout), each page's kept keys collected and the rest dropped
    /// before the next page is read, sorted here. A row whose columns do
    /// not decode is an error; a row with no `created_at` sorts first.
    async fn legacy_keys(
        &self,
        keep: impl Fn(&str) -> bool,
    ) -> Result<Vec<LegacyBackupKey>, StorageError> {
        use cdrs_tokio::frame::message_result::RowsMetadataFlags;
        const WHAT: &str = "in-catalog backups";
        let scan = format!(
            "SELECT account_id, backup_arn, backup_status, store_kind, created_at \
             FROM {}.backups_by_arn",
            self.catalog_keyspace()
        );
        let page_size = crate::test_hooks::legacy_keys_page_size().unwrap_or(LEGACY_KEYS_PAGE);
        let decode = |column: &str, e: cdrs_tokio::error::Error| {
            StorageError::Internal(format!("{WHAT}: column {column} does not decode: {e}"))
        };
        let mut keys = Vec::new();
        let mut paging_state = None;
        loop {
            let failed =
                |e: cdrs_tokio::error::Error| StorageError::Internal(format!("{WHAT}: {e}"));
            let body = self
                .session
                .run_paged(
                    Stmt::Read,
                    &scan,
                    cdrs_tokio::query_values!(),
                    page_size,
                    paging_state.take(),
                )
                .await
                .map_err(failed)?
                .response_body()
                .map_err(failed)?;
            paging_state = body
                .as_rows_metadata()
                .filter(|metadata| metadata.flags.contains(RowsMetadataFlags::HAS_MORE_PAGES))
                .and_then(|metadata| metadata.paging_state.clone());
            for row in body.into_rows().unwrap_or_default() {
                let store_kind: Option<String> = row
                    .get_by_name("store_kind")
                    .map_err(|e| decode("store_kind", e))?;
                let status: String =
                    crate::cassandra_util::get_column(&row, "backup_status", WHAT)?;
                if store_kind.is_some() || !keep(&status) {
                    continue;
                }
                let created_at: i64 = row
                    .get_by_name("created_at")
                    .map_err(|e| decode("created_at", e))?
                    .unwrap_or(0);
                keys.push((
                    created_at,
                    LegacyBackupKey {
                        account_id: crate::cassandra_util::get_column(&row, "account_id", WHAT)?,
                        backup_arn: crate::cassandra_util::get_column(&row, "backup_arn", WHAT)?,
                        status: BackupStatus::parse(&status)?,
                    },
                ));
            }
            if paging_state.is_none() {
                break;
            }
        }
        keys.sort_by(|(a_at, a), (b_at, b)| {
            a_at.cmp(b_at).then_with(|| a.backup_arn.cmp(&b.backup_arn))
        });
        Ok(keys.into_iter().map(|(_, key)| key).collect())
    }
}

impl LegacyBackupReader for CassandraEngine {
    /// The in-catalog create: a CREATING `backups_by_arn` row owned by a
    /// fresh generation and heartbeated while the items copy, the list rows,
    /// then the AVAILABLE flip conditioned on the generation. The permit is
    /// held until this future completes, which is when the copy ends.
    fn create(
        &self,
        account_id: &str,
        table_name: &str,
        backup_name: &str,
        permit: JobPermit,
    ) -> BoxFuture<'_, Result<BackupDetails, StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        let backup_name = backup_name.to_owned();
        Box::pin(async move {
            let _permit = permit;
            Self::validate_account_id(&account_id)?;

            // fetch_table_key_info enforces the DynamoDB requirement that only
            // ACTIVE tables can be backed up.
            let key_info = self.fetch_table_key_info(&account_id, &table_name).await?;
            let table = self
                .build_table_description(&account_id, &table_name)
                .await?;
            let definition = self
                .backup_definition_for_table(&account_id, &table_name, &table)
                .await?;
            let definition_json = definition.to_json()?.to_string();
            // One instant for the ARN, BackupCreationDateTime, and the stored
            // creation time, so the ListBackups cursor can place the ARN.
            let id = extenddb_storage::util::new_backup_id();
            let backup_arn =
                extenddb_storage::util::backup_arn(&self.region, &account_id, &table_name, &id);
            let created_at = extenddb_storage::util::backup_id_epoch_millis(&id)
                .and_then(|ms| i64::try_from(ms).ok())
                .ok_or_else(|| StorageError::Internal(format!("Backup id {id} has no time")))?;
            #[allow(clippy::cast_possible_truncation)]
            let table_created_at = (table.creation_date_time.unwrap_or(0.0) * 1_000.0) as i64;
            let billing_mode = definition.billing_mode.as_str();
            let key_schema = serde_json::to_string(&table.key_schema)
                .map_err(|e| StorageError::Internal(format!("Serialize key schema: {e}")))?;
            let attribute_definitions = serde_json::to_string(&table.attribute_definitions)
                .map_err(|e| StorageError::Internal(format!("Serialize attributes: {e}")))?;
            let provisioned = ProvisionedThroughput {
                read_capacity_units: table.provisioned_throughput.read_capacity_units,
                write_capacity_units: table.provisioned_throughput.write_capacity_units,
            };
            let provisioned_throughput = serde_json::to_string(&provisioned)
                .map_err(|e| StorageError::Internal(format!("Serialize throughput: {e}")))?;
            let stream_specification = table
                .stream_specification
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| StorageError::Internal(format!("Serialize stream: {e}")))?;

            // The row is the claim: inserted CREATING under a fresh
            // generation with a heartbeat on the coordinator's clock, and
            // refreshed every JOB_HEARTBEAT_INTERVAL while the items copy.
            let generation = new_generation();
            let catalog = self.catalog_keyspace();
            let insert_metadata = format!(
                "INSERT INTO {catalog}.backups_by_arn (backup_arn, account_id, backup_name, table_id, table_name, table_arn, backup_status, backup_type, backup_size_bytes, item_count, key_schema, attribute_definitions, billing_mode, provisioned_throughput, stream_specification, table_created_at, created_at, definition, owner_generation, heartbeat_at) VALUES (?, ?, ?, ?, ?, ?, 'CREATING', 'USER', ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, toTimestamp(now())) IF NOT EXISTS"
            );
            let inserted = crate::cassandra_util::query_lwt(
                &self.session,
                &insert_metadata,
                cdrs_tokio::query_values!(
                    backup_arn.as_str(),
                    account_id.as_str(),
                    backup_name.as_str(),
                    table.table_id.as_str(),
                    table_name.as_str(),
                    table.table_arn.as_str(),
                    table.table_size_bytes,
                    key_schema.as_str(),
                    attribute_definitions.as_str(),
                    billing_mode,
                    provisioned_throughput.as_str(),
                    stream_specification.as_deref(),
                    table_created_at,
                    created_at,
                    definition_json.as_str(),
                    crate::backup_catalog::generation_column(generation)
                ),
            )
            .await
            .map_err(|e| StorageError::Internal(format!("Create backup metadata: {e}")))?;
            if !crate::cassandra_util::lwt_applied(&inserted)? {
                return Err(StorageError::AlreadyExists(format!(
                    "backup {backup_arn} already has a row"
                )));
            }
            let heartbeat = {
                let engine = self.clone();
                let (account, arn) = (account_id.clone(), backup_arn.clone());
                JobHeartbeat::spawn(&account_id, format!("Backup {backup_arn}"), move || {
                    let engine = engine.clone();
                    let (account, arn) = (account.clone(), arn.clone());
                    async move {
                        crate::backup_catalog::heartbeat_backup_row(
                            &engine, &account, &arn, generation,
                        )
                        .await
                    }
                })
            };
            // The row's generation-fenced removal, for a copy that fails
            // while this process still owns the row.
            let delete_metadata = format!(
                "DELETE FROM {catalog}.backups_by_arn WHERE account_id = ? AND backup_arn = ? \
                 IF owner_generation = ? AND backup_status = 'CREATING'"
            );

            let account_keyspace = self.account_keyspace(&account_id);
            let insert_item = format!(
                "INSERT INTO {account_keyspace}.backup_items (backup_arn, bucket, item_index, item_data) VALUES (?, ?, ?, ?)"
            );
            let mut item_count = 0_i64;
            let mut payload_size = 0_i64;
            let mut start_key = None;

            let snapshot_result: Result<(), CopyError> = async {
                loop {
                    let (items, next_key) = self
                        .scan_impl(
                            &key_info,
                            Some(BACKUP_SCAN_PAGE_SIZE),
                            start_key.as_ref(),
                            None,
                            None,
                            None,
                        )
                        .await
                        .map_err(CopyError::Failed)?;
                    for item in items {
                        let item_data = serde_json::to_string(&item).map_err(|e| {
                            CopyError::Failed(StorageError::Internal(format!(
                                "Serialize backup item: {e}"
                            )))
                        })?;
                        let bucket = item_count / BACKUP_ITEMS_PER_BUCKET;
                        // A bucket, not a page, is the unit of work between
                        // two polls: a copy that lost its row writes at most
                        // one bucket after the loss, into a payload whose
                        // owner is deleting bucket by bucket.
                        if item_count % BACKUP_ITEMS_PER_BUCKET == 0 && heartbeat.is_lost() {
                            return Err(CopyError::OwnershipLost);
                        }
                        #[allow(clippy::cast_possible_truncation)]
                        let bucket_i32 = bucket as i32;
                        self.session
                            .run(
                                Stmt::Write,
                                &insert_item,
                                cdrs_tokio::query_values!(
                                    backup_arn.as_str(),
                                    bucket_i32,
                                    item_count,
                                    item_data.as_str()
                                ),
                            )
                            .await
                            .map_err(|e| {
                                CopyError::Failed(StorageError::Internal(format!(
                                    "Write backup item: {e}"
                                )))
                            })?;
                        item_count += 1;
                        #[allow(clippy::cast_possible_wrap)]
                        let item_len = item_data.len() as i64;
                        payload_size = payload_size.saturating_add(item_len);
                    }
                    match next_key {
                        Some(key) => start_key = Some(key),
                        None => break,
                    }
                }
                Ok(())
            }
            .await;

            match snapshot_result {
                Ok(()) => {}
                Err(CopyError::OwnershipLost) => {
                    // The row is no longer this copy's to touch (see
                    // `claim_lost`); whoever owns it removes it and the
                    // payload.
                    drop(heartbeat);
                    return Err(claim_lost(&backup_arn));
                }
                Err(CopyError::Failed(error)) => {
                    drop(heartbeat);
                    let _ = self
                        .cleanup_backup_payload(&account_id, &backup_arn, item_count)
                        .await;
                    let _ = crate::cassandra_util::query_lwt(
                        &self.session,
                        &delete_metadata,
                        cdrs_tokio::query_values!(
                            account_id.as_str(),
                            backup_arn.as_str(),
                            crate::backup_catalog::generation_column(generation)
                        ),
                    )
                    .await;
                    return Err(error);
                }
            }

            let backup_size_bytes = table.table_size_bytes.max(payload_size);
            let insert_by_account = format!(
                "INSERT INTO {catalog}.backups_by_account (account_id, created_at, backup_arn, backup_name, table_id, table_name, table_arn, backup_size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            );
            let insert_by_table = format!(
                "INSERT INTO {catalog}.backups_by_table (account_id, table_name, created_at, backup_arn, backup_name, table_id, table_arn, backup_size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            );
            // The AVAILABLE flip is conditioned on the generation, so it is a
            // lightweight transaction and cannot share a batch with the list
            // rows (another partition). The list rows go first: a process
            // that dies between the two leaves list rows naming a CREATING
            // row, which `list` hides and the reconciler removes with the row
            // once its heartbeat is stale, rather than an AVAILABLE backup no
            // listing ever shows.
            let list_rows: Result<(), StorageError> = async {
                let batch = crate::cassandra_util::batch()
                    .add_query(
                        insert_by_account,
                        cdrs_tokio::query_values!(
                            account_id.as_str(),
                            created_at,
                            backup_arn.as_str(),
                            backup_name.as_str(),
                            table.table_id.as_str(),
                            table_name.as_str(),
                            table.table_arn.as_str(),
                            backup_size_bytes
                        ),
                    )
                    .add_query(
                        insert_by_table,
                        cdrs_tokio::query_values!(
                            account_id.as_str(),
                            table_name.as_str(),
                            created_at,
                            backup_arn.as_str(),
                            backup_name.as_str(),
                            table.table_id.as_str(),
                            table.table_arn.as_str(),
                            backup_size_bytes
                        ),
                    );
                self.session
                    .run_batch(
                        batch
                            .build()
                            .map_err(|e| StorageError::Internal(e.to_string()))?,
                    )
                    .await
                    .map_err(|e| StorageError::Internal(format!("Publish backup batch: {e}")))?;
                Ok(())
            }
            .await;
            let publish_result: Result<(), CopyError> = async {
                list_rows.map_err(CopyError::Failed)?;
                let publish = format!(
                    "UPDATE {catalog}.backups_by_arn SET backup_status = 'AVAILABLE', \
                     backup_size_bytes = ?, item_count = ? WHERE account_id = ? AND backup_arn = ? \
                     IF owner_generation = ? AND backup_status = 'CREATING'"
                );
                let published = crate::cassandra_util::query_lwt(
                    &self.session,
                    &publish,
                    cdrs_tokio::query_values!(
                        backup_size_bytes,
                        item_count,
                        account_id.as_str(),
                        backup_arn.as_str(),
                        crate::backup_catalog::generation_column(generation)
                    ),
                )
                .await
                .and_then(|result| crate::cassandra_util::lwt_applied(&result))
                .map_err(|e| {
                    CopyError::Failed(StorageError::Internal(format!("Publish backup: {e}")))
                })?;
                if published {
                    Ok(())
                } else {
                    Err(CopyError::OwnershipLost)
                }
            }
            .await;
            drop(heartbeat);

            match publish_result {
                Ok(()) => {}
                Err(CopyError::OwnershipLost) => return Err(claim_lost(&backup_arn)),
                Err(CopyError::Failed(error)) => {
                    if let Ok(backup) = self.load_backup(&account_id, &backup_arn).await {
                        let _ = self.remove_backup_index_rows(&backup).await;
                    }
                    let _ = self
                        .cleanup_backup_payload(&account_id, &backup_arn, item_count)
                        .await;
                    let _ = crate::cassandra_util::query_lwt(
                        &self.session,
                        &delete_metadata,
                        cdrs_tokio::query_values!(
                            account_id.as_str(),
                            backup_arn.as_str(),
                            crate::backup_catalog::generation_column(generation)
                        ),
                    )
                    .await;
                    return Err(error);
                }
            }

            Ok(BackupDetails {
                backup_arn,
                backup_name,
                backup_status: "AVAILABLE".to_owned(),
                backup_type: "USER".to_owned(),
                backup_size_bytes,
                backup_creation_date_time: crate::cassandra_util::millis_to_seconds_f64(created_at),
            })
        })
    }

    fn describe(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupDescription, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            self.load_available_backup(&account_id, &backup_arn)
                .await?
                .description()
        })
    }

    fn list(
        &self,
        account_id: &str,
        table_name: Option<&str>,
    ) -> BoxFuture<'_, Result<Vec<BackupSummary>, StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.map(ToOwned::to_owned);
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let catalog = self.catalog_keyspace();
            let result = if let Some(table_name) = table_name.as_deref() {
                let query = format!(
                    "SELECT backup_arn FROM {catalog}.backups_by_table WHERE account_id = ? AND table_name = ?"
                );
                self.session
                    .run(
                        Stmt::Read,
                        &query,
                        cdrs_tokio::query_values!(account_id.as_str(), table_name),
                    )
                    .await
            } else {
                let query = format!(
                    "SELECT backup_arn FROM {catalog}.backups_by_account WHERE account_id = ?"
                );
                self.session
                    .run(
                        Stmt::Read,
                        &query,
                        cdrs_tokio::query_values!(account_id.as_str()),
                    )
                    .await
            };
            let rows = result
                .map_err(|e| StorageError::Internal(format!("List backups: {e}")))?
                .response_body()
                .map_err(|e| StorageError::Internal(format!("Parse backup list: {e}")))?
                .into_rows()
                .unwrap_or_default();

            let mut summaries = Vec::with_capacity(rows.len());
            for row in rows {
                let backup_arn: String = row
                    .get_r_by_name("backup_arn")
                    .map_err(|e| StorageError::Internal(format!("Parse backup_arn: {e}")))?;
                match self.load_available_backup(&account_id, &backup_arn).await {
                    Ok(backup) => summaries.push(backup.summary()),
                    Err(StorageError::Validation(_)) => {
                        // A stale denormalized row from an interrupted create or
                        // delete must never advertise an unavailable backup.
                    }
                    Err(error) => return Err(error),
                }
            }
            Ok(summaries)
        })
    }

    fn delete(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupDescription, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            /// Claim attempts when a restore registers or unregisters between
            /// the registration check and the DELETING claim.
            const CLAIM_ATTEMPTS: usize = 3;

            let mut backup = self.load_backup(&account_id, &backup_arn).await?;
            if backup.backup_status != "AVAILABLE" && backup.backup_status != "DELETING" {
                return Err(backup_not_found(&backup_arn));
            }
            let original_description = backup.description()?;
            // The claim is conditioned on the registration map being empty, on
            // the same partition the restore registers on (see the module
            // docs), so a registered restore keeps the backup AVAILABLE. The
            // heartbeat is stamped with it, so a deletion this process does
            // not finish is one `abandoned_creating_backups` reports once the
            // stamp is stale, and a running one is left alone.
            let mark_deleting = format!(
                "UPDATE {}.backups_by_arn SET backup_status = 'DELETING', \
                 heartbeat_at = toTimestamp(now()) \
                 WHERE account_id = ? AND backup_arn = ? \
                 IF backup_status = 'AVAILABLE' AND active_restores = null AND store_kind = null",
                self.catalog_keyspace()
            );
            let mut attempt = 0;
            // Whether this DeleteBackup moved the row to DELETING: only that
            // one answers DELETED. One that finds the row DELETING (another
            // DeleteBackup's, running or stopped) finishes the cleanup,
            // which is idempotent, and answers not found, as on PostgreSQL
            // and SQLite, whatever the timing.
            let mut claimed = false;
            while backup.backup_status == "AVAILABLE" {
                self.ensure_backup_not_restoring(&backup).await?;
                crate::test_hooks::before_delete_claim(&backup_arn).await;
                let result = crate::cassandra_util::query_lwt(
                    &self.session,
                    &mark_deleting,
                    cdrs_tokio::query_values!(account_id.as_str(), backup_arn.as_str()),
                )
                .await
                .map_err(|e| StorageError::Internal(format!("Mark backup deleting: {e}")))?;
                if crate::cassandra_util::lwt_applied(&result)? {
                    claimed = true;
                    break;
                }
                attempt += 1;
                backup = self.load_backup(&account_id, &backup_arn).await?;
                match backup.backup_status.as_str() {
                    "AVAILABLE" if attempt < CLAIM_ATTEMPTS => {}
                    "AVAILABLE" => {
                        let target = backup
                            .active_restores
                            .values()
                            .next()
                            .cloned()
                            .unwrap_or_default();
                        return Err(backup_in_use(&target, &backup_arn));
                    }
                    // A concurrent DeleteBackup claimed it; finishing the
                    // cleanup is idempotent.
                    "DELETING" => {}
                    _ => return Err(backup_not_found(&backup_arn)),
                }
            }

            self.finish_delete(&backup).await?;

            if !claimed {
                return Err(backup_not_found(&backup_arn));
            }
            Ok(BackupDescription {
                backup_details: BackupDetails {
                    backup_status: "DELETED".to_owned(),
                    ..original_description.backup_details
                },
                source_table_details: original_description.source_table_details,
                source_table_feature_details: None,
            })
        })
    }

    fn restore_source(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<BackupRestoreSource, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let backup = self.load_available_backup(&account_id, &backup_arn).await?;
            restore_source_of(&backup)
        })
    }

    fn restore(
        &self,
        account_id: &str,
        request: RestoreRequest,
        permit: JobPermit,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        let account_id = account_id.to_owned();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            // Registration and copy both run in one detached task that owns a
            // clone of the engine, the request and the job permit (released
            // when the task ends, which is when the copy ends). The request
            // future only waits for the registration outcome, so dropping it
            // (a client timeout) at any await point after the first poll does
            // not stop the restore; before the first poll nothing has been
            // done. Contrast: if registration ran here and only the copy were
            // spawned, a drop between creating the target and spawning would
            // leave a CREATING target with no copy until the reconciler
            // removed it.
            let (registered_tx, registered_rx) = tokio::sync::oneshot::channel();
            let engine = self.clone();
            tokio::spawn(async move {
                let _permit = permit;
                // Inside the task, like the registration, so the first poll
                // still spawns before any await.
                match engine.register_restore_target(&account_id, request).await {
                    Ok((description, job, heartbeat)) => {
                        // The receiver is gone if the request was dropped;
                        // the copy runs regardless.
                        let _ = registered_tx.send(Ok(description));
                        engine.run_restore_copy(job, heartbeat).await;
                    }
                    Err(error) => {
                        let _ = registered_tx.send(Err(error));
                    }
                }
            });
            registered_rx.await.map_err(|_| {
                StorageError::Internal("restore task ended before registering".to_owned())
            })?
        })
    }

    /// In-catalog rows whose owner is dead, for the reconciler's
    /// `delete_fenced`: a DELETING row whose `heartbeat_at` is older than
    /// `stale_after` on the coordinator's clock, a deletion its process did
    /// not finish; and a CREATING row whose stamp is that old (or unset, a
    /// row from before the heartbeat existed), fenced to DELETING here with
    /// a lightweight transaction conditioned on the status and heartbeat
    /// observed and setting a fresh `owner_generation`, so a create that
    /// beats in between keeps its row and one that comes back later finds
    /// its claim lost at its next heartbeat. DELETING is scanned first, so a
    /// row this pass fences is reported once. The reconciler finishes the
    /// row through `delete_fenced`, which answers `Ok` for a DELETING row; a
    /// client's DeleteBackup goes through `delete`, which refuses a CREATING
    /// row and answers a DELETING one "not found" (that call did not move it
    /// there), so the client's answer for a backup still being created,
    /// fenced or not, stays "not found" while the reconciler counts its
    /// deletion.
    fn abandoned_creating_backups(
        &self,
        stale_after: Duration,
    ) -> BoxFuture<'_, Result<Vec<AbandonedLegacyBackup>, StorageError>> {
        Box::pin(async move {
            let catalog = self.catalog_keyspace();
            let now = crate::backup_catalog::coordinator_now_millis(self).await?;
            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let cutoff = now - stale_after.as_millis() as i64;
            let mut abandoned = Vec::new();
            for status in ["DELETING", "CREATING"] {
                // A filtered scan of the backup rows: in-catalog backups
                // mid-create or mid-delete are few and short-lived.
                let query = format!(
                    "SELECT account_id, backup_arn, backup_status, store_kind, owner_generation, \
                     heartbeat_at FROM {catalog}.backups_by_arn \
                     WHERE backup_status = ? ALLOW FILTERING"
                );
                let rows = crate::cassandra_util::query_rows::<StorageError>(
                    &self.session,
                    &query,
                    cdrs_tokio::query_values!(status),
                    "abandoned backups",
                )
                .await?;
                for row in rows {
                    let store_kind: Option<String> = row.get_by_name("store_kind").ok().flatten();
                    if store_kind.is_some() {
                        continue;
                    }
                    let heartbeat: Option<i64> = row.get_by_name("heartbeat_at").ok().flatten();
                    if heartbeat.is_some_and(|at| at >= cutoff) {
                        continue;
                    }
                    let account_id: String =
                        crate::cassandra_util::get_column(&row, "account_id", "abandoned backups")?;
                    let backup_arn: String =
                        crate::cassandra_util::get_column(&row, "backup_arn", "abandoned backups")?;
                    if status == "CREATING" {
                        crate::test_hooks::before_abandoned_fence(&backup_arn).await;
                        let fenced = self
                            .fence_abandoned_create(&account_id, &backup_arn, heartbeat)
                            .await?;
                        if !fenced {
                            continue;
                        }
                    }
                    abandoned.push(AbandonedLegacyBackup {
                        account_id,
                        backup_arn,
                        // Reported, fenced to DELETING; the reconciler
                        // removes it through `delete_fenced`.
                        removed: false,
                    });
                }
            }
            Ok(abandoned)
        })
    }

    /// The row must be DELETING: fenced by `abandoned_creating_backups`, or
    /// left by a DeleteBackup that stopped (the scan reports a stale
    /// DELETING row too). Its list entries and payload go and it is marked
    /// DELETED, as `delete` does after its claim; `Ok` also for a row a
    /// DeleteBackup that found it DELETING has since finished. A row in any
    /// other status (a create's, or AVAILABLE) is not this caller's: "not
    /// found", nothing changed.
    fn delete_fenced<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            Self::validate_account_id(account_id)?;
            let backup = self.load_backup(account_id, backup_arn).await?;
            match backup.backup_status.as_str() {
                "DELETING" => self.finish_delete(&backup).await,
                "DELETED" => Ok(()),
                _ => Err(backup_not_found(backup_arn)),
            }
        })
    }

    /// A range read of `backups_by_arn` at quorum (no index serves every
    /// account; the restore-registration sweep reads the table the same
    /// way), keeping the in-catalog rows (`store_kind` null) that are not
    /// DELETED.
    fn list_all(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        Box::pin(self.legacy_keys(|status| status != "DELETED"))
    }

    /// A converted row is an index row (`store_kind` set), so every DELETED
    /// in-catalog row is a DeleteBackup's.
    fn list_deleted(&self) -> BoxFuture<'_, Result<Vec<LegacyBackupKey>, StorageError>> {
        Box::pin(self.legacy_keys(|status| status == "DELETED"))
    }

    fn holder_status<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<Option<BackupStatus>, StorageError>> {
        Box::pin(async move {
            Self::validate_account_id(account_id)?;
            self.load_stored_backup(account_id, backup_arn)
                .await?
                .filter(StoredBackup::is_in_catalog)
                .map(|backup| BackupStatus::parse(&backup.backup_status))
                .transpose()
        })
    }

    /// The DELETED in-catalog `backups_by_arn` row goes, with one
    /// lightweight transaction conditioned on DELETED and `store_kind =
    /// null` (the DeleteBackup removed its list entries and item buckets);
    /// an index row, or an in-catalog row in another status, is left. An
    /// answer lost in transit is settled by a read of the partition: no row
    /// means removed.
    fn remove_deleted<'a>(
        &'a self,
        account_id: &'a str,
        backup_arn: &'a str,
    ) -> BoxFuture<'a, Result<bool, StorageError>> {
        Box::pin(async move {
            Self::validate_account_id(account_id)?;
            let statement = format!(
                "DELETE FROM {}.backups_by_arn WHERE account_id = ? AND backup_arn = ? \
                 IF backup_status = 'DELETED' AND store_kind = null",
                self.catalog_keyspace()
            );
            match crate::cassandra_util::query_lwt(
                &self.session,
                &statement,
                cdrs_tokio::query_values!(account_id, backup_arn),
            )
            .await
            {
                Ok(result) => crate::cassandra_util::lwt_applied(&result),
                Err(e) => match self.load_stored_backup(account_id, backup_arn).await? {
                    None => Ok(true),
                    Some(_) => Err(StorageError::Internal(format!(
                        "Remove deleted backup {backup_arn}: {e}"
                    ))),
                },
            }
        })
    }

    /// The AVAILABLE in-catalog row (its source as `restore_source` reads
    /// it), then its item buckets in order, each read in pages of
    /// [`LEGACY_ITEMS_PAGE`] rows by `item_index` rather than whole as the
    /// restore's copy reads it, so one response holds at most a page of
    /// items at the line cap.
    fn items(
        &self,
        account_id: &str,
        backup_arn: &str,
    ) -> BoxFuture<'_, Result<LegacyBackupItems, StorageError>> {
        let account_id = account_id.to_owned();
        let backup_arn = backup_arn.to_owned();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let backup = self.load_available_backup(&account_id, &backup_arn).await?;
            let source = restore_source_of(&backup)?;
            let cursor = LegacyItemsCursor {
                engine: self.clone(),
                query: format!(
                    "SELECT item_index, item_data FROM {}.backup_items \
                     WHERE backup_arn = ? AND bucket = ? AND item_index > ? LIMIT ?",
                    self.account_keyspace(&account_id)
                ),
                backup_arn,
                buckets: bucket_count(backup.item_count),
                bucket: 0,
                after: -1,
                page: std::collections::VecDeque::new(),
                done: false,
            };
            Ok(LegacyBackupItems {
                backup_name: backup.backup_name.clone(),
                source,
                vector_state: LegacyVectorState::Unsupported,
                items: Box::pin(futures::stream::unfold(cursor, LegacyItemsCursor::next)),
            })
        })
    }

    fn replace_with_index_row<'a>(
        &'a self,
        row: &'a BackupRow,
    ) -> BoxFuture<'a, Result<Replaced, StorageError>> {
        Box::pin(self.replace_legacy_row(row))
    }
}

/// Rows of `backups_by_arn` one page of the `list_all` and `list_deleted`
/// scan carries.
const LEGACY_KEYS_PAGE: i32 = 1000;

/// Rows of one item bucket `items` reads per query.
const LEGACY_ITEMS_PAGE: i32 = 8;

/// One page of `items`, read at `ALL`. The in-catalog create of an older
/// version wrote each bucket row at `ONE`, so a read of fewer than every
/// replica can miss a row that one replica alone holds, and end short. At
/// `ALL`, every live replica's rows are merged, and a replica that does not
/// answer fails the read instead of shortening it
/// ([`legacy_items_read_error`]).
async fn read_items_page<S: crate::cassandra_util::PolicySession>(
    session: &S,
    query: &str,
    values: cdrs_tokio::query::QueryValues,
) -> Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error> {
    session.run(Stmt::ReadAll, query, values).await
}

/// A failed page read of `items`: a replica that did not answer the read
/// at `ALL` (unavailable, timed out, or failed) is named, with what to do;
/// any other error as it is.
fn legacy_items_read_error(e: &cdrs_tokio::error::Error) -> StorageError {
    use cdrs_tokio::frame::message_error::ErrorType;
    match e {
        cdrs_tokio::error::Error::Server { body, .. }
            if matches!(
                body.ty,
                ErrorType::Unavailable(_) | ErrorType::ReadTimeout(_) | ErrorType::ReadFailure(_)
            ) =>
        {
            StorageError::Internal(format!(
                "Read backup payload: a replica of the account keyspace did not answer; run \
                 again when every replica is up ({e})"
            ))
        }
        _ => StorageError::Internal(format!("Read backup payload: {e}")),
    }
}

/// Where `items`' stream is: the bucket, the last `item_index` read in it,
/// and the page not yet handed out.
struct LegacyItemsCursor {
    engine: CassandraEngine,
    query: String,
    backup_arn: String,
    buckets: i64,
    bucket: i64,
    after: i64,
    page: std::collections::VecDeque<String>,
    done: bool,
}

impl LegacyItemsCursor {
    async fn next(mut self) -> Option<(Result<Item, StorageError>, Self)> {
        while self.page.is_empty() {
            if self.done || self.bucket >= self.buckets {
                return None;
            }
            if let Err(e) = self.read_page().await {
                self.done = true;
                return Some((Err(e), self));
            }
        }
        let item_data = self.page.pop_front()?;
        let item = serde_json::from_str::<Item>(&item_data)
            .map_err(|e| StorageError::Internal(format!("Deserialize backup item: {e}")));
        if item.is_err() {
            self.done = true;
        }
        Some((item, self))
    }

    /// The next page of the current bucket; a short page ends the bucket.
    async fn read_page(&mut self) -> Result<(), StorageError> {
        #[allow(clippy::cast_possible_truncation)]
        let bucket = self.bucket as i32;
        let rows = read_items_page(
            &*self.engine.session,
            &self.query,
            cdrs_tokio::query_values!(
                self.backup_arn.as_str(),
                bucket,
                self.after,
                LEGACY_ITEMS_PAGE
            ),
        )
        .await
        .map_err(|e| legacy_items_read_error(&e))?
        .response_body()
        .map_err(|e| StorageError::Internal(format!("Parse backup payload: {e}")))?
        .into_rows()
        .unwrap_or_default();
        let full = rows.len() >= usize::try_from(LEGACY_ITEMS_PAGE).unwrap_or(usize::MAX);
        for row in rows {
            let item_index: i64 = row
                .get_r_by_name("item_index")
                .map_err(|e| StorageError::Internal(format!("Parse backup item: {e}")))?;
            let item_data: String = row
                .get_r_by_name("item_data")
                .map_err(|e| StorageError::Internal(format!("Parse backup item: {e}")))?;
            self.after = item_index;
            self.page.push_back(item_data);
        }
        if !full {
            self.bucket += 1;
            self.after = -1;
        }
        Ok(())
    }
}

/// The recorded source of an AVAILABLE in-catalog `backup`, as
/// `restore_source` answers it.
fn restore_source_of(backup: &StoredBackup) -> Result<BackupRestoreSource, StorageError> {
    let definition = backup.parsed_definition()?;
    let provisioned_throughput = match &definition {
        Some(definition) => definition.provisioned_throughput.clone(),
        // A backup row written before V005: the throughput column it
        // has always carried. That column holds {0, 0} for an
        // on-demand source; treat a non-positive value as unrecorded,
        // as the restore of catalog 0.0.3 did (it fell back to 5/5).
        None => {
            let value = backup
                .provisioned_throughput
                .as_deref()
                .map(serde_json::from_str::<serde_json::Value>)
                .transpose()
                .map_err(|e| StorageError::Internal(format!("Parse throughput: {e}")))?;
            throughput_from_catalog(value.as_ref())
                .filter(|pt| pt.read_capacity_units > 0 && pt.write_capacity_units > 0)
        }
    };
    Ok(BackupRestoreSource {
        backup_arn: backup.backup_arn.clone(),
        backup_creation_date_time: crate::cassandra_util::millis_to_seconds_f64(backup.created_at),
        source_table_name: backup.table_name.clone(),
        source_table_arn: backup.table_arn.clone(),
        source_table_id: backup.table_id.clone(),
        key_schema: backup.parsed_key_schema()?,
        attribute_definitions: backup.parsed_attribute_definitions()?,
        billing_mode: backup.billing_mode.clone(),
        provisioned_throughput,
        item_count: backup.item_count,
        table_size_bytes: backup.backup_size_bytes,
        table_creation_date_time: crate::cassandra_util::millis_to_seconds_f64(
            backup.table_created_at,
        ),
        definition,
        legacy_vector_index_count: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A session that records the kind of each statement and sends nothing.
    #[derive(Default)]
    struct Recorder(std::sync::Mutex<Vec<Stmt>>);

    impl Recorder {
        fn record(
            &self,
            kind: Stmt,
        ) -> std::future::Ready<Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>>
        {
            self.0.lock().expect("the record").push(kind);
            std::future::ready(Err(cdrs_tokio::error::Error::General(
                "recorded, not sent".to_owned(),
            )))
        }
    }

    impl crate::cassandra_util::PolicySession for Recorder {
        fn run<Q: AsRef<str>>(
            &self,
            kind: Stmt,
            _query: Q,
            _values: cdrs_tokio::query::QueryValues,
        ) -> impl std::future::Future<
            Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
        > + Send {
            self.record(kind)
        }

        fn run_paged<Q: AsRef<str>>(
            &self,
            kind: Stmt,
            _query: Q,
            _values: cdrs_tokio::query::QueryValues,
            _page_size: i32,
            _paging_state: Option<cdrs_tokio::types::CBytes>,
        ) -> impl std::future::Future<
            Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
        > + Send {
            self.record(kind)
        }

        fn run_batch(
            &self,
            _batch: cdrs_tokio::query::QueryBatch,
        ) -> impl std::future::Future<
            Output = Result<cdrs_tokio::frame::Envelope, cdrs_tokio::error::Error>,
        > + Send {
            std::future::ready(Err(cdrs_tokio::error::Error::General(
                "recorded, not sent".to_owned(),
            )))
        }
    }

    /// `items` reads every page as `Stmt::ReadAll`, which runs at `ALL`: the
    /// one level at which a row written at `ONE` to one replica cannot be
    /// missed by a live read. One node cannot show the level, so this test
    /// checks the kind that the page read sends.
    #[tokio::test]
    async fn the_legacy_item_pages_are_read_at_all() {
        let session = Recorder::default();
        let _ = read_items_page(
            &session,
            "SELECT item_index, item_data FROM ks.backup_items",
            cdrs_tokio::query_values!(),
        )
        .await;
        assert_eq!(*session.0.lock().expect("the record"), [Stmt::ReadAll]);
    }

    /// A replica that does not answer the read at `ALL` is named, the
    /// errors decoded from the server's reply bodies (Unavailable 0x1000,
    /// ReadTimeout 0x1200, ReadFailure 0x1300, each at ALL with 2 of 3
    /// replicas); another error keeps its text.
    #[test]
    fn a_replica_that_does_not_answer_the_legacy_item_read_is_named() {
        use cdrs_tokio::frame::Version;
        use cdrs_tokio::frame::message_error::{ErrorBody, ErrorType};
        let addr: std::net::SocketAddr = "127.0.0.1:9042".parse().unwrap();
        let server = |ty| cdrs_tokio::error::Error::Server {
            body: ErrorBody {
                message: "Cannot achieve consistency level ALL".to_owned(),
                ty,
            },
            addr,
        };
        // consistency ALL (0x0005), then the code's own fields.
        let replies: [(i32, Vec<u8>); 3] = [
            (0x1000, vec![0, 5, 0, 0, 0, 3, 0, 0, 0, 2]),
            (0x1200, vec![0, 5, 0, 0, 0, 2, 0, 0, 0, 3, 0]),
            (0x1300, vec![0, 5, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 1, 0]),
        ];
        for (code, bytes) in replies {
            let ty = ErrorType::from_cursor_with_code(
                &mut std::io::Cursor::new(&bytes[..]),
                code,
                Version::V4,
            )
            .unwrap_or_else(|e| panic!("reply {code:#x}: {e}"));
            let StorageError::Internal(text) = legacy_items_read_error(&server(ty)) else {
                panic!("an internal error")
            };
            assert!(
                text.contains(
                    "a replica of the account keyspace did not answer; run again when every \
                     replica is up"
                ),
                "{code:#x}: {text}"
            );
        }
        let StorageError::Internal(text) = legacy_items_read_error(&server(ErrorType::Invalid))
        else {
            panic!("an internal error")
        };
        assert!(text.starts_with("Read backup payload: "), "{text}");
        assert!(!text.contains("did not answer"), "{text}");
    }

    #[test]
    fn item_buckets_are_bounded() {
        assert_eq!(bucket_count(0), 0);
        assert_eq!(bucket_count(1), 1);
        assert_eq!(bucket_count(BACKUP_ITEMS_PER_BUCKET), 1);
        assert_eq!(bucket_count(BACKUP_ITEMS_PER_BUCKET + 1), 2);
    }

    /// Registration attempts that all lost to a restore just starting end in
    /// `BackupInUse` naming that, not in a missing backup; an error from the
    /// attempts themselves is reported as it is.
    #[test]
    fn exhausted_registration_attempts_are_backup_in_use() {
        const ARN: &str =
            "arn:aws:dynamodb:us-east-1:123456789012:table/t/backup/01700000000000-abc";
        match registration_exhausted(Ok(false), ARN) {
            StorageError::BackupInUse(m) => assert_eq!(
                m,
                format!("Backup is being used by another restore that is starting; retry: {ARN}")
            ),
            other => panic!("exhausted attempts are BackupInUse: {other:?}"),
        }
        assert!(matches!(
            registration_exhausted(Err(StorageError::Internal("db".to_owned())), ARN),
            StorageError::Internal(m) if m == "db"
        ));
    }

    use std::sync::atomic::AtomicUsize;

    /// A heartbeat that counts its beats, every 10 ms, answering `owned`.
    fn counting_heartbeat(beats: &Arc<AtomicUsize>, owned: bool) -> JobHeartbeat {
        let beats = Arc::clone(beats);
        JobHeartbeat::spawn_every(Duration::from_millis(10), "T".to_owned(), move || {
            beats.fetch_add(1, Ordering::SeqCst);
            async move { Ok(owned) }
        })
    }

    /// A heartbeat every 10 ms whose first `errors` beats fail and whose
    /// later beats confirm the claim.
    fn erring_heartbeat(beats: &Arc<AtomicUsize>, errors: usize) -> JobHeartbeat {
        let beats = Arc::clone(beats);
        JobHeartbeat::spawn_every(Duration::from_millis(10), "T".to_owned(), move || {
            let beat = beats.fetch_add(1, Ordering::SeqCst);
            async move {
                if beat < errors {
                    Err(StorageError::Internal("node unreachable".to_owned()))
                } else {
                    Ok(true)
                }
            }
        })
    }

    /// Wait until the heartbeat reports the claim lost; panic after 5 s.
    async fn wait_for_loss(heartbeat: &JobHeartbeat) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !heartbeat.is_lost() {
            assert!(std::time::Instant::now() < deadline, "loss never reported");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Wait until `beats` reaches `at_least`; panic after 5 s.
    async fn wait_for_beats(beats: &AtomicUsize, at_least: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while beats.load(Ordering::SeqCst) < at_least {
            assert!(std::time::Instant::now() < deadline, "heartbeat never ran");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Assert no beat happens over 20 heartbeat intervals.
    async fn assert_stopped(beats: &AtomicUsize) {
        let stopped_at = beats.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            beats.load(Ordering::SeqCst),
            stopped_at,
            "the heartbeat kept running after its owner ended"
        );
    }

    #[tokio::test]
    async fn the_heartbeat_stops_when_the_task_owning_it_panics() {
        let beats = Arc::new(AtomicUsize::new(0));
        let owner = {
            let beats = Arc::clone(&beats);
            tokio::spawn(async move {
                let _heartbeat = counting_heartbeat(&beats, true);
                wait_for_beats(&beats, 3).await;
                panic!("copy panicked");
            })
        };
        let joined = owner.await;
        assert!(
            joined.is_err_and(|e| e.is_panic()),
            "the owner must have panicked"
        );
        assert!(
            beats.load(Ordering::SeqCst) >= 3,
            "the heartbeat ran before the panic"
        );
        assert_stopped(&beats).await;
    }

    #[tokio::test]
    async fn the_heartbeat_stops_when_the_future_owning_it_is_dropped() {
        let beats = Arc::new(AtomicUsize::new(0));
        let owner = {
            let beats = Arc::clone(&beats);
            async move {
                let _heartbeat = counting_heartbeat(&beats, true);
                futures::future::pending::<()>().await;
            }
        };
        // Cancellation: the owning future is dropped at its await point.
        let timed_out = tokio::time::timeout(Duration::from_millis(100), owner).await;
        assert!(timed_out.is_err());
        assert!(
            beats.load(Ordering::SeqCst) >= 2,
            "the heartbeat ran before the drop"
        );
        assert_stopped(&beats).await;
    }

    #[tokio::test]
    async fn a_lost_target_stops_the_heartbeat_and_is_reported() {
        let beats = Arc::new(AtomicUsize::new(0));
        let heartbeat = counting_heartbeat(&beats, false);
        wait_for_beats(&beats, 1).await;
        wait_for_loss(&heartbeat).await;
        assert_stopped(&beats).await;
        assert_eq!(beats.load(Ordering::SeqCst), 1, "one beat, then stopped");
    }

    /// Three errors in a row stop the heartbeat and report the claim lost;
    /// two, followed by a confirmed beat, do not, and the heartbeat keeps
    /// running. The literals pin the rule the design states (three), as the
    /// direct test does, so a change to `HEARTBEAT_ERRORS_TO_STOP` fails here.
    #[tokio::test]
    async fn three_heartbeat_errors_in_a_row_stop_the_job_and_two_do_not() {
        assert_eq!(HEARTBEAT_ERRORS_TO_STOP, 3);

        let beats = Arc::new(AtomicUsize::new(0));
        let heartbeat = erring_heartbeat(&beats, 3);
        wait_for_loss(&heartbeat).await;
        assert_stopped(&beats).await;
        assert_eq!(
            beats.load(Ordering::SeqCst),
            3,
            "the third error in a row stopped the heartbeat"
        );

        let beats = Arc::new(AtomicUsize::new(0));
        let heartbeat = erring_heartbeat(&beats, 2);
        wait_for_beats(&beats, 8).await;
        assert!(
            !heartbeat.is_lost(),
            "two errors then a confirmed beat do not stop the job"
        );
    }
}
