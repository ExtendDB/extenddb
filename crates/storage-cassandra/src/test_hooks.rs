// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Coordination hooks for this crate's integration tests (the
//! `direct_integration` binary), compiled only with the `test-hooks` feature.
//! Without the feature every hook is a no-op the compiler removes, so a
//! production build carries none of this. Each hook is keyed by the account
//! (or the backup ARN) a test owns, so the other tests running in the same
//! process are not affected.
//!
//! The hooks:
//!
//! * a failed schema agreement wait in one CreateTable, control-plane
//!   round or GSI backfill recovery pass of an engine, as when the live
//!   nodes disagree, which a single node never does, so a test can see that
//!   round leave a due CREATING table CREATING and still remove a due
//!   DELETING table, see that CreateTable leave its table CREATING, and see
//!   that pass leave a CREATING index and its table as they are;
//! * a pause in CreateTable after its data table DDL, before its index
//!   tables' DDL and its agreement wait, while its row is CREATING and not
//!   yet due, so a test can run a control-plane round, or delete the table
//!   and create it again, in that gap;
//! * a failed write to a CREATING row of an account after the DDL, so a
//!   test can see CreateTable answer for a table whose tables exist;
//! * the heartbeat period of the jobs of one account, in place of
//!   [`extenddb_storage::backup_catalog::JOB_HEARTBEAT_INTERVAL`], so a test
//!   can watch a short create or restore beat;
//! * a count of heartbeats of one account's jobs that fail with an error
//!   before reaching the catalog, to exercise the consecutive-error rule of
//!   `JobHeartbeat`, and a read of how many are still to fire;
//! * a pause between the in-use read and the DELETING claim of a backup
//!   delete (the legacy `delete` and `start_backup_delete`), so a test can
//!   register a restore in that gap and see the claim's own
//!   `active_restores = null` condition refuse the delete;
//! * a pause in a GSI backfill between the index writes of a full page and
//!   the read of the token that starts the next page, so a test can delete
//!   the page's last partition in that gap;
//! * a pause in the reconciler's scan of abandoned in-catalog creates,
//!   between the read of a CREATING row and the fence that moves it to
//!   DELETING, so a test can heartbeat the row in that gap and see the
//!   fence's own `heartbeat_at = ?` condition leave it alone.
//! * a lost answer on the maintenance claim's insert, so a test can see the
//!   re-read settle a claim whose `INSERT ... IF NOT EXISTS` committed;
//! * a pause in a write that stores a stream record, between taking the
//!   record's sequence number and the batch that stores the record, so a test
//!   can store a record with a higher number in that gap and read the shard;
//! * a pause in UpdateTable between its read of the row and its write of
//!   the `tables` row, so a test can change the row in that gap and see the
//!   write's conditions and the refusal after an unapplied write, and a
//!   pause after that write applied, before the description is read, so a
//!   test can move the row to DELETING in that gap and see the answer;
//! * a pause in a TTL sweep between taking the REMOVE record's number and
//!   the claim LWT, so a test can read the shard while only the taken number
//!   holds it;
//! * a pause between a maintenance claim takeover's read and its write, so
//!   a test can hold two takers of one stale row there and see one win;
//! * a pause in `claim_dead_backup` between its `LOCAL_SERIAL` read and its
//!   takeover LWT, so a test can land the owner's beat in that gap and see
//!   the LWT's `heartbeat_at = <read>` condition refuse the takeover;
//! * a count of the reads of one data table that answer a `ReadTimeout`
//!   without reaching Cassandra, so a test can see what a Scan does after a
//!   read timed out on any node, however fast;
//! * a pause in a store-backed registration between the target's creation
//!   and its `active_restores` lightweight transaction, so a test can move
//!   the backup to DELETING in that gap and see the transaction's own
//!   `backup_status = 'AVAILABLE'` condition refuse the registration;
//! * a pause at the start of a legacy restore's copy, after its
//!   registration, so a test can keep the registration in place while
//!   concurrent restores of the same backup are answered;
//! * a pause in a legacy restore's copy after it reads its first payload
//!   bucket and before it writes any item, so a test can make the copy lose
//!   its claim in that gap and see the check before each item stop the
//!   writes;
//! * a pause in `claim_restore_dead` between its read and its takeover
//!   lightweight transaction, and the batch size of a store-backed
//!   `bulk_load`;
//! * a fault on the progress lightweight transaction of a store-backed
//!   `bulk_load`, so a test can see the re-read that decides an unknown
//!   outcome;
//! * a pause in a store-backed `bulk_load` between a batch's claim check and
//!   its writes, so a test can let a successor write and delete in that gap
//!   and see the stalled batch's timestamp lose to the successor's state;
//! * a lead of this host's clock over the Cassandra nodes' (a trail when
//!   negative) for a restore's write timestamp (a legacy restore copy's and
//!   each store-backed `bulk_load` batch's), so a test can restore as a host
//!   whose clock leads or trails the nodes' and see the later writes kept;
//! * a fault on the lightweight transaction of `insert_backup_row`, and an
//!   error on the logged batch that writes its index entries, so a test can
//!   see the serial re-read settle a lost answer and an insert complete the
//!   entries a stopped one left unwritten;
//! * a fault on the lightweight transaction of `forget_available_backup_row`,
//!   and an error on the logged batch that removes a row's index entries, so
//!   a test can see the serial re-read settle a lost removal and a removal
//!   whose entries stay answer that the row is removed;
//! * a read that fails as one that no replica ran, after a write of the same
//!   request (the `gsi_pending` read of `enqueue_async_indexes`, the start of
//!   a TransactWriteItems commit, and the read that confirms a TTL bucket
//!   registration), so a test can see that a request that wrote does not
//!   answer as one that applied nothing;
//! * a fault on the lightweight transaction of `rewrite_store`, and a stop
//!   of one row's rewrite after its first write or after its transaction, so
//!   a test can see the serial re-read settle a lost rewrite and see where a
//!   stopped rewrite leaves the row listed;
//! * a pause in a put or update on a TTL table between its batch and the
//!   release of its claim, so a test can drop the request there, as a client
//!   that gives up does, and see the claim released;
//! * a pause in one row's `rewrite_store` between the new root's status
//!   entry and the lightweight transaction, so a test can delete or move
//!   the row in that gap and see the transaction's conditions and the
//!   serial re-read after it;
//! * a pause in `set_backup_deleted` between its read of the row and its
//!   lightweight transaction, so a test can move the row in that gap and see
//!   the transaction's store condition send it under the root it names;
//! * a pause in the PREPARE of a transaction on tables of one account,
//!   between its read of the item and the marker it plants, so a test can
//!   land a single-item write in that gap and see the marker's own
//!   `version = ?` condition refuse the stale marker;
//! * a lost version check on the write of `update_item_impl`, a lost TTL claim
//!   before it, and a record of the windows its retries slept below with the
//!   sleeps skipped, so a test can see which windows a call that loses every
//!   attempt waits in, and how many;
//! * a lead on the timestamp `update_item_impl`, `put_item_impl` and
//!   `delete_item_impl` pin for their claimed batch, the shape of an
//!   application host whose clock runs ahead of the Cassandra coordinator's,
//!   so a test can see what that batch hides;
//! * a fault on the base-row lightweight transaction of `occ_write`, and a
//!   pause after a lost answer, or after a resend that a held row refused,
//!   and before the same statement is sent again, so a test can see a lost
//!   answer settled and another write land in the gap.

use std::time::Duration;

use extenddb_storage::error::StorageError;

use crate::cassandra_util::Stmt;

/// How a test makes a lightweight transaction (a restore's progress write,
/// the insert of `insert_backup_row` or the removal of
/// `forget_available_backup_row`) answer `WriteOutcome::Unknown`:
/// with the transaction run first (`Landed`: the answer was lost on its way
/// back) or not run at all (`Lost`: the proposal never reached a replica).
/// `Late`, which only `occ_write` takes, drops the answer and runs the
/// statement after the next send or read of the same write, as a statement
/// that reaches the node late. Each fault is taken by one backup catalog
/// write, or by one send of `occ_write`, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgressWriteFault {
    Landed,
    Lost,
    Late,
}

/// Where a test stops one row's `rewrite_store`, with an error, as a process
/// that dies there would: after the write that precedes the lightweight
/// transaction (the new root's status entry), or after the transaction,
/// before the old root's entry is deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RewriteStop {
    AfterNewEntry,
    AfterRow,
}

#[cfg(feature = "test-hooks")]
mod armed {
    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, LazyLock, Mutex};
    use std::time::Duration;

    use tokio::sync::Notify;

    use super::{ProgressWriteFault, RewriteStop};

    /// A pause a test arms at one point of one operation: the operation
    /// signals `reached` when it gets there and waits for `released`.
    pub struct Pause {
        reached: Notify,
        released: Notify,
    }

    impl Pause {
        pub(super) fn new() -> Self {
            Self {
                reached: Notify::new(),
                released: Notify::new(),
            }
        }

        /// Wait until the paused operation has reached the pause point.
        pub async fn reached(&self) {
            self.reached.notified().await;
        }

        /// Let the paused operation continue.
        pub fn release(&self) {
            self.released.notify_one();
        }

        pub(super) async fn hold(&self) {
            self.reached.notify_one();
            self.released.notified().await;
        }
    }

    #[derive(Default)]
    pub(super) struct Hooks {
        pub(super) failed_control_plane_agreements: std::collections::HashSet<String>,
        pub(super) create_table_before_agreement: HashMap<String, Arc<Pause>>,
        pub(super) failed_creating_row_writes: HashMap<String, usize>,
        pub(super) heartbeat_interval: HashMap<String, Duration>,
        pub(super) heartbeat_errors: HashMap<String, usize>,
        pub(super) before_prepare_marker: HashMap<String, Arc<Pause>>,
        pub(super) before_delete_claim: HashMap<String, Arc<Pause>>,
        pub(super) before_backfill_token: HashMap<String, Arc<Pause>>,
        pub(super) before_abandoned_fence: HashMap<String, Arc<Pause>>,
        pub(super) lose_maintenance_insert_answer: bool,
        pub(super) before_maintenance_takeover: Option<Arc<Pause>>,
        pub(super) before_takeover_write: HashMap<String, Arc<Pause>>,
        pub(super) read_timeouts: HashMap<String, (usize, usize)>,
        pub(super) before_restore_takeover: HashMap<String, Arc<Pause>>,
        pub(super) before_restore_registration: HashMap<String, Arc<Pause>>,
        pub(super) restore_batch_size: HashMap<String, usize>,
        pub(super) progress_write_faults: HashMap<String, VecDeque<ProgressWriteFault>>,
        pub(super) after_restore_claim_check: HashMap<String, Arc<Pause>>,
        pub(super) restore_clock_lead: HashMap<String, chrono::Duration>,
        pub(super) insert_write_faults: HashMap<String, VecDeque<ProgressWriteFault>>,
        pub(super) index_entry_batch_errors: HashMap<String, usize>,
        pub(super) forget_write_faults: HashMap<String, VecDeque<ProgressWriteFault>>,
        pub(super) index_entry_removal_errors: HashMap<String, usize>,
        pub(super) reads_after_write_failed: HashMap<String, usize>,
        pub(super) rewrite_write_faults: HashMap<String, VecDeque<ProgressWriteFault>>,
        pub(super) rewrite_stops: HashMap<String, RewriteStop>,
        pub(super) before_rewrite_write: HashMap<String, Arc<Pause>>,
        pub(super) before_deleted_write: HashMap<String, Arc<Pause>>,
        pub(super) before_ttl_release: HashMap<String, Arc<Pause>>,
        pub(super) after_delete_claim: HashMap<String, Arc<Pause>>,
        pub(super) after_deleted_write: HashMap<String, Arc<Pause>>,
        pub(super) before_tombstone_removal: HashMap<String, Arc<Pause>>,
        pub(super) gsi_worker_before_wait: HashMap<String, Arc<Pause>>,
        pub(super) before_stream_record_batch: HashMap<String, Arc<Pause>>,
        pub(super) before_ttl_claim: HashMap<String, Arc<Pause>>,
        pub(super) before_update_table_write: HashMap<String, Arc<Pause>>,
        pub(super) after_update_table_write: HashMap<String, Arc<Pause>>,
        pub(super) convert_write_faults: HashMap<String, VecDeque<ProgressWriteFault>>,
        pub(super) convert_stops: std::collections::HashSet<String>,
        pub(super) rollback_write_failures: std::collections::HashSet<(String, String)>,
        pub(super) rollback_read_misses: HashMap<(String, String), crate::cassandra_util::Stmt>,
        pub(super) before_convert: HashMap<String, Arc<Pause>>,
        pub(super) before_legacy_registration: HashMap<String, Arc<Pause>>,
        pub(super) before_legacy_restore_copy: HashMap<String, Arc<Pause>>,
        pub(super) after_legacy_bucket_read: HashMap<String, Arc<Pause>>,
        pub(super) convert_refusals: HashMap<String, usize>,
        pub(super) legacy_keys_page: Option<i32>,
        pub(super) update_item_lost_writes: HashMap<String, usize>,
        pub(super) update_item_lost_claims: HashMap<String, usize>,
        pub(super) update_item_sleeps: HashMap<String, Vec<u64>>,
        pub(super) update_item_timestamp_lead: HashMap<String, i64>,
        pub(super) occ_write_faults: HashMap<String, VecDeque<ProgressWriteFault>>,
        pub(super) after_occ_write_lost_answer: HashMap<String, Arc<Pause>>,
        pub(super) after_prepare: HashMap<String, Arc<Pause>>,
        pub(super) after_first_commit: HashMap<String, Arc<Pause>>,
        pub(super) commit_failures: HashMap<String, usize>,
        pub(super) before_ledger_read: HashMap<String, Arc<Pause>>,
        pub(super) after_ttl_claim: HashMap<String, Arc<Pause>>,
    }

    pub(super) static HOOKS: LazyLock<Mutex<Hooks>> = LazyLock::new(Mutex::default);

    pub(super) fn with_hooks<T>(f: impl FnOnce(&mut Hooks) -> T) -> T {
        let mut hooks = HOOKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut hooks)
    }
}

#[cfg(feature = "test-hooks")]
pub use armed::Pause;

/// Make the next schema agreement wait of a CreateTable, a control-plane
/// round or a GSI backfill recovery pass of the engine on `keyspace_prefix`
/// fail, as it fails while the live nodes disagree. Taken once, then
/// disarmed.
#[cfg(feature = "test-hooks")]
pub fn fail_control_plane_agreement(keyspace_prefix: &str) {
    armed::with_hooks(|hooks| {
        hooks
            .failed_control_plane_agreements
            .insert(keyspace_prefix.to_owned());
    });
}

/// `wait`, the schema agreement wait of a CreateTable, a control-plane
/// round or a GSI backfill recovery pass of the engine on
/// `keyspace_prefix`, or a failure without running it if a test armed
/// [`fail_control_plane_agreement`].
pub(crate) async fn control_plane_agreement(
    keyspace_prefix: &str,
    wait: impl std::future::Future<Output = Result<(), extenddb_storage::migrations::MigrationError>>,
) -> Result<(), extenddb_storage::migrations::MigrationError> {
    #[cfg(feature = "test-hooks")]
    if armed::with_hooks(|hooks| {
        hooks
            .failed_control_plane_agreements
            .remove(keyspace_prefix)
    }) {
        return Err(extenddb_storage::migrations::MigrationError::Store(
            "test hook: the live Cassandra nodes did not agree on the schema".to_owned(),
        ));
    }
    let _ = keyspace_prefix;
    wait.await
}

/// Arm a pause in the next CreateTable of `account_id`, after its data
/// table DDL and before its index tables' DDL and its schema agreement
/// wait, while its row is CREATING. A table that is not a restore target is
/// due 60 s past its deadline at that point. The pause is taken once and
/// then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_create_table_before_agreement(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .create_table_before_agreement
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause for the CreateTable of `account_id`.
pub(crate) async fn create_table_before_agreement(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.create_table_before_agreement.remove(account_id))
    {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Make the next `count` writes to a CREATING row of `account_id` after the
/// DDL (`update_creating_row`) fail with an error, without running them.
#[cfg(feature = "test-hooks")]
pub fn fail_creating_row_writes(account_id: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks
            .failed_creating_row_writes
            .insert(account_id.to_owned(), count);
    });
}

/// Whether a test armed a failure for the next write to a CREATING row of
/// `account_id`; takes one of the armed failures.
pub(crate) fn creating_row_write_failed(account_id: &str) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| take_loss(&mut hooks.failed_creating_row_writes, account_id))
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        false
    }
}

/// Make the jobs of `account_id` heartbeat every `interval` instead of
/// `JOB_HEARTBEAT_INTERVAL`.
#[cfg(feature = "test-hooks")]
pub fn set_heartbeat_interval(account_id: &str, interval: Duration) {
    armed::with_hooks(|hooks| {
        hooks
            .heartbeat_interval
            .insert(account_id.to_owned(), interval);
    });
}

/// Make `count` reads whose CQL names `table` (`<keyspace>.<table>`, or the
/// start of such a name, such as `<keyspace>.items_` for every data table),
/// the ones after its next `after` reads, answer a `ReadTimeout` without
/// reaching Cassandra. The reads are those sent with `PolicySession::run`.
#[cfg(feature = "test-hooks")]
pub fn time_out_reads(table: &str, after: usize, count: usize) {
    armed::with_hooks(|hooks| {
        hooks.read_timeouts.insert(table.to_owned(), (after, count));
    });
}

/// Make the next `count` heartbeats of the jobs of `account_id` fail with an
/// error before reaching the catalog.
#[cfg(feature = "test-hooks")]
pub fn fail_heartbeats(account_id: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks.heartbeat_errors.insert(account_id.to_owned(), count);
    });
}

/// How many of the heartbeat errors [`fail_heartbeats`] armed for
/// `account_id` no beat has taken yet, so a test can see that the beats it
/// armed have fired.
#[cfg(feature = "test-hooks")]
pub fn pending_heartbeat_errors(account_id: &str) -> usize {
    armed::with_hooks(|hooks| hooks.heartbeat_errors.get(account_id).copied().unwrap_or(0))
}

/// Arm a pause in the next PREPARE marker of a transaction on tables of
/// `account_id`, between the read of the item and the marker's lightweight
/// transaction. The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_prepare_marker(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_prepare_marker
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next delete of `backup_arn`, between its in-use read
/// and its DELETING claim. The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_delete_claim(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_delete_claim
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next `rewrite_store` of the row of `backup_arn`,
/// between the new root's status entry and the lightweight transaction on
/// the row. The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_rewrite_write(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_rewrite_write
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next `set_backup_deleted` of `backup_arn`, between
/// its read of the row and its lightweight transaction. The pause is taken
/// once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_deleted_write(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_deleted_write
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next delete of `backup_arn`, after its applied
/// DELETING claim and before the batch that moves its status entry. The
/// pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_after_delete_claim(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_delete_claim
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next `set_backup_deleted` of `backup_arn`, after its
/// applied lightweight transaction and before the batch that moves its
/// status entry. The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_after_deleted_write(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_deleted_write
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next `remove_backup_row` of `backup_arn`, between its
/// read of the row and its lightweight transaction. The pause is taken once
/// and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_tombstone_removal(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_tombstone_removal
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next abandoned-create scan that reaches the CREATING
/// row `backup_arn`, between the read of the row and the fence that moves it
/// to DELETING. The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_abandoned_fence(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_abandoned_fence
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next `claim_restore_dead` of the restore target
/// `table_id`, between its serial read (and staleness check) and its
/// takeover lightweight transaction. A test releases it after writing a
/// fresh heartbeat, to prove the takeover's `restore_heartbeat_at = <read>`
/// condition refuses a beat that lands in between. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_restore_takeover(table_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_restore_takeover
            .insert(table_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next store-backed registration of a restore of
/// `backup_arn`, between the target's creation (its row and DDL) and the
/// `active_restores` lightweight transaction on the backup. A test moves the
/// backup to DELETING in the gap to prove the transaction's own
/// `backup_status = 'AVAILABLE'` condition, not the unfenced pre-read,
/// refuses the registration. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_restore_registration(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_restore_registration
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next `claim_dead_backup` of `backup_arn`, between its
/// read of the row and its takeover write. The pause is taken once and then
/// disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_takeover_write(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_takeover_write
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Make the store-backed `bulk_load` of jobs of `account_id` flush and record
/// progress every `size` items instead of the production batch size, so a
/// test can cross a batch boundary without writing ten thousand items.
#[cfg(feature = "test-hooks")]
pub fn set_restore_batch_size(account_id: &str, size: usize) {
    armed::with_hooks(|hooks| {
        hooks.restore_batch_size.insert(account_id.to_owned(), size);
    });
}

/// Arm a pause in the next batch of a store-backed `bulk_load` into the
/// restore target `table_id`, between the batch's claim check (its
/// lightweight transaction on the record, run after the batch's write
/// timestamp was read) and the batch's writes. A test takes the record over
/// in the gap, lets the successor write and delete, then releases the pause
/// to prove the stalled batch's writes, at the earlier timestamp, change
/// nothing the successor wrote or removed. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_after_restore_claim_check(table_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_restore_claim_check
            .insert(table_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause after the claim check of a batch into
/// the restore target `table_id`.
pub(crate) async fn after_restore_claim_check(table_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.after_restore_claim_check.remove(table_id))
    {
        pause.hold().await;
    }
    let _ = table_id;
}

/// Make the restores of jobs of `account_id` (a legacy restore copy and each
/// store-backed `bulk_load` batch) take their write timestamp as a host
/// whose clock leads the Cassandra nodes' by `lead` takes it, or trails them
/// when `lead` is negative. The test process and the node read one clock,
/// and the writes a test makes after the restore read it unshifted, so the
/// hook moves the restore's reading of the leading clock ahead by the size
/// of `lead`: this host's reading when `lead` is positive, the
/// coordinator's when it is negative.
#[cfg(feature = "test-hooks")]
pub fn set_restore_clock_lead(account_id: &str, lead: chrono::Duration) {
    armed::with_hooks(|hooks| {
        hooks.restore_clock_lead.insert(account_id.to_owned(), lead);
    });
}

/// The microseconds to add to this host's and to the coordinator's clock
/// readings for the restores of jobs of `account_id`, from the lead a test
/// set with [`set_restore_clock_lead`]; `(0, 0)` otherwise.
pub(crate) fn restore_clock_leads_micros(account_id: &str) -> (i64, i64) {
    #[cfg(feature = "test-hooks")]
    if let Some(lead) = armed::with_hooks(|hooks| hooks.restore_clock_lead.get(account_id).copied())
    {
        let micros = lead.num_microseconds().unwrap_or_default();
        return (micros.max(0), micros.saturating_neg().max(0));
    }
    let _ = account_id;
    (0, 0)
}

/// Make the next progress lightweight transactions of the store-backed
/// `bulk_load` of jobs of `account_id` answer `WriteOutcome::Unknown`, one
/// fault per write in the order given: [`ProgressWriteFault::Landed`] runs
/// the transaction and drops its answer, [`ProgressWriteFault::Lost`] drops
/// the transaction. Writes after the last fault run as usual.
#[cfg(feature = "test-hooks")]
pub fn fail_progress_writes(account_id: &str, faults: &[ProgressWriteFault]) {
    armed::with_hooks(|hooks| {
        hooks
            .progress_write_faults
            .insert(account_id.to_owned(), faults.iter().copied().collect());
    });
}

/// Make the next lightweight transactions of `insert_backup_row` for
/// `backup_arn` answer `WriteOutcome::Unknown`, one fault per write in the
/// order given, as [`fail_progress_writes`] does for progress writes. Writes
/// after the last fault run as usual.
#[cfg(feature = "test-hooks")]
pub fn fail_insert_writes(backup_arn: &str, faults: &[ProgressWriteFault]) {
    armed::with_hooks(|hooks| {
        hooks
            .insert_write_faults
            .insert(backup_arn.to_owned(), faults.iter().copied().collect());
    });
}

/// Make the next `count` logged batches that write the index entries of
/// `backup_arn` fail with an error before reaching the catalog.
#[cfg(feature = "test-hooks")]
pub fn fail_index_entry_batches(backup_arn: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks
            .index_entry_batch_errors
            .insert(backup_arn.to_owned(), count);
    });
}

/// Make the next lightweight transactions of `forget_available_backup_row`
/// for `backup_arn` answer `WriteOutcome::Unknown`, one fault per write in
/// the order given, as [`fail_insert_writes`] does for the insert.
#[cfg(feature = "test-hooks")]
pub fn fail_forget_writes(backup_arn: &str, faults: &[ProgressWriteFault]) {
    armed::with_hooks(|hooks| {
        hooks
            .forget_write_faults
            .insert(backup_arn.to_owned(), faults.iter().copied().collect());
    });
}

/// Make the next `count` logged batches that remove the index entries of
/// `backup_arn` fail with an error before reaching the catalog.
#[cfg(feature = "test-hooks")]
pub fn fail_index_entry_removals(backup_arn: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks
            .index_entry_removal_errors
            .insert(backup_arn.to_owned(), count);
    });
}

/// Make the next lightweight transactions of `rewrite_store` on the row of
/// `backup_arn` answer `WriteOutcome::Unknown`, one fault per write in the
/// order given, as [`fail_insert_writes`] does for the insert.
#[cfg(feature = "test-hooks")]
pub fn fail_rewrite_writes(backup_arn: &str, faults: &[ProgressWriteFault]) {
    armed::with_hooks(|hooks| {
        hooks
            .rewrite_write_faults
            .insert(backup_arn.to_owned(), faults.iter().copied().collect());
    });
}

/// Stop the next `rewrite_store` of the row of `backup_arn` at `at` with an
/// error, which ends the whole call. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn stop_rewrite(backup_arn: &str, at: RewriteStop) {
    armed::with_hooks(|hooks| {
        hooks.rewrite_stops.insert(backup_arn.to_owned(), at);
    });
}

/// Make the next lightweight transactions that convert the in-catalog row
/// of `backup_arn` into its index row (`replace_with_index_row`) answer
/// `WriteOutcome::Unknown`, one fault per write in the order given, as
/// [`fail_insert_writes`] does for the insert.
#[cfg(feature = "test-hooks")]
pub fn fail_convert_writes(backup_arn: &str, faults: &[ProgressWriteFault]) {
    armed::with_hooks(|hooks| {
        hooks
            .convert_write_faults
            .insert(backup_arn.to_owned(), faults.iter().copied().collect());
    });
}

/// Stop the next `replace_with_index_row` of `backup_arn` with an error
/// right after its row's conversion, before the list and status entries and
/// the item buckets, as a process that dies there would. Taken once.
#[cfg(feature = "test-hooks")]
pub fn stop_convert_after_row(backup_arn: &str) {
    armed::with_hooks(|hooks| {
        hooks.convert_stops.insert(backup_arn.to_owned());
    });
}

/// Arm a pause in the next `replace_with_index_row` of `backup_arn`, after
/// its read of the row and its in-use check and before the conversion's
/// lightweight transaction, so a test can land a restore's registration in
/// the gap. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_convert(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_convert
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed [`pause_before_convert`] for `backup_arn`.
pub(crate) async fn before_convert(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_convert.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Arm a pause in the next legacy restore of `backup_arn`, between its
/// target's creation and its `active_restores` lightweight transaction on
/// the in-catalog row, so a test can convert the row in the gap. Taken
/// once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_legacy_restore_registration(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_legacy_registration
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed [`pause_before_legacy_restore_registration`]
/// for `backup_arn`.
pub(crate) async fn before_legacy_restore_registration(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.before_legacy_registration.remove(backup_arn))
    {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Arm a pause at the start of the next legacy restore copy of `backup_arn`,
/// after its registration and before its first item is written, so a test
/// can keep the registration in place until every concurrent restore of the
/// backup has been answered. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_legacy_restore_copy(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_legacy_restore_copy
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed [`pause_before_legacy_restore_copy`] for
/// `backup_arn`.
pub(crate) async fn before_legacy_restore_copy(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.before_legacy_restore_copy.remove(backup_arn))
    {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Arm a pause in the next legacy restore copy of `backup_arn`, after it has
/// checked its claim and read its first payload bucket and before it writes
/// any item, so a test can make the copy lose its claim in that gap. Taken
/// once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_after_legacy_restore_bucket_read(backup_arn: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_legacy_bucket_read
            .insert(backup_arn.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here, after the read of payload bucket 0, if a test armed
/// [`pause_after_legacy_restore_bucket_read`] for `backup_arn`. The buckets
/// read ahead of it do not hold: the copy writes bucket 0's items first.
pub(crate) async fn after_legacy_restore_bucket_read(backup_arn: &str, bucket: i64) {
    #[cfg(feature = "test-hooks")]
    if bucket == 0
        && let Some(pause) =
            armed::with_hooks(|hooks| hooks.after_legacy_bucket_read.remove(backup_arn))
    {
        pause.hold().await;
    }
    let _ = (backup_arn, bucket);
}

/// The fault the next conversion lightweight transaction of `backup_arn`
/// takes, if a test armed one.
pub(crate) fn convert_write_fault(backup_arn: &str) -> Option<ProgressWriteFault> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .convert_write_faults
                .get_mut(backup_arn)
                .and_then(std::collections::VecDeque::pop_front)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = backup_arn;
        None
    }
}

/// Make the next `count` conversion lightweight transactions of
/// `backup_arn` answer `WriteOutcome::NotMatched` without being sent, as a
/// DeleteBackup or a restore's registration changing the row before each
/// would.
#[cfg(feature = "test-hooks")]
pub fn refuse_convert_writes(backup_arn: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks.convert_refusals.insert(backup_arn.to_owned(), count);
    });
}

/// Whether a test armed [`refuse_convert_writes`] for the next conversion
/// lightweight transaction of `backup_arn`; each answer uses one.
pub(crate) fn convert_refused(backup_arn: &str) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| match hooks.convert_refusals.get_mut(backup_arn) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = backup_arn;
        false
    }
}

/// Make the scans of `list_all` and `list_deleted` read `backups_by_arn` in
/// pages of `size` rows instead of the production page, so a test can
/// cross a page boundary with a few rows. Every scan of the process uses
/// it until [`clear_legacy_keys_page_size`].
#[cfg(feature = "test-hooks")]
pub fn set_legacy_keys_page_size(size: i32) {
    armed::with_hooks(|hooks| hooks.legacy_keys_page = Some(size));
}

/// Undo [`set_legacy_keys_page_size`].
#[cfg(feature = "test-hooks")]
pub fn clear_legacy_keys_page_size() {
    armed::with_hooks(|hooks| hooks.legacy_keys_page = None);
}

/// The page size a test set for the `list_all` and `list_deleted` scans.
pub(crate) fn legacy_keys_page_size() -> Option<i32> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| hooks.legacy_keys_page)
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        None
    }
}

/// The error a conversion of `backup_arn` stops with after its row, if a
/// test armed [`stop_convert_after_row`].
pub(crate) fn convert_stop(backup_arn: &str) -> Result<(), StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        if armed::with_hooks(|hooks| hooks.convert_stops.remove(backup_arn)) {
            return Err(StorageError::Internal(format!(
                "test hook: the conversion of {backup_arn} stopped after its row"
            )));
        }
    }
    let _ = backup_arn;
    Ok(())
}

/// Make the next rollback of the transaction member with partition key `pk`
/// on a table of `account_id` fail with an error in place of its write, as a
/// database error on the write would. The write is the DELETE or UPDATE of a
/// row that holds an item, or the release of the marker on a key with no
/// item, which `release_ttl_claim` also does for the TTL paths. The member
/// keeps the transaction's marker. Taken once.
#[cfg(feature = "test-hooks")]
pub fn fail_rollback_write(account_id: &str, pk: &str) {
    armed::with_hooks(|hooks| {
        hooks
            .rollback_write_failures
            .insert((account_id.to_owned(), pk.to_owned()));
    });
}

/// The error the rollback write of the member `pk` on a table of
/// `account_id` fails with, if a test armed [`fail_rollback_write`] for it.
pub(crate) fn rollback_write_failure(account_id: &str, pk: &str) -> Result<(), StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        let member = (account_id.to_owned(), pk.to_owned());
        if armed::with_hooks(|hooks| hooks.rollback_write_failures.remove(&member)) {
            return Err(StorageError::Internal(format!(
                "test hook: the rollback write of {pk} failed"
            )));
        }
    }
    let _ = (account_id, pk);
    Ok(())
}

/// Make the next rollback read of the transaction member with partition key
/// `pk` on a table of `account_id` find no row if it is a read of kind
/// `read`. With [`Stmt::Read`] the read answers as a read at `LOCAL_QUORUM`
/// can when Paxos accepted PREPARE's write and did not commit it. With the
/// kind the rollback reads at, the rollback writes to a row that changed
/// after its read. Taken by the next rollback read of the member that finds
/// a row.
#[cfg(feature = "test-hooks")]
pub fn miss_rollback_read(account_id: &str, pk: &str, read: Stmt) {
    armed::with_hooks(|hooks| {
        hooks
            .rollback_read_misses
            .insert((account_id.to_owned(), pk.to_owned()), read);
    });
}

/// Whether the rollback read of the member `pk` on a table of `account_id`,
/// a read of kind `read`, finds no row because a test armed
/// [`miss_rollback_read`] for it.
pub(crate) fn rollback_read_missed(account_id: &str, pk: &str, read: Stmt) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        let member = (account_id.to_owned(), pk.to_owned());
        if armed::with_hooks(|hooks| hooks.rollback_read_misses.remove(&member)) == Some(read) {
            return true;
        }
    }
    let _ = (account_id, pk, read);
    false
}

/// The fault the next rewrite lightweight transaction of `backup_arn` takes,
/// if a test armed one.
pub(crate) fn rewrite_write_fault(backup_arn: &str) -> Option<ProgressWriteFault> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .rewrite_write_faults
                .get_mut(backup_arn)
                .and_then(std::collections::VecDeque::pop_front)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = backup_arn;
        None
    }
}

/// The error a rewrite of `backup_arn` that reached `at` stops with, if a
/// test armed [`stop_rewrite`] there.
pub(crate) fn rewrite_stop(backup_arn: &str, at: RewriteStop) -> Result<(), StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        let armed_here = armed::with_hooks(|hooks| {
            if hooks.rewrite_stops.get(backup_arn) == Some(&at) {
                hooks.rewrite_stops.remove(backup_arn);
                true
            } else {
                false
            }
        });
        if armed_here {
            return Err(StorageError::Internal(format!(
                "test hook: the rewrite of {backup_arn} stopped at {at:?}"
            )));
        }
    }
    let _ = (backup_arn, at);
    Ok(())
}

/// The fault the next removal lightweight transaction of `backup_arn` takes,
/// if a test armed one.
pub(crate) fn forget_write_fault(backup_arn: &str) -> Option<ProgressWriteFault> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .forget_write_faults
                .get_mut(backup_arn)
                .and_then(std::collections::VecDeque::pop_front)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = backup_arn;
        None
    }
}

/// The error the next index-entry removal batch of `backup_arn` fails with,
/// if a test asked for one.
pub(crate) fn index_entry_removal_error(backup_arn: &str) -> Option<StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        let injected =
            armed::with_hooks(
                |hooks| match hooks.index_entry_removal_errors.get_mut(backup_arn) {
                    Some(left) if *left > 0 => {
                        *left -= 1;
                        true
                    }
                    _ => false,
                },
            );
        if injected {
            return Some(StorageError::Internal(
                "test hook: index entry removal failed before reaching the catalog".to_owned(),
            ));
        }
    }
    let _ = backup_arn;
    None
}

/// The fault the next insert lightweight transaction of `backup_arn` takes,
/// if a test armed one.
pub(crate) fn insert_write_fault(backup_arn: &str) -> Option<ProgressWriteFault> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .insert_write_faults
                .get_mut(backup_arn)
                .and_then(std::collections::VecDeque::pop_front)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = backup_arn;
        None
    }
}

/// The error the next index-entry batch of `backup_arn` fails with, if a
/// test asked for one.
pub(crate) fn index_entry_batch_error(backup_arn: &str) -> Option<StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        let injected =
            armed::with_hooks(
                |hooks| match hooks.index_entry_batch_errors.get_mut(backup_arn) {
                    Some(left) if *left > 0 => {
                        *left -= 1;
                        true
                    }
                    _ => false,
                },
            );
        if injected {
            return Some(StorageError::Internal(
                "test hook: index entry batch failed before reaching the catalog".to_owned(),
            ));
        }
    }
    let _ = backup_arn;
    None
}

/// Make the next `count` reads that follow a write in the account keyspace
/// `account_keyspace` fail as reads that no replica ran.
#[cfg(feature = "test-hooks")]
pub fn fail_reads_after_write(account_keyspace: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks
            .reads_after_write_failed
            .insert(account_keyspace.to_owned(), count);
    });
}

/// The error of a read after a write in `account_keyspace`, if a test armed
/// one: `Transient`, as `FromDbError::from_driver` maps a read that no replica
/// ran.
pub(crate) fn read_after_write_error(account_keyspace: &str) -> Option<StorageError> {
    #[cfg(feature = "test-hooks")]
    if armed::with_hooks(|hooks| take_loss(&mut hooks.reads_after_write_failed, account_keyspace)) {
        return Some(StorageError::Transient(
            "test hook: No nodes available in query plan!".to_owned(),
        ));
    }
    let _ = account_keyspace;
    None
}

/// The key of a GSI worker's pause: the engine's keyspace prefix and the
/// worker id, so a pause holds only the worker of the test that armed it.
#[cfg(feature = "test-hooks")]
fn gsi_worker_key(keyspace_prefix: &str, worker_id: u64) -> String {
    format!("{keyspace_prefix}/{worker_id}")
}

/// Arm a pause in GSI worker `worker_id` of the engine on `keyspace_prefix`,
/// after its next pass that applies nothing and before it waits for a wake.
/// The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_gsi_worker_before_wait(
    keyspace_prefix: &str,
    worker_id: u64,
) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks.gsi_worker_before_wait.insert(
            gsi_worker_key(keyspace_prefix, worker_id),
            std::sync::Arc::clone(&pause),
        );
    });
    pause
}

/// Arm a pause in the next write of `account_id` that stores a stream record
/// (a `PutItem`, `UpdateItem` or `DeleteItem`, a `TransactWriteItems`
/// mutation, or a TTL delete), after it took the record's sequence number and
/// before the batch that stores the record. A request write pauses in the
/// task that runs its batch, so a test can drop the request during the pause.
/// The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_stream_record_batch(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_stream_record_batch
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause for a stream record write of
/// `account_id`.
pub(crate) async fn before_stream_record_batch(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.before_stream_record_batch.remove(account_id))
    {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Arm a pause in the next TTL sweep of `account_id` that claims expired
/// work, after it took the REMOVE record's number and before the claim LWT.
/// The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_ttl_claim(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_ttl_claim
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Arm a pause in the next UpdateTable of `account_id`, after it read the row
/// and before it writes the `tables` row. The pause is taken once and then
/// disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_update_table_write(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_update_table_write
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause for the UpdateTable write of
/// `account_id`.
pub(crate) async fn before_update_table_write(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.before_update_table_write.remove(account_id))
    {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Arm a pause in the next UpdateTable of `account_id`, after its write of
/// the `tables` row applied. The pause is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_after_update_table_write(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_update_table_write
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause after the UpdateTable write of
/// `account_id`.
pub(crate) async fn after_update_table_write(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.after_update_table_write.remove(account_id))
    {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Hold here if a test armed a pause for a TTL claim of `account_id`.
pub(crate) async fn before_ttl_claim(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_ttl_claim.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Hold here if a test armed a pause for GSI worker `worker_id` of the
/// engine on `keyspace_prefix`.
pub(crate) async fn gsi_worker_before_wait(keyspace_prefix: &str, worker_id: u64) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| {
        hooks
            .gsi_worker_before_wait
            .remove(&gsi_worker_key(keyspace_prefix, worker_id))
    }) {
        pause.hold().await;
    }
    let _ = (keyspace_prefix, worker_id);
}

/// Arm a pause in the next GSI backfill of the table `table_id`, after the
/// index writes of a page, or of the rest of the partition the page ended
/// in, and before the read of the token that starts the next page. Taken
/// once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_backfill_token(table_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_backfill_token
            .insert(table_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause before the token read of a GSI
/// backfill of the table `table_id`.
pub(crate) async fn before_backfill_token(table_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_backfill_token.remove(table_id)) {
        pause.hold().await;
    }
    let _ = table_id;
}

/// The period the jobs of `account_id` heartbeat at.
pub(crate) fn heartbeat_interval(account_id: &str) -> Duration {
    #[cfg(feature = "test-hooks")]
    if let Some(interval) =
        armed::with_hooks(|hooks| hooks.heartbeat_interval.get(account_id).copied())
    {
        return interval;
    }
    let _ = account_id;
    extenddb_storage::backup_catalog::JOB_HEARTBEAT_INTERVAL
}

/// The `ReadTimeout` a read of `query` answers, if a test asked for one for a
/// data table the query names.
pub(crate) fn read_timeout(query: &str) -> Option<cdrs_tokio::error::Error> {
    #[cfg(feature = "test-hooks")]
    {
        let timed_out = armed::with_hooks(|hooks| {
            let (_, (after, count)) = hooks
                .read_timeouts
                .iter_mut()
                .find(|(table, _)| query.contains(table.as_str()))?;
            if *after > 0 {
                *after -= 1;
                None
            } else if *count > 0 {
                *count -= 1;
                Some(())
            } else {
                None
            }
        });
        if timed_out.is_some() {
            return Some(read_error(0x1200));
        }
    }
    let _ = query;
    None
}

/// A server error of `code`, `ReadTimeout` (0x1200) or `ReadFailure`
/// (0x1300), decoded from a reply body at `LOCAL_QUORUM` with no replica
/// answering.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn read_error(code: i32) -> cdrs_tokio::error::Error {
    use cdrs_tokio::frame::message_error::{ErrorBody, ErrorType};
    let body: &[u8] = if code == 0x1200 {
        &[0, 6, 0, 0, 0, 0, 0, 0, 0, 1, 0]
    } else {
        &[0, 6, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0]
    };
    let ty = ErrorType::from_cursor_with_code(
        &mut std::io::Cursor::new(body),
        code,
        cdrs_tokio::frame::Version::V4,
    )
    .expect("a read error body");
    cdrs_tokio::error::Error::Server {
        body: ErrorBody {
            message: format!("test hook: read error {code:#x}"),
            ty,
        },
        addr: ([127, 0, 0, 1], 9042).into(),
    }
}

/// The error the next heartbeat of a job of `account_id` fails with, if a
/// test asked for one.
pub(crate) fn heartbeat_error(account_id: &str) -> Option<StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        let injected =
            armed::with_hooks(|hooks| match hooks.heartbeat_errors.get_mut(account_id) {
                Some(left) if *left > 0 => {
                    *left -= 1;
                    true
                }
                _ => false,
            });
        if injected {
            return Some(StorageError::Internal(
                "test hook: heartbeat failed before reaching the catalog".to_owned(),
            ));
        }
    }
    let _ = account_id;
    None
}

/// Hold here if a test armed a pause for the PREPARE markers of `account_id`.
pub(crate) async fn before_prepare_marker(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_prepare_marker.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Hold here if a test armed a pause for the delete of `backup_arn`.
pub(crate) async fn before_delete_claim(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_delete_claim.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause for the rewrite of `backup_arn`.
pub(crate) async fn before_rewrite_write(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_rewrite_write.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause for the DELETED write of `backup_arn`.
pub(crate) async fn before_deleted_write(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_deleted_write.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause after the DELETING claim of
/// `backup_arn`.
pub(crate) async fn after_delete_claim(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.after_delete_claim.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause after the DELETED write of
/// `backup_arn`.
pub(crate) async fn after_deleted_write(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.after_deleted_write.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Pause the next release of a TTL claim on tables of `account_id`, which a
/// put or update makes after its batch. The pause is taken once and then
/// disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_ttl_release(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_ttl_release
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause before a TTL claim release on tables of
/// `account_id`.
pub(crate) async fn before_ttl_release(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_ttl_release.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Take every free permit of the releases that `engine` runs for dropped
/// requests (`HeldClaim` in `data/delete_item.rs`), as when that many are in
/// flight. The permits return when the guard drops.
#[cfg(feature = "test-hooks")]
pub fn take_ttl_release_permits(
    engine: &crate::engine::CassandraEngine,
) -> tokio::sync::OwnedSemaphorePermit {
    let permits = std::sync::Arc::clone(&engine.ttl_release_permits);
    let free = u32::try_from(permits.available_permits()).expect("the permits fit in u32");
    permits
        .try_acquire_many_owned(free)
        .expect("the permits are free")
}

/// Hold here if a test armed a pause for the tombstone removal of
/// `backup_arn`.
pub(crate) async fn before_tombstone_removal(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.before_tombstone_removal.remove(backup_arn))
    {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause for the abandoned-create fence of
/// `backup_arn`.
pub(crate) async fn before_abandoned_fence(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_abandoned_fence.remove(backup_arn))
    {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause for the takeover of restore target
/// `table_id`.
pub(crate) async fn before_restore_takeover(table_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_restore_takeover.remove(table_id)) {
        pause.hold().await;
    }
    let _ = table_id;
}

/// Hold here if a test armed a pause for the store-backed registration of a
/// restore of `backup_arn`.
pub(crate) async fn before_restore_registration(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.before_restore_registration.remove(backup_arn))
    {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Hold here if a test armed a pause for the takeover of `backup_arn`.
pub(crate) async fn before_takeover_write(backup_arn: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_takeover_write.remove(backup_arn)) {
        pause.hold().await;
    }
    let _ = backup_arn;
}

/// Make the next `maintenance_claim`'s `INSERT ... IF NOT EXISTS` lose its
/// answer: the statement runs and commits, and the caller sees
/// `WriteOutcome::Unknown`, as after a write timeout on the Paxos round. The
/// hook is taken once and then disarmed.
#[cfg(feature = "test-hooks")]
pub fn lose_next_maintenance_insert_answer() {
    armed::with_hooks(|hooks| hooks.lose_maintenance_insert_answer = true);
}

/// Arm a pause in every `maintenance_claim` takeover, between the read of
/// the stale row and the `UPDATE ... IF owner_generation = <old>`, so a test
/// can hold two takers there and release both: each signals `reached` and
/// waits for one `release`. Disarmed by [`clear_maintenance_takeover_pause`].
#[cfg(feature = "test-hooks")]
pub fn pause_before_maintenance_takeover() -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks.before_maintenance_takeover = Some(std::sync::Arc::clone(&pause));
    });
    pause
}

/// Disarm [`pause_before_maintenance_takeover`].
#[cfg(feature = "test-hooks")]
pub fn clear_maintenance_takeover_pause() {
    armed::with_hooks(|hooks| hooks.before_maintenance_takeover = None);
}

/// Hold here if a test armed the takeover pause.
pub(crate) async fn before_maintenance_takeover() {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_maintenance_takeover.clone()) {
        pause.hold().await;
    }
}

/// Whether a test asked for the maintenance claim insert's answer to be
/// lost ([`lose_next_maintenance_insert_answer`]); disarms the hook.
pub(crate) fn maintenance_insert_answer_lost() -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| std::mem::take(&mut hooks.lose_maintenance_insert_answer))
    }
    #[cfg(not(feature = "test-hooks"))]
    false
}

/// The number of items the store-backed `bulk_load` of jobs of `account_id`
/// applies before each progress write (the byte bound closes a batch
/// earlier). The production default is `RESTORE_BATCH_ITEMS`; a test may set
/// a small size with [`set_restore_batch_size`].
pub(crate) fn restore_batch_size(account_id: &str) -> usize {
    #[cfg(feature = "test-hooks")]
    if let Some(size) = armed::with_hooks(|hooks| hooks.restore_batch_size.get(account_id).copied())
    {
        return size;
    }
    let _ = account_id;
    crate::restore_engine::RESTORE_BATCH_ITEMS
}

/// The fault the next progress lightweight transaction of a job of
/// `account_id` takes, if a test armed one.
pub(crate) fn progress_write_fault(account_id: &str) -> Option<ProgressWriteFault> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .progress_write_faults
                .get_mut(account_id)
                .and_then(std::collections::VecDeque::pop_front)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        None
    }
}

/// Make the next `count` writes of `update_item_impl` on tables of
/// `account_id` report a lost version check without running the write, so a
/// test can make a call lose every attempt.
#[cfg(feature = "test-hooks")]
pub fn lose_update_item_writes(account_id: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks
            .update_item_lost_writes
            .insert(account_id.to_owned(), count);
    });
}

/// Make the next `count` TTL claims of `update_item_impl` on tables of
/// `account_id` report a held claim without running the claim.
#[cfg(feature = "test-hooks")]
pub fn lose_update_item_claims(account_id: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks
            .update_item_lost_claims
            .insert(account_id.to_owned(), count);
    });
}

/// Record the window of every retry sleep of `update_item_impl`,
/// `put_item_impl` and `delete_item_impl` on tables of `account_id`, and skip
/// the sleeps, until [`take_update_item_sleeps`].
#[cfg(feature = "test-hooks")]
pub fn record_update_item_sleeps(account_id: &str) {
    armed::with_hooks(|hooks| {
        hooks
            .update_item_sleeps
            .insert(account_id.to_owned(), Vec::new());
    });
}

/// The windows, in milliseconds and in order, that
/// [`record_update_item_sleeps`] recorded for `account_id`. Disarms the
/// record.
#[cfg(feature = "test-hooks")]
pub fn take_update_item_sleeps(account_id: &str) -> Vec<u64> {
    armed::with_hooks(|hooks| {
        hooks
            .update_item_sleeps
            .remove(account_id)
            .unwrap_or_default()
    })
}

/// Stamp the claimed batch of every `update_item_impl`, `put_item_impl` and
/// `delete_item_impl` call on tables of `account_id`, and the start time of
/// every `transact_write_items_impl` call in the account, `lead_micros` ahead
/// of the clock reading it pins (behind it when negative), until
/// [`clear_update_item_losses`].
#[cfg(feature = "test-hooks")]
pub fn lead_update_item_timestamps(account_id: &str, lead_micros: i64) {
    armed::with_hooks(|hooks| {
        hooks
            .update_item_timestamp_lead
            .insert(account_id.to_owned(), lead_micros);
    });
}

/// Pause the next claimed write on tables of `account_id` right after it
/// pins its mutation timestamp: a put or update before its batch, a delete
/// before it reads the row's write times. A test takes the claim away in the
/// gap, as its expiry would, and lets another writer in. Taken once, then
/// disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_after_ttl_claim(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_ttl_claim
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause after the TTL claim of a write on
/// tables of `account_id`.
pub(crate) async fn after_ttl_claim(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.after_ttl_claim.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Disarm the lost writes, lost claims and timestamp lead armed for
/// `account_id`.
#[cfg(feature = "test-hooks")]
pub fn clear_update_item_losses(account_id: &str) {
    armed::with_hooks(|hooks| {
        hooks.update_item_lost_writes.remove(account_id);
        hooks.update_item_lost_claims.remove(account_id);
        hooks.update_item_timestamp_lead.remove(account_id);
    });
}

/// Whether a test asked for the next write of `update_item_impl` on
/// `account_id` to be lost; takes one of the armed losses.
pub(crate) fn update_item_write_lost(account_id: &str) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| take_loss(&mut hooks.update_item_lost_writes, account_id))
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        false
    }
}

/// Whether a test asked for the next TTL claim of `update_item_impl` on
/// `account_id` to be lost; takes one of the armed losses.
pub(crate) fn update_item_claim_lost(account_id: &str) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| take_loss(&mut hooks.update_item_lost_claims, account_id))
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        false
    }
}

#[cfg(feature = "test-hooks")]
fn take_loss(losses: &mut std::collections::HashMap<String, usize>, account_id: &str) -> bool {
    match losses.get_mut(account_id) {
        Some(left) if *left > 0 => {
            *left -= 1;
            true
        }
        _ => false,
    }
}

/// The microseconds a test asked `update_item_impl`, `put_item_impl` and
/// `delete_item_impl` on `account_id` to add to the timestamp they pin for
/// their claimed batch, and `transact_write_items_impl` to its start time; 0
/// when none is armed.
pub(crate) fn update_item_timestamp_lead_micros(account_id: &str) -> i64 {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .update_item_timestamp_lead
                .get(account_id)
                .copied()
                .unwrap_or(0)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        0
    }
}

/// Whether the sleep of `window_ms` of `update_item_impl` on `account_id` is
/// skipped because a test records the windows; records the window.
pub(crate) fn update_item_sleep_skipped(account_id: &str, window_ms: u64) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| match hooks.update_item_sleeps.get_mut(account_id) {
            Some(windows) => {
                windows.push(window_ms);
                true
            }
            None => false,
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = (account_id, window_ms);
        false
    }
}

/// Make the next base-row lightweight transactions of `occ_write` on tables
/// of `account_id` lose their answer, one fault per send in the order given:
/// [`ProgressWriteFault::Landed`] runs the statement and drops its answer,
/// [`ProgressWriteFault::Lost`] does not run it, and
/// [`ProgressWriteFault::Late`] runs it after the next send or read of the
/// same write. Sends after the last fault run as usual.
#[cfg(feature = "test-hooks")]
pub fn fail_occ_writes(account_id: &str, faults: &[ProgressWriteFault]) {
    armed::with_hooks(|hooks| {
        hooks
            .occ_write_faults
            .insert(account_id.to_owned(), faults.iter().copied().collect());
    });
}

/// The fault the next base-row lightweight transaction of `occ_write` on
/// `account_id` takes, if a test armed one.
pub(crate) fn occ_write_fault(account_id: &str) -> Option<ProgressWriteFault> {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| {
            hooks
                .occ_write_faults
                .get_mut(account_id)
                .and_then(std::collections::VecDeque::pop_front)
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        None
    }
}

/// Arm a pause in the next `occ_write` on `account_id` that loses an answer,
/// after the lost answer, or after a resend that a held row refused, and
/// before the statement is sent again. Taken once, at the first of these,
/// then disarmed; arm it again for the second.
#[cfg(feature = "test-hooks")]
pub fn pause_after_occ_write_lost_answer(account_id: &str) -> std::sync::Arc<Pause> {
    let pause = std::sync::Arc::new(Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .after_occ_write_lost_answer
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed [`pause_after_occ_write_lost_answer`] for
/// `account_id`.
pub(crate) async fn after_occ_write_lost_answer(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.after_occ_write_lost_answer.remove(account_id))
    {
        pause.hold().await;
    }
    let _ = account_id;
}
pub mod transact_prepared;
