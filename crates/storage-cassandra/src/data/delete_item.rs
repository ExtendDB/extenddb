// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `delete_item` implementation for the Cassandra backend.

use crate::cassandra_util::PolicySession as _;
use cdrs_tokio::types::IntoRustByName;
use extenddb_core::expression::{Expr, ExpressionMaps};
use extenddb_core::types::{Item, TableKeyInfo};
use extenddb_storage::StreamCapture;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, parse_sk, sk_column, sk_info};

use super::ddl::data_table_name;
use super::index::fetch_indexes_for_table;
use super::{json_to_item, query_with_pk_sk};
use crate::CassandraEngine;
use crate::cassandra_util::{Stmt, batch};
use crate::stream_util::stream_record_statement;

/// Lifetime of the base-row claim an ordinary request holds while it commits
/// its logged batch. A request that is suspended for longer than this loses
/// its claim; `mutation_timestamp` is pinned immediately after the claim is
/// taken, so a resumed request's cells lose to anything a later owner commits
/// via Paxos (its item cells can still beat the older stored image, which is
/// why `EFFECTS_APPLYING` recovery fences on the owner rather than the image).
pub(crate) const TTL_REQUEST_CLAIM_SECONDS: u32 = 120;

/// Lifetime of the base-row claim the expiration worker holds across its
/// deletion phases. This is bounded on purpose: `delete_ttl_base_exact`
/// conditions on both the work UUID *and* the exact item image, so an expired
/// claim can never let stale work delete a renewed item. An unbounded claim,
/// by contrast, blocks every write to the key forever if the queue row that
/// drives recovery is lost.
pub(crate) const TTL_WORK_CLAIM_SECONDS: u32 = 900;

/// Bounded retries of a PutItem or DeleteItem that loses its OCC race or its
/// base-row claim, so jittered attempts turn a client-visible conflict back
/// into ordinary last-writer-wins. A put or update on a TTL table holds its
/// claim for one logged batch and one Paxos release (#1541), so a hot item
/// takes more attempts than one batch did (ADR-0020). The 20 sleeps add up
/// to at most 3,836 ms.
pub(crate) const TTL_CLAIM_MAX_RETRIES: u32 = 20;
const TTL_CLAIM_BASE_DELAY_MS: u64 = 4;
const TTL_CLAIM_EXP_CAP: u32 = 6;

/// The window, in milliseconds, that the retry after zero-based attempt
/// `attempt` sleeps below: 4 ms doubling to a cap of 256 ms.
pub(crate) fn ttl_claim_window_ms(attempt: u32) -> u64 {
    TTL_CLAIM_BASE_DELAY_MS * (1u64 << attempt.min(TTL_CLAIM_EXP_CAP))
}

/// Sleep a random time below `window_ms`.
async fn sleep_below(window_ms: u64) {
    let sleep_ms = rand::random::<u64>() % window_ms.max(1);
    tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
}

/// Sleep for a jittered, exponentially widening window before retrying a
/// contended claim.
pub(crate) async fn ttl_claim_backoff(attempt: u32) {
    sleep_below(ttl_claim_window_ms(attempt)).await;
}

/// The error a single-item write reports when another owner holds the base row.
///
/// On a TTL-enabled table `prepared_txn_id` is ambiguous: it may be a two-phase
/// commit prepare, another ordinary writer's claim, or the expiration worker's
/// claim. All three are short-lived, so the write reports the retryable
/// [`StorageError::TransactionConflict`] and the retry wrappers re-read and try
/// again. Only after those retries is the conflict surfaced, as DynamoDB's
/// `TransactionConflictException` (RFC-0003 §4.3).
///
/// Without TTL the only possible owner is a real transaction, and the existing
/// `TransactionCanceledException` behaviour is preserved.
pub(crate) fn concurrent_owner_error(ttl_enabled: bool) -> StorageError {
    if ttl_enabled {
        return StorageError::TransactionConflict(
            "Item is being modified by a concurrent operation".to_owned(),
        );
    }
    StorageError::TransactionCanceled(vec![extenddb_core::types::CancellationReason {
        code: "TransactionConflict".to_owned(),
        message: Some("Item is being modified by a concurrent transaction".to_owned()),
        item: None,
    }])
}

/// The times, in microseconds, at which a claimed delete removes the cells of
/// its base row (`claimed_row_times`).
///
/// The delete leaves the claim columns to the conditional release, so its
/// tombstones cover no claim a later writer takes (#1585). Every write this
/// version makes to the row is stamped with a Paxos ballot, a claimed put's
/// or update's batch with its claim's (`data::claim_time`), so the item's
/// tombstones go at the later of the cells' write times and this request's
/// own claim's ballot. A put or update that stalled past its claim writes at
/// its claim's ballot, below this request's, and stays deleted. A later
/// claim's ballot is above this request's, so no later write lands below the
/// tombstones, whatever the host's clock reads.
struct ClaimedRowTimes {
    /// The latest of the write times of `item_data` and `version` and the
    /// claim's ballot; none when the row holds neither cell.
    item: Option<i64>,
    /// The write time of `created_to_prepare`. Only transactions write it, at
    /// their Paxos ballot, so it is below this request's claim. A row that a
    /// transaction created has a row marker no newer than it.
    marker: Option<i64>,
    /// The write time of `partition_max_delete_timestamp` on a table without
    /// a sort key, where it is a column of the row.
    partition_delete: Option<i64>,
    /// The write time of this request's claim: the claim's Paxos ballot.
    claim: Option<i64>,
}

impl ClaimedRowTimes {
    /// Add the base row's deletes to `batch`. `table` is `keyspace.table`,
    /// `key` the WHERE clause that `values` bind.
    fn delete_base_row(
        &self,
        mut batch: cdrs_tokio::query::BatchQueryBuilder,
        table: &str,
        key: &str,
        values: &cdrs_tokio::query::QueryValues,
    ) -> cdrs_tokio::query::BatchQueryBuilder {
        let deletes = [
            ("item_data, version", self.item),
            ("partition_max_delete_timestamp", self.partition_delete),
            ("", self.marker),
        ];
        for (cells, at) in deletes {
            if let Some(at) = at {
                batch = batch.add_query(
                    format!("DELETE {cells} FROM {table} USING TIMESTAMP {at} WHERE {key}"),
                    values.clone(),
                );
            }
        }
        batch
    }

    /// The write timestamp of the rest of the batch: index tombstones carry
    /// their own, and the queue entries and stream record take this one, no
    /// lower than the claim's ballot, so they land above the entries a claimed
    /// put or update wrote at its own claim's ballot.
    fn batch_at(&self, pinned: i64) -> i64 {
        self.item.or(self.claim).unwrap_or(pinned)
    }

    /// Hold the claim until the coordinator's clock has passed the time the
    /// item's cells are deleted at, when that time is above the claim's
    /// ballot, and at most `AHEAD_WARNING_MICROS`. Only a cell that an earlier
    /// version of ExtendDB wrote at the application clock can sit above the
    /// ballot; every other write is stamped with a ballot below this
    /// request's claim, and the tombstones then sit at the ballot and need no
    /// wait. The wait counts from `pinned_at`, the instant the request pinned
    /// its time after the claim answered. Without the wait, a Paxos write
    /// after the release could land below such a tombstone and stay hidden.
    async fn wait_for_coordinator(&self, pinned_at: tokio::time::Instant) {
        if let (Some(item), Some(claim)) = (self.item, self.claim)
            && item > claim
        {
            let wait = item - claim + 1_000;
            static LAST_WARNED: std::sync::atomic::AtomicI64 =
                std::sync::atomic::AtomicI64::new(i64::MIN);
            if wait > super::version::AHEAD_WARNING_MICROS
                && super::version::once_a_minute(&LAST_WARNED, super::version::now_micros())
            {
                tracing::warn!(
                    ahead_micros = item - claim,
                    "a claimed delete's tombstones are more than 1 s ahead of its claim's ballot; \
                     it releases the claim after 1 s, and a transaction that follows can stay hidden"
                );
            }
            let wait = wait.min(super::version::AHEAD_WARNING_MICROS);
            tokio::time::sleep_until(
                pinned_at + std::time::Duration::from_micros(wait.unsigned_abs()),
            )
            .await;
        }
    }
}

/// The base-row claim of a claimed write, until the write releases it. A
/// request that is dropped while the guard holds the claim, as when its
/// client gives up, releases a claim it took itself in a task of its own, so
/// the claim does not hold the key until it expires (#1632). The task holds
/// one of the engine's `ttl_release_permits` and waits at most 10 s for the
/// release. A drop leaves a claim that the caller passed in to the caller.
///
/// A delete makes the guard when its claim answers, and runs its batch in the
/// task of [`Self::commit`]. A put or update runs its batch on the request, so
/// it makes the guard only after the batch answers. A request dropped while
/// its batch is in flight may have sent the batch already, and a release that
/// reached Cassandra before it would let the next writer claim the image that
/// the batch replaces. That request keeps the claim until the claim expires.
struct HeldClaim {
    engine: CassandraEngine,
    key_info: TableKeyInfo,
    /// The key attributes of the item.
    key: Item,
    claim: Option<uuid::Uuid>,
    /// This request took the claim, so a drop releases it.
    taken_here: bool,
}

impl HeldClaim {
    /// Release the claim now. The guard keeps the claim until the release
    /// answers, so a drop during the release releases it again, which does
    /// not apply once the first release did. A drop after this releases
    /// nothing.
    async fn release(&mut self) {
        self.engine
            .release_ttl_mutation_claim(&self.key_info, &self.key, self.claim)
            .await;
        self.claim = None;
    }

    /// Run the delete's batch, wait out its tombstones and release the claim
    /// in a task of its own, which the request awaits. A client that gives up
    /// drops the request and not the task. The task holds the stream number of
    /// the batch's record until the batch returns.
    async fn commit(
        mut self,
        batch: cdrs_tokio::query::QueryBatch,
        times: ClaimedRowTimes,
        pinned_at: tokio::time::Instant,
        unstored: Option<crate::stream_util::UnstoredSequence>,
    ) -> Result<(), StorageError> {
        let written = tokio::spawn(async move {
            let written = crate::stream_util::run_record_batches(
                &self.engine.session,
                vec![batch],
                unstored,
                &self.key_info.account_id,
            )
            .await;
            // A batch that timed out can still land, so it waits too.
            times.wait_for_coordinator(pinned_at).await;
            self.release().await;
            written.map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|written| written);
        written.map_err(|error| StorageError::Internal(format!("Batch execution: {error}")))
    }
}

impl Drop for HeldClaim {
    fn drop(&mut self) {
        // Drop cannot await. With no runtime to run the release on, or no
        // free permit in `ttl_release_permits`, the claim expires.
        let (true, Some(claim), Ok(runtime)) = (
            self.taken_here,
            self.claim.take(),
            tokio::runtime::Handle::try_current(),
        ) else {
            return;
        };
        let Ok(permit) = self.engine.ttl_release_permits.clone().try_acquire_owned() else {
            return;
        };
        let (engine, key_info, key) =
            (self.engine.clone(), self.key_info.clone(), self.key.clone());
        runtime.spawn(async move {
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                engine.release_ttl_mutation_claim(&key_info, &key, Some(claim)),
            )
            .await;
            drop(permit);
        });
    }
}

impl CassandraEngine {
    /// Implementation of `DataEngine::delete_item`.
    ///
    /// On a TTL-enabled table the base-row claim can be lost to a concurrent
    /// writer. That is ordinary contention, not a client error, so the whole
    /// read-claim-commit sequence is retried against a freshly read image
    /// before the conflict is surfaced.
    pub(crate) async fn delete_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<Option<Item>, StorageError> {
        // The system delay, read at most once for all attempts.
        let sys_delay_read = tokio::sync::OnceCell::new();
        for attempt in 0..=TTL_CLAIM_MAX_RETRIES {
            match self
                .delete_item_impl_inner(
                    key_info,
                    key,
                    return_old,
                    condition,
                    maps,
                    stream,
                    None,
                    None,
                    &sys_delay_read,
                )
                .await
            {
                Err(StorageError::TransactionConflict(message))
                    if attempt == TTL_CLAIM_MAX_RETRIES =>
                {
                    return Err(StorageError::TransactionConflict(message));
                }
                Err(StorageError::TransactionConflict(_)) => {
                    super::update_item::occ_backoff(&key_info.account_id, attempt).await;
                }
                other => return other,
            }
        }
        unreachable!("loop returns on the final attempt")
    }

    /// Take the exact base-row claim that serializes an ordinary write against
    /// TTL expiration of the same item.
    ///
    /// Returns [`StorageError::TransactionConflict`] when the claim is already
    /// held or the image moved under us. That maps to DynamoDB's
    /// `TransactionConflictException` (RFC-0003 §4.3) rather than
    /// `TransactionCanceledException`, which single-item writes do not have.
    /// Callers own the retry, because a moved image invalidates the batch they
    /// have already built and they must re-read to rebuild it.
    #[doc(hidden)]
    pub async fn acquire_ttl_mutation_claim(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        expected_item: Option<&Item>,
    ) -> Result<Option<uuid::Uuid>, StorageError> {
        let claim = uuid::Uuid::new_v4();
        let applied = match expected_item {
            Some(expected_item) => {
                self.claim_ttl_item(
                    key_info,
                    key,
                    expected_item,
                    claim,
                    Some(TTL_REQUEST_CLAIM_SECONDS),
                )
                .await?
            }
            None => {
                self.claim_absent_ttl_item(key_info, key, claim, Some(TTL_REQUEST_CLAIM_SECONDS))
                    .await?
            }
        };
        if applied {
            Ok(Some(claim))
        } else {
            Err(StorageError::TransactionConflict(
                "Item is being modified by a concurrent operation".to_owned(),
            ))
        }
    }

    /// Release an exact claim. Retried once, because a dropped release makes
    /// the key unwritable until the claim's TTL expires.
    #[doc(hidden)]
    pub async fn release_ttl_mutation_claim(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        claim: Option<uuid::Uuid>,
    ) {
        let Some(claim) = claim else { return };
        if self.release_ttl_claim(key_info, key, claim).await.is_ok() {
            return;
        }
        if let Err(error) = self.release_ttl_claim(key_info, key, claim).await {
            tracing::warn!(
                table = %key_info.table_name,
                "TTL claim release failed; the key is unwritable for up to {TTL_REQUEST_CLAIM_SECONDS}s: {error}"
            );
        }
    }
    /// Release the claim a put or update took on the item `key` names, after
    /// its batch answered. The guard holds the claim from before the release,
    /// so a request dropped during the release releases it in a task of its
    /// own.
    pub(crate) async fn release_taken_ttl_claim(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        claim: Option<uuid::Uuid>,
    ) {
        if claim.is_none() {
            return;
        }
        let mut held = HeldClaim {
            engine: self.clone(),
            key_info: key_info.clone(),
            key: extenddb_core::types::extract_key(key, &key_info.key_schema),
            claim,
            taken_here: true,
        };
        crate::test_hooks::before_ttl_release(&key_info.account_id).await;
        held.release().await;
    }

    /// The transaction and TTL paths both need to drive a delete with an
    /// explicitly permitted owner and an expected image, so this carries more
    /// parameters than the lint allows.
    #[allow(clippy::too_many_arguments)]
    async fn delete_item_impl_inner(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
        allowed_prepared_txn_id: Option<uuid::Uuid>,
        expected_claimed_item: Option<&Item>,
        sys_delay_read: &tokio::sync::OnceCell<u64>,
    ) -> Result<Option<Item>, StorageError> {
        // Taken before the read: a write whose version is at or above it began
        // after this delete did (`item_present_serial`).
        let started = super::version::now_micros();
        let data_keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = data_table_name(&key_info.table_id);

        let pk_text = composite_pk_to_text(key, &key_info.key_schema)?;

        let catalog_keyspace = self.catalog_keyspace();
        // Both are catalog reads with no data dependency; overlap them.
        let (indexes, ttl_config) = futures::try_join!(
            fetch_indexes_for_table(&key_info.table_id, &self.session, &catalog_keyspace),
            self.ttl_config_for_table(&key_info.account_id, &key_info.table_name),
        )?;
        // Read live, once per write call however often it retries, and only
        // when some GSI follows the system setting.
        let sys_delay = self.system_index_delay_once(&indexes, sys_delay_read).await;

        if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            // Table has sort key
            let sk_value = key
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);

            // Always read to check prepared_txn_id for transaction conflict detection.
            let select_query = format!(
                "SELECT item_data, version, prepared_txn_id FROM {data_keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ?"
            );

            let old_result = query_with_pk_sk(
                &self.session,
                &select_query,
                Stmt::Read,
                pk_text.as_ref(),
                &sk,
            )
            .await?;

            let body = old_result
                .response_body()
                .map_err(|e| StorageError::Internal(format!("Parse response: {e}")))?;

            let (old_item_opt, version, prepared_txn_id_opt) = if let Some(rows) = body.into_rows()
            {
                if let Some(row) = rows.into_iter().next() {
                    let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
                    let version: Option<i64> = row.get_by_name("version").ok().flatten();
                    let prepared_txn_id: Option<uuid::Uuid> =
                        row.get_by_name("prepared_txn_id").ok().flatten();
                    (
                        item_data.map(json_to_item).transpose()?,
                        version,
                        prepared_txn_id,
                    )
                } else {
                    (None, None, None)
                }
            } else {
                (None, None, None)
            };

            if let Some(expected_item) = expected_claimed_item {
                if prepared_txn_id_opt != allowed_prepared_txn_id
                    || old_item_opt.as_ref() != Some(expected_item)
                {
                    return Err(StorageError::ConditionFailed(old_item_opt));
                }
            } else if prepared_txn_id_opt.is_some() {
                return Err(concurrent_owner_error(ttl_config.is_some()));
            }

            // Evaluate condition against existing item (or empty if doesn't exist)
            if condition.is_some() {
                let condition_item = if let Some(ref existing) = old_item_opt {
                    existing
                } else {
                    &std::collections::BTreeMap::new()
                };
                match super::check_condition(condition, condition_item, maps) {
                    Ok(()) => {}
                    Err(StorageError::ConditionFailed(_)) => {
                        return Err(StorageError::ConditionFailed(old_item_opt));
                    }
                    Err(e) => return Err(e),
                }

                // If condition passed but no item exists, nothing to delete
                if old_item_opt.is_none() {
                    return Ok(None);
                }
            }

            let ttl_claim = if allowed_prepared_txn_id.is_some() {
                allowed_prepared_txn_id
            } else if ttl_config.is_some() {
                crate::test_hooks::claim_clock::before_delete_claim(&key_info.account_id).await;
                self.acquire_ttl_mutation_claim(key_info, key, old_item_opt.as_ref())
                    .await?
            } else {
                // Ordinary delete without TTL: the OCC LWT deletes the row only
                // if it is still at the version this request read, so the delete
                // and any concurrent write to the key commit in one order and the
                // index rows written afterwards carry that order (`data::version`).
                // Deleting an absent item writes nothing.
                let Some(old_item) = old_item_opt else {
                    // The read above is at LOCAL_QUORUM. It sees every write that
                    // was acknowledged before it, but not an LWT whose Paxos round
                    // is still in progress, so it can read as absent. The fence
                    // catches a stale image but not a stale
                    // absence, so the absence is confirmed at LOCAL_SERIAL
                    // before the delete answers without writing. An item found
                    // there that a write stored before this delete began is
                    // retried from a fresh read, as a lost race is; one whose
                    // version was read after it began is a concurrent write,
                    // which the delete is ordered before.
                    if self
                        .item_present_serial(
                            &data_keyspace,
                            &ddb_table,
                            &pk_text,
                            Some((&sk, sk_col)),
                            started,
                        )
                        .await?
                    {
                        return Err(StorageError::TransactionConflict(
                            "delete_item read a stale absence (sort key)".to_owned(),
                        ));
                    }
                    return Ok(None);
                };
                // Taken from the version read above, before the fence, so a
                // create of this key that commits after the delete stamps its
                // index rows above these tombstones (`version::delete_stamp`).
                let stamp = super::version::delete_stamp(version)?;
                self.update_partition_max_delete_timestamp_at(
                    &data_keyspace,
                    &ddb_table,
                    &pk_text,
                    super::claim_time::host_clock(&key_info.account_id) / 1_000,
                )
                .await?;
                let fence_cql = format!(
                    "DELETE FROM {data_keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ? \
                     IF version = ? AND prepared_txn_id = null"
                );
                let fence_applied = self
                    .occ_delete_lwt(&fence_cql, pk_text.as_ref(), Some(&sk), version)
                    .await?;
                if !fence_applied {
                    // The row moved between the read and the fence. Re-read and
                    // re-evaluate (including any condition) rather than answer
                    // from the stale image.
                    return Err(StorageError::TransactionConflict(
                        "delete_item lost OCC race (sort key)".to_owned(),
                    ));
                }
                if !indexes.is_empty() || stream.is_some() {
                    self.delete_item_secondary_effects(
                        &data_keyspace,
                        key_info,
                        &indexes,
                        Some(&old_item),
                        stream,
                        sys_delay,
                        stamp,
                    )
                    .await?;
                }
                return Ok(if return_old { Some(old_item) } else { None });
            };
            let mutation_timestamp = chrono::Utc::now().timestamp_micros()
                + crate::test_hooks::update_item_timestamp_lead_micros(&key_info.account_id);
            let pinned_at = tokio::time::Instant::now();
            let mut held = HeldClaim {
                engine: self.clone(),
                key_info: key_info.clone(),
                key: key.clone(),
                claim: ttl_claim,
                taken_here: allowed_prepared_txn_id.is_none(),
            };
            crate::test_hooks::after_ttl_claim(&key_info.account_id).await;

            // Delete the item (with index updates if needed).
            let delete_cql =
                format!("DELETE FROM {data_keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ?");

            // Update partition_max_delete_timestamp before the batch (must precede delete).
            if old_item_opt.is_some()
                && let Err(error) = self
                    .update_partition_max_delete_timestamp_at(
                        &data_keyspace,
                        &ddb_table,
                        &pk_text,
                        mutation_timestamp / 1_000,
                    )
                    .await
            {
                held.release().await;
                return Err(error);
            }

            let (stream_stmt, stream_unstored) = old_item_opt
                .as_ref()
                .and_then(|_| {
                    stream.and_then(|cap| {
                        stream_record_statement(
                            &data_keyspace,
                            &key_info.table_id,
                            key_info,
                            old_item_opt.as_ref(),
                            None,
                            cap,
                            &self.hlc,
                            self.stream_retention_seconds,
                        )
                    })
                })
                .unzip();

            if indexes.is_empty()
                && stream_stmt.is_none()
                && ttl_config.is_none()
                && ttl_claim.is_none()
            {
                query_with_pk_sk(
                    &self.session,
                    &delete_cql,
                    Stmt::Write,
                    pk_text.as_ref(),
                    &sk,
                )
                .await?;
            } else {
                use super::index::sk_to_value;
                let delete_qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                    sk_to_value(&sk),
                ]);
                // Only a claimed row reaches this batch (an unclaimed delete
                // took the fence above). The base row's deletes carry their own
                // timestamps and the rest of the batch the claim's ballot or
                // later (`ClaimedRowTimes`). The index tombstones carry the
                // host clock reading pinned after the claim, as on main: with
                // the hosts' clocks in step it is above the index rows of a
                // write that landed between the delete's read and its claim.
                // The queue entries carry the version-domain stamp for the
                // worker.
                let delete_stamp =
                    match super::version::next_row_version_at(version, mutation_timestamp) {
                        Ok(stamp) => stamp,
                        Err(error) => {
                            held.release().await;
                            return Err(error);
                        }
                    };
                let times = match self
                    .claimed_row_times(
                        &data_keyspace,
                        &ddb_table,
                        &pk_text,
                        Some((&sk, sk_col)),
                        ttl_claim,
                    )
                    .await
                {
                    Ok(times) => times,
                    Err(error) => {
                        held.release().await;
                        return Err(error);
                    }
                };
                let mut batch = times.delete_base_row(
                    batch().with_timestamp(times.batch_at(mutation_timestamp)),
                    &format!("{data_keyspace}.{ddb_table}"),
                    &format!("pk = ? AND {sk_col} = ?"),
                    &delete_qv,
                );

                if !indexes.is_empty()
                    && let Err(error) = super::index::sync_indexes_at(
                        &mut batch,
                        &data_keyspace,
                        &key_info.key_schema,
                        &key_info.attribute_definitions,
                        &indexes,
                        old_item_opt.as_ref(),
                        None,
                        sys_delay,
                        Some(mutation_timestamp),
                    )
                {
                    held.release().await;
                    return Err(error);
                }

                let async_enqueued = if indexes.is_empty() {
                    0
                } else {
                    match super::index::enqueue_async_indexes(
                        &self.session,
                        &mut batch,
                        &data_keyspace,
                        key_info,
                        &indexes,
                        old_item_opt.as_ref(),
                        None,
                        sys_delay,
                        delete_stamp,
                    )
                    .await
                    {
                        Ok(enqueued) => enqueued,
                        Err(error) => {
                            held.release().await;
                            return Err(error);
                        }
                    }
                };

                if let Some(config) = ttl_config.as_ref()
                    && let Err(error) = super::ttl::add_ttl_queue_mutations(
                        &mut batch,
                        &data_keyspace,
                        key_info,
                        &config.attribute,
                        config.generation,
                        old_item_opt.as_ref(),
                        None,
                    )
                {
                    held.release().await;
                    return Err(error);
                }

                if let Some(stmt) = stream_stmt {
                    batch =
                        batch.add_query(stmt, cdrs_tokio::query::QueryValues::SimpleValues(vec![]));
                }

                let built = match batch.build() {
                    Ok(built) => built,
                    Err(error) => {
                        held.release().await;
                        return Err(StorageError::Internal(error.to_string()));
                    }
                };
                held.commit(built, times, pinned_at, stream_unstored)
                    .await?;

                if async_enqueued > 0 {
                    self.gsi_queue.notify_workers();
                }
            }

            Ok(if return_old { old_item_opt } else { None })
        } else {
            // Table has only partition key

            // Always read to check prepared_txn_id for transaction conflict detection
            let select_query = format!(
                "SELECT item_data, version, prepared_txn_id FROM {data_keyspace}.{ddb_table} WHERE pk = ?"
            );

            let row = crate::cassandra_util::query_optional(
                &self.session,
                &select_query,
                cdrs_tokio::query_values!(pk_text.as_str()),
                "delete_item",
            )
            .await?;

            let (old_item_opt, version, prepared_txn_id_opt) = if let Some(row) = row {
                let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
                let version: Option<i64> = row.get_by_name("version").ok().flatten();
                let prepared_txn_id: Option<uuid::Uuid> =
                    row.get_by_name("prepared_txn_id").ok().flatten();
                (
                    item_data.map(json_to_item).transpose()?,
                    version,
                    prepared_txn_id,
                )
            } else {
                (None, None, None)
            };

            if let Some(expected_item) = expected_claimed_item {
                if prepared_txn_id_opt != allowed_prepared_txn_id
                    || old_item_opt.as_ref() != Some(expected_item)
                {
                    return Err(StorageError::ConditionFailed(old_item_opt));
                }
            } else if prepared_txn_id_opt.is_some() {
                return Err(concurrent_owner_error(ttl_config.is_some()));
            }

            // Evaluate condition against existing item (or empty if doesn't exist)
            if condition.is_some() {
                let condition_item = if let Some(ref existing) = old_item_opt {
                    existing
                } else {
                    &std::collections::BTreeMap::new()
                };
                match super::check_condition(condition, condition_item, maps) {
                    Ok(()) => {}
                    Err(StorageError::ConditionFailed(_)) => {
                        return Err(StorageError::ConditionFailed(old_item_opt));
                    }
                    Err(e) => return Err(e),
                }

                // If condition passed but no item exists, nothing to delete
                if old_item_opt.is_none() {
                    return Ok(None);
                }
            }

            let ttl_claim = if allowed_prepared_txn_id.is_some() {
                allowed_prepared_txn_id
            } else if ttl_config.is_some() {
                crate::test_hooks::claim_clock::before_delete_claim(&key_info.account_id).await;
                self.acquire_ttl_mutation_claim(key_info, key, old_item_opt.as_ref())
                    .await?
            } else {
                // Ordinary delete without TTL: see the sort-key variant above.
                let Some(old_item) = old_item_opt else {
                    // The read above is at LOCAL_QUORUM. It sees every write that
                    // was acknowledged before it, but not an LWT whose Paxos round
                    // is still in progress, so it can read as absent. The fence
                    // catches a stale image but not a stale
                    // absence, so the absence is confirmed at LOCAL_SERIAL
                    // before the delete answers without writing. An item found
                    // there that a write stored before this delete began is
                    // retried from a fresh read, as a lost race is; one whose
                    // version was read after it began is a concurrent write,
                    // which the delete is ordered before.
                    if self
                        .item_present_serial(&data_keyspace, &ddb_table, &pk_text, None, started)
                        .await?
                    {
                        return Err(StorageError::TransactionConflict(
                            "delete_item read a stale absence (pk only)".to_owned(),
                        ));
                    }
                    return Ok(None);
                };
                let stamp = super::version::delete_stamp(version)?;
                self.update_partition_max_delete_timestamp_at(
                    &data_keyspace,
                    &ddb_table,
                    &pk_text,
                    super::claim_time::host_clock(&key_info.account_id) / 1_000,
                )
                .await?;
                let fence_cql = format!(
                    "DELETE FROM {data_keyspace}.{ddb_table} WHERE pk = ? \
                     IF version = ? AND prepared_txn_id = null"
                );
                let fence_applied = self
                    .occ_delete_lwt(&fence_cql, pk_text.as_ref(), None, version)
                    .await?;
                if !fence_applied {
                    return Err(StorageError::TransactionConflict(
                        "delete_item lost OCC race (pk only)".to_owned(),
                    ));
                }
                if !indexes.is_empty() || stream.is_some() {
                    self.delete_item_secondary_effects(
                        &data_keyspace,
                        key_info,
                        &indexes,
                        Some(&old_item),
                        stream,
                        sys_delay,
                        stamp,
                    )
                    .await?;
                }
                return Ok(if return_old { Some(old_item) } else { None });
            };
            // Pinned here, immediately after the claim and before any further
            // await. The item's tombstones go no lower than this time, which is
            // above the pinned time of a request whose claim lapsed before this
            // one; the write times are read while the claim is still held
            // (`claimed_row_times`), and a request suspended past its own claim
            // finds it gone there and starts over from a fresh read.
            let mutation_timestamp = chrono::Utc::now().timestamp_micros()
                + crate::test_hooks::update_item_timestamp_lead_micros(&key_info.account_id);
            let pinned_at = tokio::time::Instant::now();
            let mut held = HeldClaim {
                engine: self.clone(),
                key_info: key_info.clone(),
                key: key.clone(),
                claim: ttl_claim,
                taken_here: allowed_prepared_txn_id.is_none(),
            };
            crate::test_hooks::after_ttl_claim(&key_info.account_id).await;

            // Delete the item (with index updates if needed).
            let delete_cql = format!("DELETE FROM {data_keyspace}.{ddb_table} WHERE pk = ?");

            // Update partition_max_delete_timestamp before the batch (must precede delete).
            if old_item_opt.is_some()
                && let Err(error) = self
                    .update_partition_max_delete_timestamp_at(
                        &data_keyspace,
                        &ddb_table,
                        &pk_text,
                        mutation_timestamp / 1_000,
                    )
                    .await
            {
                held.release().await;
                return Err(error);
            }

            let (stream_stmt, stream_unstored) = old_item_opt
                .as_ref()
                .and_then(|_| {
                    stream.and_then(|cap| {
                        stream_record_statement(
                            &data_keyspace,
                            &key_info.table_id,
                            key_info,
                            old_item_opt.as_ref(),
                            None,
                            cap,
                            &self.hlc,
                            self.stream_retention_seconds,
                        )
                    })
                })
                .unzip();

            if indexes.is_empty()
                && stream_stmt.is_none()
                && ttl_config.is_none()
                && ttl_claim.is_none()
            {
                self.session
                    .run(
                        Stmt::Write,
                        &delete_cql,
                        cdrs_tokio::query_values!(pk_text.as_str()),
                    )
                    .await
                    .map_err(|e| StorageError::Internal(format!("Delete failed: {e}")))?;
            } else {
                let delete_qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                ]);
                // Only a claimed row reaches this batch (an unclaimed delete
                // took the fence above). The base row's deletes carry their own
                // timestamps and the rest of the batch the claim's ballot or
                // later (`ClaimedRowTimes`). The index tombstones carry the
                // host clock reading pinned after the claim, as on main: with
                // the hosts' clocks in step it is above the index rows of a
                // write that landed between the delete's read and its claim.
                // The queue entries carry the version-domain stamp for the
                // worker.
                let delete_stamp =
                    match super::version::next_row_version_at(version, mutation_timestamp) {
                        Ok(stamp) => stamp,
                        Err(error) => {
                            held.release().await;
                            return Err(error);
                        }
                    };
                // Read after the partition_max_delete_timestamp write, which is a
                // column of this row on a table without a sort key.
                let times = match self
                    .claimed_row_times(&data_keyspace, &ddb_table, &pk_text, None, ttl_claim)
                    .await
                {
                    Ok(times) => times,
                    Err(error) => {
                        held.release().await;
                        return Err(error);
                    }
                };
                let mut batch = times.delete_base_row(
                    batch().with_timestamp(times.batch_at(mutation_timestamp)),
                    &format!("{data_keyspace}.{ddb_table}"),
                    "pk = ?",
                    &delete_qv,
                );

                if !indexes.is_empty()
                    && let Err(error) = super::index::sync_indexes_at(
                        &mut batch,
                        &data_keyspace,
                        &key_info.key_schema,
                        &key_info.attribute_definitions,
                        &indexes,
                        old_item_opt.as_ref(),
                        None,
                        sys_delay,
                        Some(mutation_timestamp),
                    )
                {
                    held.release().await;
                    return Err(error);
                }

                let async_enqueued = if indexes.is_empty() {
                    0
                } else {
                    match super::index::enqueue_async_indexes(
                        &self.session,
                        &mut batch,
                        &data_keyspace,
                        key_info,
                        &indexes,
                        old_item_opt.as_ref(),
                        None,
                        sys_delay,
                        delete_stamp,
                    )
                    .await
                    {
                        Ok(enqueued) => enqueued,
                        Err(error) => {
                            held.release().await;
                            return Err(error);
                        }
                    }
                };

                if let Some(config) = ttl_config.as_ref()
                    && let Err(error) = super::ttl::add_ttl_queue_mutations(
                        &mut batch,
                        &data_keyspace,
                        key_info,
                        &config.attribute,
                        config.generation,
                        old_item_opt.as_ref(),
                        None,
                    )
                {
                    held.release().await;
                    return Err(error);
                }

                if let Some(stmt) = stream_stmt {
                    batch =
                        batch.add_query(stmt, cdrs_tokio::query::QueryValues::SimpleValues(vec![]));
                }

                let built = match batch.build() {
                    Ok(built) => built,
                    Err(error) => {
                        held.release().await;
                        return Err(StorageError::Internal(error.to_string()));
                    }
                };
                held.commit(built, times, pinned_at, stream_unstored)
                    .await?;

                if async_enqueued > 0 {
                    self.gsi_queue.notify_workers();
                }
            }

            Ok(if return_old { old_item_opt } else { None })
        }
    }

    pub(crate) async fn ensure_ttl_work_claim(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        expected_item: &Item,
        work_id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        if self
            .claim_ttl_item(
                key_info,
                key,
                expected_item,
                work_id,
                Some(TTL_WORK_CLAIM_SECONDS),
            )
            .await?
        {
            return Ok(true);
        }
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let row = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            let query = format!(
                "SELECT item_data, prepared_txn_id FROM {keyspace}.{table} \
                 WHERE pk = ? AND {} = ?",
                sk_column(sk_type)
            );
            query_with_pk_sk(&self.session, &query, Stmt::Read, pk.as_str(), &sk)
                .await?
                .response_body()
                .ok()
                .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
                .and_then(|rows| rows.into_iter().next())
        } else {
            let query =
                format!("SELECT item_data, prepared_txn_id FROM {keyspace}.{table} WHERE pk = ?");
            crate::cassandra_util::query_optional(
                &self.session,
                &query,
                cdrs_tokio::query_values!(pk.as_str()),
                "ensure_ttl_work_claim",
            )
            .await?
        };
        let Some(row) = row else {
            return Ok(false);
        };
        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        let owner: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        let expected = serde_json::to_string(expected_item)
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        Ok(owner == Some(work_id) && item_data.as_deref() == Some(expected.as_str()))
    }

    /// Promote the exact expiration worker owner and item image to a
    /// non-expiring fence immediately before persisting must-complete intent.
    /// Once the queue reaches `EFFECTS_APPLYING`, recovery owns releasing this
    /// fence after effects and the exact base delete complete.
    pub(crate) async fn seal_ttl_work_claim(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        expected_item: &Item,
        work_id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let expected = serde_json::to_string(expected_item)
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        let owner = cdrs_tokio::types::value::Bytes::new(work_id.as_bytes().to_vec());
        let claimed_at = chrono::Utc::now().timestamp_millis();
        let result = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            crate::cassandra_util::query_lwt(
                &self.session,
                &format!(
                    "UPDATE {keyspace}.{table} \
                     SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                     WHERE pk = ? AND {} = ? \
                     IF prepared_txn_id = ? AND item_data = ?",
                    sk_column(sk_type)
                ),
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(owner.clone()),
                    cdrs_tokio::types::value::Value::from(claimed_at),
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                    super::index::sk_to_value(&sk),
                    cdrs_tokio::types::value::Value::from(owner),
                    cdrs_tokio::types::value::Value::from(expected.as_str()),
                ]),
            )
            .await?
        } else {
            crate::cassandra_util::query_lwt(
                &self.session,
                &format!(
                    "UPDATE {keyspace}.{table} \
                     SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                     WHERE pk = ? IF prepared_txn_id = ? AND item_data = ?"
                ),
                cdrs_tokio::query_values!(
                    owner.clone(),
                    claimed_at,
                    pk.as_str(),
                    owner,
                    expected.as_str()
                ),
            )
            .await?
        };
        crate::cassandra_util::lwt_applied(&result)
    }

    /// Whether the base row's exact owner is `work_id`, read at `LOCAL_QUORUM`.
    ///
    /// The image is deliberately not compared: `EFFECTS_APPLYING` recovery is
    /// fenced on ownership alone, because a stale writer's batch can legally
    /// change the image under a sealed owner.
    pub(crate) async fn base_row_owned_by(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        work_id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let (query, values) = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            (
                format!(
                    "SELECT prepared_txn_id FROM {keyspace}.{table} \
                     WHERE pk = ? AND {} = ?",
                    sk_column(sk_type)
                ),
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                    super::index::sk_to_value(&sk),
                ]),
            )
        } else {
            (
                format!("SELECT prepared_txn_id FROM {keyspace}.{table} WHERE pk = ?"),
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                ]),
            )
        };
        let rows =
            crate::cassandra_util::query_rows(&self.session, &query, values, "base_row_owned_by")
                .await?;
        let owner: Option<uuid::Uuid> = rows
            .first()
            .and_then(|row| row.get_by_name("prepared_txn_id").ok().flatten());
        Ok(owner == Some(work_id))
    }

    /// Rebuild the synchronous index rows for a live item.
    ///
    /// Used when recovery replays a TTL delete's effects and then discovers the
    /// base item was re-created by a writer whose cells predate the replayed
    /// index tombstones: the item is live, but any index row sharing a key with
    /// the old image has been deleted. Re-upserting from the current image at a
    /// timestamp strictly above the recorded effects timestamp restores it.
    /// Purely an index operation — no stream record, no queue mutation.
    pub(crate) async fn restore_sync_indexes_for_item(
        &self,
        key_info: &TableKeyInfo,
        item: &Item,
        effects_timestamp_ms: i64,
    ) -> Result<(), StorageError> {
        let account_keyspace = self.account_keyspace(&key_info.account_id);
        // This is the last chance to restore an index before the sealed
        // owner is released, so an index missing from this list is never
        // restored.
        let indexes = super::index::fetch_indexes_for_table(
            &key_info.table_id,
            &self.session,
            &self.catalog_keyspace(),
        )
        .await?;
        if indexes.is_empty() {
            return Ok(());
        }
        // The cached value, refreshed every 5 s by `poll_gsi_delay`, not a
        // live read: only the background TTL sweep calls this, once per
        // expired item, so a live read would add a catalog read per item for
        // no client-visible gain.
        let default_delay = self
            .gsi_default_delay_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        // Strictly above the replayed effects tombstones by construction:
        // both sides derive from the same recorded value, so ordering does not
        // depend on which coordinator assigns wall-clock timestamps. max()
        // with now-derived micros keeps it also above any older write.
        let restore_timestamp =
            (effects_timestamp_ms * 1_000 + 1).max(chrono::Utc::now().timestamp_micros());
        let mut batch = batch().with_timestamp(restore_timestamp);
        // old = None: this is a pure re-upsert of the current image's rows.
        super::index::sync_indexes(
            &mut batch,
            &account_keyspace,
            &key_info.key_schema,
            &key_info.attribute_definitions,
            &indexes,
            None,
            Some(item),
            default_delay,
        )?;
        super::index::enqueue_async_indexes(
            &self.session,
            &mut batch,
            &account_keyspace,
            key_info,
            &indexes,
            None,
            Some(item),
            default_delay,
            restore_timestamp,
        )
        .await?;
        let built = batch
            .build()
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        self.session
            .run_batch(built)
            .await
            .map_err(|error| StorageError::Internal(format!("Restore sync indexes: {error}")))?;
        self.gsi_queue.notify_workers();
        Ok(())
    }

    pub(crate) async fn apply_ttl_delete_effects(
        &self,
        key_info: &TableKeyInfo,
        old_item: &Item,
        work_id: uuid::Uuid,
        delete_timestamp_ms: i64,
        stream_plan: Option<&crate::data::ttl::TtlStreamPlan>,
    ) -> Result<(), StorageError> {
        let account_keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(old_item, &key_info.key_schema)?;
        self.update_partition_max_delete_timestamp_at(
            &account_keyspace,
            &table,
            &pk,
            delete_timestamp_ms,
        )
        .await?;

        let indexes =
            fetch_indexes_for_table(&key_info.table_id, &self.session, &self.catalog_keyspace())
                .await?;
        // The cached value, not a live read: only the background TTL sweep
        // calls this (see `restore_sync_indexes_for_item`).
        let default_delay = self
            .gsi_default_delay_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        // Stamped with the RECORDED delete timestamp so every replay writes
        // identical cells at an identical timestamp, and so restoration (which
        // stamps strictly above this) beats these tombstones by construction
        // rather than by cross-coordinator clock luck.
        let mut batch = batch().with_timestamp(delete_timestamp_ms * 1_000);
        let mut has_effects = !indexes.is_empty();
        if !indexes.is_empty() {
            super::index::sync_indexes(
                &mut batch,
                &account_keyspace,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                &indexes,
                Some(old_item),
                None,
                default_delay,
            )?;
            super::index::enqueue_async_indexes(
                &self.session,
                &mut batch,
                &account_keyspace,
                key_info,
                &indexes,
                Some(old_item),
                None,
                default_delay,
                delete_timestamp_ms * 1_000,
            )
            .await?;
        }

        if let Some(plan) = stream_plan {
            let capture = extenddb_storage::StreamCapture {
                view_type: plan.view_type,
                user_identity: Some(extenddb_core::types::UserIdentity {
                    identity_type: "Service".to_owned(),
                    principal_id: "dynamodb.amazonaws.com".to_owned(),
                }),
                region: std::sync::Arc::from(plan.region.as_str()),
            };
            let identity = crate::stream_util::StreamRecordIdentity {
                event_id: plan.event_id.clone(),
                sequence_number: plan.sequence_number.clone(),
                created_at_ms: plan.created_at_ms,
            };
            if let Some(statement) = crate::stream_util::stream_record_statement_with_identity(
                &account_keyspace,
                &key_info.table_id,
                key_info,
                Some(old_item),
                None,
                &capture,
                &identity,
                self.stream_retention_seconds,
            ) {
                batch = batch.add_query(
                    statement,
                    cdrs_tokio::query::QueryValues::SimpleValues(vec![]),
                );
                has_effects = true;
                crate::test_hooks::before_stream_record_batch(&key_info.account_id).await;
            }
        }

        if has_effects {
            let built = batch
                .build()
                .map_err(|error| StorageError::Internal(error.to_string()))?;
            self.session
                .run_batch(built)
                .await
                .map_err(|error| StorageError::Internal(format!("TTL side effects: {error}")))?;
            if !indexes.is_empty() {
                self.gsi_queue.notify_workers();
            }
        }
        let _ = work_id;
        Ok(())
    }

    pub(crate) async fn delete_ttl_base_exact(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        expected_item: &Item,
        work_id: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let expected = serde_json::to_string(expected_item)
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        let owner = cdrs_tokio::types::value::Bytes::new(work_id.as_bytes().to_vec());
        let result = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            let query = format!(
                "DELETE FROM {keyspace}.{table} WHERE pk = ? AND {} = ? \
                 IF prepared_txn_id = ? AND item_data = ?",
                sk_column(sk_type)
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                    super::index::sk_to_value(&sk),
                    cdrs_tokio::types::value::Value::from(owner),
                    cdrs_tokio::types::value::Value::from(expected.as_str()),
                ]),
            )
            .await?
        } else {
            let query = format!(
                "DELETE FROM {keyspace}.{table} WHERE pk = ? \
                 IF prepared_txn_id = ? AND item_data = ?"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(pk.as_str(), owner, expected.as_str()),
            )
            .await?
        };
        crate::cassandra_util::lwt_applied(&result)
    }

    async fn claim_absent_ttl_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        claim: uuid::Uuid,
        ttl_seconds: Option<u32>,
    ) -> Result<bool, StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let claim_bytes = cdrs_tokio::types::value::Bytes::new(claim.as_bytes().to_vec());
        let claimed_at = chrono::Utc::now().timestamp_millis();
        let using_ttl = ttl_seconds
            .map(|seconds| format!("USING TTL {seconds} "))
            .unwrap_or_default();

        let result = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            let query = format!(
                "UPDATE {keyspace}.{table} {using_ttl}\
                 SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = ? AND {} = ? \
                 IF prepared_txn_id = null AND item_data = null",
                sk_column(sk_type)
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(claim_bytes),
                    cdrs_tokio::types::value::Value::from(claimed_at),
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                    super::index::sk_to_value(&sk),
                ]),
            )
            .await
        } else {
            let query = format!(
                "UPDATE {keyspace}.{table} {using_ttl}\
                 SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = ? IF prepared_txn_id = null AND item_data = null"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(claim_bytes, claimed_at, pk.as_str()),
            )
            .await
        }
        .map_err(|error| StorageError::Internal(format!("Claim absent TTL item: {error}")))?;
        crate::cassandra_util::lwt_applied(&result)
    }

    async fn claim_ttl_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        expected_item: &Item,
        claim: uuid::Uuid,
        ttl_seconds: Option<u32>,
    ) -> Result<bool, StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        let expected = serde_json::to_string(expected_item)
            .map_err(|error| StorageError::Internal(error.to_string()))?;
        let claim_bytes = cdrs_tokio::types::value::Bytes::new(claim.as_bytes().to_vec());
        let claimed_at = chrono::Utc::now().timestamp_millis();
        let using_ttl = ttl_seconds
            .map(|seconds| format!("USING TTL {seconds} "))
            .unwrap_or_default();

        let result = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            let query = format!(
                "UPDATE {keyspace}.{table} {using_ttl}\
                 SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = ? AND {} = ? \
                 IF prepared_txn_id = null AND item_data = ?",
                sk_column(sk_type)
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                    cdrs_tokio::types::value::Value::from(claim_bytes),
                    cdrs_tokio::types::value::Value::from(claimed_at),
                    cdrs_tokio::types::value::Value::from(pk.as_str()),
                    super::index::sk_to_value(&sk),
                    cdrs_tokio::types::value::Value::from(expected.as_str()),
                ]),
            )
            .await
        } else {
            let query = format!(
                "UPDATE {keyspace}.{table} {using_ttl}\
                 SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = ? IF prepared_txn_id = null AND item_data = ?"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(claim_bytes, claimed_at, pk.as_str(), expected.as_str()),
            )
            .await
        }
        .map_err(|error| StorageError::Internal(format!("Claim TTL item: {error}")))?;
        crate::cassandra_util::lwt_applied(&result)
    }

    /// The write times of the base row's cells, read while the delete holds
    /// `claim`, so no other writer changes them before its batch (#1585), with
    /// the item's raised to the claim's ballot. A claim that expired
    /// while the request stalled answers the retryable conflict: another
    /// owner can have written the row since.
    async fn claimed_row_times(
        &self,
        keyspace: &str,
        table: &str,
        pk: &str,
        sk: Option<(&extenddb_storage::util::SortKeyValue, &str)>,
        claim: Option<uuid::Uuid>,
    ) -> Result<ClaimedRowTimes, StorageError> {
        let columns = if sk.is_some() {
            "prepared_txn_id, WRITETIME(item_data) AS item_at, WRITETIME(version) AS version_at, \
             WRITETIME(created_to_prepare) AS marker_at, WRITETIME(prepared_txn_id) AS claim_at"
        } else {
            "prepared_txn_id, WRITETIME(item_data) AS item_at, WRITETIME(version) AS version_at, \
             WRITETIME(created_to_prepare) AS marker_at, WRITETIME(prepared_txn_id) AS claim_at, \
             WRITETIME(partition_max_delete_timestamp) AS partition_delete_at"
        };
        let row = super::select_by_pk(
            &self.session,
            keyspace,
            table,
            columns,
            pk,
            sk.map(|(value, _)| value),
            sk.map(|(_, col)| col),
        )
        .await?;
        let Some(row) = row.filter(|row| {
            let owner: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
            claim.is_some() && owner == claim
        }) else {
            return Err(concurrent_owner_error(true));
        };
        let at = |name: &str| -> Option<i64> { row.get_by_name(name).ok().flatten() };
        let floor = at("claim_at").unwrap_or(i64::MIN);
        Ok(ClaimedRowTimes {
            item: at("item_at").max(at("version_at")).map(|at| at.max(floor)),
            marker: at("marker_at"),
            partition_delete: at("partition_delete_at"),
            claim: at("claim_at"),
        })
    }

    pub(crate) async fn release_ttl_claim(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        claim: uuid::Uuid,
    ) -> Result<(), StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk = composite_pk_to_text(key, &key_info.key_schema)?;
        crate::test_hooks::rollback_write_failure(&key_info.account_id, &pk)?;
        let claim_bytes = cdrs_tokio::types::value::Bytes::new(claim.as_bytes().to_vec());

        if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk = parse_sk(
                key.get(sk_name)
                    .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?,
                sk_type,
            )?;
            let query = format!(
                "UPDATE {keyspace}.{table} SET prepared_txn_id = null, prepared_txn_timestamp = null \
                 WHERE pk = ? AND {} = ? IF prepared_txn_id = ?",
                sk_column(sk_type)
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query::QueryValues::SimpleValues(vec![
                        cdrs_tokio::types::value::Value::from(pk.as_str()),
                        super::index::sk_to_value(&sk),
                        cdrs_tokio::types::value::Value::from(claim_bytes),
                    ]),
                )
                .await
        } else {
            let query = format!(
                "UPDATE {keyspace}.{table} SET prepared_txn_id = null, prepared_txn_timestamp = null \
                 WHERE pk = ? IF prepared_txn_id = ?"
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(pk.as_str(), claim_bytes),
            )
            .await
        }
        .map_err(|error| StorageError::Internal(format!("Release the row's marker: {error}")))?;
        Ok(())
    }

    /// Update `partition_max_delete_timestamp` for a partition using a two-step
    /// LWT approach. This records the supplied stable delete timestamp so that
    /// stale transactions cannot re-create items deleted after they started.
    async fn update_partition_max_delete_timestamp_at(
        &self,
        keyspace: &str,
        table: &str,
        pk: &str,
        now_ms: i64,
    ) -> Result<(), StorageError> {
        // Step 1: Try to set if null
        let query_null = format!(
            "UPDATE {keyspace}.{table} SET partition_max_delete_timestamp = ? WHERE pk = ? \
             IF partition_max_delete_timestamp = null"
        );

        let result = self
            .session
            .run(
                Stmt::Lwt,
                &query_null,
                cdrs_tokio::query_values!(now_ms, pk),
            )
            .await
            .map_err(|e| {
                tracing::error!("update_partition_max_delete_timestamp (null): {e}");
                StorageError::Internal(format!("update_partition_max_delete_timestamp: {e}"))
            })?;

        // Check if LWT was applied
        let applied = result
            .response_body()
            .ok()
            .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
            .and_then(|rows| rows.into_iter().next())
            .and_then(|row| {
                use cdrs_tokio::types::IntoRustByName;
                let val: bool = row.get_r_by_name("[applied]").ok()?;
                Some(val)
            })
            .unwrap_or(true); // If we can't parse, assume applied

        if !applied {
            // Step 2: Column already has a value - update only if ours is higher
            let query_compare = format!(
                "UPDATE {keyspace}.{table} SET partition_max_delete_timestamp = ? WHERE pk = ? \
                 IF partition_max_delete_timestamp < ?"
            );

            self.session
                .run(
                    Stmt::Lwt,
                    &query_compare,
                    cdrs_tokio::query_values!(now_ms, pk, now_ms),
                )
                .await
                .map_err(|e| {
                    tracing::error!("update_partition_max_delete_timestamp (compare): {e}");
                    StorageError::Internal(format!("update_partition_max_delete_timestamp: {e}"))
                })?;
            // Don't check LWT result - if another delete set a higher timestamp, that's fine
        }

        Ok(())
    }

    /// Whether the base row, read at `LOCAL_SERIAL`, holds an item that a
    /// write stored before this delete began. A version at or above `started`
    /// was read from the clock after the delete began, so that write is
    /// concurrent with the delete, which is ordered before it and answers
    /// without writing. A null or counter version counts as stored before.
    async fn item_present_serial(
        &self,
        data_keyspace: &str,
        ddb_table: &str,
        pk: &str,
        sk: Option<(&extenddb_storage::util::SortKeyValue, &str)>,
        started: i64,
    ) -> Result<bool, StorageError> {
        use cdrs_tokio::types::IntoRustByName as _;
        let row = super::select_by_pk_at(
            &self.session,
            data_keyspace,
            ddb_table,
            "item_data, version",
            pk,
            sk.map(|(value, _)| value),
            sk.map(|(_, col)| col),
            crate::cassandra_util::Stmt::SerialRead,
        )
        .await?;
        Ok(row.is_some_and(|row| {
            let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
            let version: Option<i64> = row.get_by_name("version").ok().flatten();
            let concurrent =
                version.is_some_and(|v| v >= super::version::CLOCK_VERSION_FLOOR && v >= started);
            item_data.is_some() && !concurrent
        }))
    }

    /// Issue a conditional `DELETE ... IF version = ? AND prepared_txn_id = null` LWT.
    ///
    /// Returns `true` if applied (row deleted), `false` if the fence condition
    /// was not met (another writer changed the row between our read and write).
    pub(crate) async fn occ_delete_lwt(
        &self,
        cql: &str,
        pk: &str,
        sk: Option<&extenddb_storage::util::SortKeyValue>,
        version: Option<i64>,
    ) -> Result<bool, StorageError> {
        use cdrs_tokio::types::value::Value;

        let result = if let Some(sk) = sk {
            let sk_val = super::index::sk_to_value(sk);
            let qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
                Value::from(pk),
                sk_val,
                super::version::fence_value(version),
            ]);
            crate::cassandra_util::query_lwt(&self.session, cql, qv).await?
        } else {
            let qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
                Value::from(pk),
                super::version::fence_value(version),
            ]);
            crate::cassandra_util::query_lwt(&self.session, cql, qv).await?
        };
        crate::cassandra_util::lwt_applied(&result)
    }

    /// Run the secondary-effects LOGGED BATCH (index removals + stream record)
    /// after an OCC LWT has already deleted the base row.
    ///
    /// `stamp` is the write timestamp of the batch's index statements, from
    /// [`super::version::delete_stamp`]: above every index row the deleted
    /// item wrote, so the tombstones win however late they arrive, and below
    /// the index rows of a create that commits after the delete. The queue
    /// rows and the stream record keep Cassandra's timestamp.
    ///
    /// Only called when `!indexes.is_empty() || stream.is_some()`.
    #[allow(clippy::too_many_arguments)]
    async fn delete_item_secondary_effects(
        &self,
        data_keyspace: &str,
        key_info: &extenddb_core::types::TableKeyInfo,
        indexes: &[super::index::IndexMeta],
        old_item: Option<&extenddb_core::types::Item>,
        stream: Option<&extenddb_storage::StreamCapture>,
        sys_delay: u64,
        stamp: i64,
    ) -> Result<(), StorageError> {
        let mut batch = batch();

        if !indexes.is_empty() {
            super::index::sync_indexes_at(
                &mut batch,
                data_keyspace,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                indexes,
                old_item,
                None,
                sys_delay,
                Some(stamp),
            )?;
            super::index::enqueue_async_indexes(
                &self.session,
                &mut batch,
                data_keyspace,
                key_info,
                indexes,
                old_item,
                None,
                sys_delay,
                stamp,
            )
            .await?;
        }

        let (stream_stmt, stream_unstored) = stream
            .and_then(|cap| {
                crate::stream_util::stream_record_statement(
                    data_keyspace,
                    &key_info.table_id,
                    key_info,
                    old_item,
                    None,
                    cap,
                    &self.hlc,
                    self.stream_retention_seconds,
                )
            })
            .unzip();
        if let Some(stmt) = stream_stmt {
            batch = batch.add_query(stmt, cdrs_tokio::query::QueryValues::SimpleValues(vec![]));
        }

        let built = batch
            .build()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        crate::stream_util::run_record_batches(
            &self.session,
            vec![built],
            stream_unstored,
            &key_info.account_id,
        )
        .await
        .map_err(|e| StorageError::Internal(format!("delete secondary effects: {e}")))?;

        if !indexes.is_empty() {
            self.gsi_queue.notify_workers();
        }
        Ok(())
    }
}
