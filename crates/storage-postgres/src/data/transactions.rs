// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Transactional read/write implementations for the `PostgreSQL` backend.

use std::borrow::Cow;
use std::collections::HashMap;

use extenddb_core::expression::{self, ExpressionMaps};
use extenddb_core::types::{
    AttributeValue, CancellationReason, Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo,
};
use extenddb_core::validation;
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    IdempotencyKey, StreamCapture, TransactGetOp, TransactWriteImages, TransactWriteOp,
    transact_first_empty_literal, transact_key_check_pass, transact_op_empty_literal_checks,
    transact_op_key_checks,
};

use super::index::{
    IndexMeta, db_error, enqueue_async_indexes, fetch_write_path_indexes, fresh_attr_defs,
    sync_indexes,
};
use super::key_text::{NUL_IN_KEY, pk_to_text, refuse_nul_index_keys, refuse_nul_key};
use super::tx_helpers::{
    check_idempotency_token_in_tx, delete_item_in_tx, fetch_item_for_update, fetch_item_in_tx,
    insert_item_if_absent_in_tx, record_cancelled_token, stream_record_shard_in_tx,
    upsert_item_in_tx, write_stream_record_to_shard_in_tx,
};
use crate::PostgresEngine;
use crate::pg_util::is_conflict_abort;

/// Bound on insert retries when a transactional write to a nonexistent item,
/// or the reservation of a missing key, keeps losing the create race to a
/// winner that is deleted again before the re-read. Mirrors the same bound on
/// the non-transactional `UpdateItem` path (`update_item.rs`).
const MAX_CREATE_RACE_ATTEMPTS: u32 = 5;

impl PostgresEngine {
    /// Implementation of `DataEngine::transact_get_items`.
    pub(crate) async fn transact_get_items_impl(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> Result<Vec<Option<Item>>, StorageError> {
        // Validate key types inside the transaction so mismatches produce
        // TransactionCanceledException with ValidationError cancellation
        // reasons, matching real DynamoDB behavior.
        let mut reasons: Vec<CancellationReason> = Vec::with_capacity(ops.len());
        let mut any_failed = false;
        for op in ops {
            match validation::validate_key_only(
                op.key,
                &op.key_info.key_schema,
                &op.key_info.attribute_definitions,
            ) {
                Ok(()) => reasons.push(CancellationReason::none()),
                Err(e) => {
                    any_failed = true;
                    reasons.push(CancellationReason::validation_error(e.to_string()));
                }
            }
        }
        if any_failed {
            return Err(StorageError::TransactionCanceled(reasons));
        }

        // TransactGetItems promises that every item comes from one point in
        // time. Under the pool's default READ COMMITTED, each SELECT takes its
        // own snapshot, so a TransactWriteItems that commits between two
        // reads is observed half-applied. REPEATABLE READ takes one snapshot
        // at the first read and serves every read from it. On a primary, a
        // REPEATABLE READ transaction that only reads cannot fail with a
        // serialization error, because those are raised only when it tries to
        // modify a row changed since its snapshot, so no retry is added. Every
        // write in this backend goes through this same pool, so it cannot be
        // a hot standby in a deployment that accepts writes; on a standby a
        // recovery conflict could cancel this read, as it could any query.
        let mut tx = self
            .data_pool
            .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut results = Vec::with_capacity(ops.len());
        for op in ops {
            let item = fetch_item_in_tx(&mut tx, op.key_info, op.key).await?;
            results.push(item);
        }

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(results)
    }

    /// Implementation of `DataEngine::transact_write_items`.
    pub(crate) async fn transact_write_items_impl(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> Result<TransactWriteImages, StorageError> {
        // Pre-fetch indexes for each unique table involved in the transaction.
        //
        // Vector indexes are read here too, once per table rather than once per op,
        // and from the catalog rather than from the cached key info: a cached empty
        // set would make a transaction skip an index another request has just
        // created. One read per table also keeps a multi-op transaction from
        // re-asking for the same answer.
        //
        // The stamp is for GSIs created between this read and the commit; see
        // `gsi_build::fix_up_stale_write`.
        let mut stamp: Option<super::gsi_build::WriteStamp> = None;
        let mut table_indexes: HashMap<String, Vec<IndexMeta>> = HashMap::new();
        let mut table_vector_metas: HashMap<
            String,
            Vec<(extenddb_storage::vector_lifecycle::VectorIndexMeta, String)>,
        > = HashMap::new();
        for op in ops {
            let name = transact_op_table_name(op);
            if !table_indexes.contains_key(name) {
                let tid = transact_op_table_id(op);
                let (indexes, vector_metas, read_at) =
                    fetch_write_path_indexes(tid, &self.pool).await?;
                // The earliest read bounds every table's staleness.
                stamp.get_or_insert(read_at);
                table_indexes.insert(name.to_owned(), indexes);
                table_vector_metas.insert(name.to_owned(), vector_metas);
            }
        }

        // D-4: Read the system default delay live (P119), so a runtime change
        // applies to this transaction rather than up to 30 s later.
        let sys_delay = self.index_propagation_delay().await;

        // Key checks first, for every member, before the token is checked and
        // before any row is locked. They need only the request and the table
        // metadata, and a fault among them decides the request under the
        // service's precedence (the first such fault in request order) and
        // leaves the token unused, so a request that is already decided never
        // waits on a row another transaction holds.
        transact_key_check_pass(ops.iter().map(|op| {
            let indexes = &table_indexes[transact_op_table_name(op)];
            transact_op_key_checks(
                op,
                &index_key_refs(indexes),
                fresh_attr_defs(indexes, &transact_op_key_info(op).attribute_definitions),
            )
        }))?;
        // The first Update member with an empty index-key literal. Only the
        // members before it run: an empty value one of them writes from the
        // item answers ahead of the literal, and no member after it is locked.
        // A member before it waits on a row another transaction holds as any
        // member does.
        let empty_literal = transact_first_empty_literal(ops.iter().map(|op| {
            transact_op_empty_literal_checks(
                op,
                &index_key_refs(&table_indexes[transact_op_table_name(op)]),
            )
        }));
        let run = empty_literal.as_ref().map_or(ops.len(), |(p, _)| *p);

        let mut tx = self
            .data_pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // A conflict abort outside the per-op loop cannot be tied to one item:
        // `after_token_error` cancels every member and keeps the token used.
        // Unreachable at READ COMMITTED, where the ops already hold every row
        // lock; a stricter operator isolation can raise 40001 at commit.

        // Check the idempotency token within the transaction so token storage
        // and data writes commit together. The token is scoped to its account.
        if let Some(key) = idempotency
            && let Err(e) =
                check_idempotency_token_in_tx(&mut tx, key.account_id, key.token, key.fingerprint)
                    .await
        {
            return Err(
                after_token_error(&self.data_pool, Some(tx), idempotency, e, ops.len()).await,
            );
        }

        let mut reasons: Vec<CancellationReason> = vec![CancellationReason::none(); ops.len()];
        // M-3: Collect old/new items from each op for async GSI enqueue after commit.
        let mut op_items: Vec<(Option<Item>, Option<Item>)> = vec![(None, None); ops.len()];
        let mut any_failed = false;
        let mut failed_op: Option<(usize, StorageError)> = None;
        if let Some((p, reason)) = &empty_literal {
            any_failed = true;
            reasons[*p] = reason.clone();
        }
        // A member key, or an index key of a Put item, that this backend
        // cannot store refuses the request before any row is locked.
        for op in ops {
            let (key_info, key) = transact_op_key(op);
            refuse_nul_key(key, &key_info.key_schema)?;
            if let TransactWriteOp::Put { item, .. } = op {
                refuse_nul_index_keys(item, &table_indexes[transact_op_table_name(op)])?;
            }
        }

        // Run the ops in key order, not request order, so every transaction
        // locks its items in one global order and two cannot deadlock on each
        // other. Results keep their request positions.
        for i in execution_order(ops).into_iter().filter(|&i| i < run) {
            let op = &ops[i];
            let indexes = &table_indexes[transact_op_table_name(op)];
            let reason = execute_transact_write_op(
                &mut tx,
                op,
                indexes,
                self.max_item_size_bytes,
                sys_delay,
            )
            .await;
            match reason {
                Ok(items) => op_items[i] = items,
                Err(TxnOpError::Cancel(r)) => {
                    any_failed = true;
                    reasons[i] = r;
                }
                Err(TxnOpError::Storage(e)) => {
                    // Infrastructure error, or PostgreSQL aborted the
                    // transaction: run no further ops.
                    failed_op = Some((i, e));
                    break;
                }
            }
        }

        if let Some((i, e)) = failed_op {
            if is_conflict_abort(&e) {
                // PostgreSQL broke a lock conflict by aborting this transaction.
                // Cancel it with the contended item named, as the service does.
                // A member that ran earlier in execution order may have left an
                // internal key fault (an Update's empty index key); the shared
                // resolver ranks it as it does without the conflict, so no
                // internal code reaches the client. The request passed the
                // key checks, so its token stays used.
                reasons[i] = CancellationReason::transaction_conflict();
                // End the aborted transaction first: its uncommitted token row
                // would block the record below.
                tx.rollback().await.map_err(db_error)?;
                keep_cancelled_token(&self.data_pool, idempotency).await;
                return Err(match CancellationReason::resolve_key_faults(reasons) {
                    Ok(reasons) => StorageError::TransactionCanceled(reasons),
                    Err(message) => StorageError::Validation(message),
                });
            }
            // Infrastructure error: abort without leaking internal details
            // into cancellation reasons.
            return Err(StorageError::Internal(e.to_string()));
        }

        if any_failed {
            // Key faults left the members as internal reasons; the shared
            // resolver applies the service's cross-member precedence and
            // decides between a cancellation and a top-level
            // ValidationException. The request passed the key checks, so
            // its token stays used, as the service keeps it: roll back the
            // writes, then record the token as cancelled.
            tx.rollback().await.map_err(db_error)?;
            keep_cancelled_token(&self.data_pool, idempotency).await;
            return Err(match CancellationReason::resolve_key_faults(reasons) {
                Ok(reasons) => StorageError::TransactionCanceled(reasons),
                Err(message) => StorageError::Validation(message),
            });
        }

        // Write stream records atomically within the transaction (BLOCKER #1 fix),
        // in shard id order. Each record locks its shard's row FOR KEY SHARE,
        // and a disable locks the stream's open rows FOR UPDATE in shard id
        // order (`close_stream_shards`). In request order, a transaction with
        // items on shard 2 and then shard 0 would hold shard 2 and wait for
        // shard 0. A close that held shard 0 would wait for shard 2. This code
        // chooses the shard of every record first. It then sorts the records
        // by shard id, byte by byte, as the close sorts the rows. Two records
        // on one shard keep their request order.
        let mut records: Vec<(String, usize)> = Vec::new();
        for (i, (op, (old_item, new_item))) in ops.iter().zip(op_items.iter()).enumerate() {
            if transact_op_stream(op).is_none() {
                continue;
            }
            let shard = match stream_record_shard_in_tx(
                &mut tx,
                transact_op_key_info(op),
                old_item.as_ref(),
                new_item.as_ref(),
            )
            .await
            {
                Ok(shard) => shard,
                Err(e) => {
                    return Err(after_token_error(
                        &self.data_pool,
                        Some(tx),
                        idempotency,
                        e,
                        ops.len(),
                    )
                    .await);
                }
            };
            if let Some(shard) = shard {
                records.push((shard, i));
            }
        }
        records.sort();
        for (shard, i) in &records {
            let op = &ops[*i];
            let (old_item, new_item) = &op_items[*i];
            if let Some(capture) = transact_op_stream(op)
                && let Err(e) = write_stream_record_to_shard_in_tx(
                    &mut tx,
                    transact_op_key_info(op),
                    capture,
                    old_item.as_ref(),
                    new_item.as_ref(),
                    shard,
                )
                .await
            {
                return Err(after_token_error(
                    &self.data_pool,
                    Some(tx),
                    idempotency,
                    e,
                    ops.len(),
                )
                .await);
            }
        }

        // GSIs created since the index read, if this transaction took long enough
        // that a backfill may have passed its items. Read once per table.
        let mut missed: HashMap<String, Vec<IndexMeta>> = HashMap::new();
        if stamp.is_some_and(|s| s.elapsed() > super::gsi_build::GRACE_WRITE) {
            for op in ops {
                let name = transact_op_table_name(op);
                if !missed.contains_key(name) {
                    let found = match super::gsi_build::missed_gsis(
                        &self.pool,
                        transact_op_table_id(op),
                        &table_indexes[name],
                    )
                    .await
                    {
                        Ok(found) => found,
                        Err(e) => {
                            return Err(after_token_error(
                                &self.data_pool,
                                Some(tx),
                                idempotency,
                                e,
                                ops.len(),
                            )
                            .await);
                        }
                    };
                    missed.insert(name.to_owned(), found);
                }
            }
        }

        // Persist async GSI work inside the transaction.
        let mut needs_notify = false;
        for (op, (old_item, new_item)) in ops.iter().zip(op_items.iter()) {
            // ConditionCheck (and any op that touched no item) — no index changes.
            if old_item.is_none() && new_item.is_none() {
                continue;
            }
            let indexes = &table_indexes[transact_op_table_name(op)];
            let key_info = match op {
                TransactWriteOp::Put { key_info, .. }
                | TransactWriteOp::Delete { key_info, .. }
                | TransactWriteOp::Update { key_info, .. }
                | TransactWriteOp::ConditionCheck { key_info, .. } => key_info,
            };
            // One row per async index, each honoring its own propagation delay.
            let n = match enqueue_async_indexes(
                &mut tx,
                key_info,
                indexes,
                old_item.as_ref(),
                new_item.as_ref(),
                sys_delay,
            )
            .await
            {
                Ok(n) => n,
                Err(e) => {
                    return Err(after_token_error(
                        &self.data_pool,
                        Some(tx),
                        idempotency,
                        e,
                        ops.len(),
                    )
                    .await);
                }
            };

            // Vector maintenance for all three write kinds in one place, rather
            // than in each branch above: this loop already visits exactly the ops
            // that changed an item, with both images in hand, and it runs inside
            // the same transaction. Three call sites would have been three chances
            // to diverge on which image is passed.
            let vector_n = match crate::data::vector_index::maintain_vector_indexes(
                &mut tx,
                &table_vector_metas[transact_op_table_name(op)],
                &key_info.table_id,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                old_item.as_ref(),
                new_item.as_ref(),
                sys_delay,
            )
            .await
            {
                Ok(n) => n,
                Err(e) => {
                    return Err(after_token_error(
                        &self.data_pool,
                        Some(tx),
                        idempotency,
                        e,
                        ops.len(),
                    )
                    .await);
                }
            };
            let repair_n = match (
                missed.get(transact_op_table_name(op)),
                new_item.as_ref().or(old_item.as_ref()),
            ) {
                (Some(m), Some(item)) if !m.is_empty() => {
                    match super::gsi_build::queue_repairs(&mut tx, key_info, m, item).await {
                        Ok(n) => n,
                        Err(e) => {
                            return Err(after_token_error(
                                &self.data_pool,
                                Some(tx),
                                idempotency,
                                e,
                                ops.len(),
                            )
                            .await);
                        }
                    }
                }
                _ => 0,
            };
            if n > 0 || vector_n > 0 || repair_n > 0 {
                needs_notify = true;
            }
        }

        if let Err(e) = tx.commit().await {
            // A failed commit has ended the transaction already.
            return Err(after_token_error(
                &self.data_pool,
                None,
                idempotency,
                db_error(e),
                ops.len(),
            )
            .await);
        }

        if needs_notify && let Some(ref q) = self.gsi_queue {
            q.notify_workers();
        }

        Ok(op_items)
    }

    /// Implementation of `DataEngine::cleanup_expired_idempotency_tokens`.
    pub(crate) async fn cleanup_expired_idempotency_tokens_impl(
        &self,
        max_age_seconds: i64,
    ) -> Result<u64, StorageError> {
        // Cast i64→integer for PG 15 compat; safe for realistic values (<68 years).
        // P54 Bug 1: idempotency_tokens lives in the data database.
        let result = sqlx::query(
            "DELETE FROM idempotency_tokens WHERE created_at < NOW() - make_interval(secs => $1::integer)",
        )
        .bind(max_age_seconds)
        .execute(&self.data_pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        Ok(result.rows_affected())
    }
}

/// Map a conflict abort to a cancellation that names every item. Other
/// errors pass through unchanged.
fn conflict_cancels_all(e: StorageError, n_ops: usize) -> StorageError {
    if is_conflict_abort(&e) {
        StorageError::TransactionCanceled(vec![CancellationReason::transaction_conflict(); n_ops])
    } else {
        e
    }
}

/// Keep the token of a request cancelled after the request-level key checks
/// used, once its transaction has ended (`record_cancelled_token`). A failed
/// write is logged: nothing was applied, so the request still answers its
/// cancellation, and the token is left unused.
async fn keep_cancelled_token(pool: &sqlx::PgPool, idempotency: Option<IdempotencyKey<'_>>) {
    if let Some(key) = idempotency
        && let Err(e) =
            record_cancelled_token(pool, key.account_id, key.token, key.fingerprint).await
    {
        tracing::warn!("record_cancelled_token failed (the token stays unused): {e}");
    }
}

/// An error after the token check, outside the member loop. A conflict abort
/// cancels the request with `TransactionConflict` on every member and keeps
/// its token used, as every cancellation after the key checks does (the
/// service keeps a token used after `TransactionConflict`, measured
/// 2026-11-05). `tx`, when the transaction has not ended yet, is rolled back
/// first: its uncommitted token row would make the record wait. Any other
/// error passes through, and `tx` rolls back when it is dropped.
async fn after_token_error(
    pool: &sqlx::PgPool,
    tx: Option<sqlx::Transaction<'_, sqlx::Postgres>>,
    idempotency: Option<IdempotencyKey<'_>>,
    e: StorageError,
    n_ops: usize,
) -> StorageError {
    if !is_conflict_abort(&e) {
        return e;
    }
    if let Some(tx) = tx
        && let Err(rollback) = tx.rollback().await
    {
        tracing::warn!("rollback after a conflict abort failed: {rollback}");
    }
    keep_cancelled_token(pool, idempotency).await;
    conflict_cancels_all(e, n_ops)
}

/// Request positions of `ops`, sorted by table and primary key.
fn execution_order(ops: &[TransactWriteOp<'_>]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..ops.len()).collect();
    order.sort_by_cached_key(|&i| lock_key(&ops[i]));
    order
}

/// The table and the primary key values of the item an op touches.
fn lock_key<'a>(op: &'a TransactWriteOp<'_>) -> (&'a str, Vec<Cow<'a, str>>) {
    let (key_info, key) = transact_op_key(op);
    let values = key_info
        .key_schema
        .iter()
        .map(|k| {
            key.get(&k.attribute_name)
                .and_then(|v| pk_to_text(v).ok())
                .unwrap_or_default()
        })
        .collect();
    (&key_info.table_id, values)
}

/// The key info of an op and the item that carries its key: a Put's item, or
/// the key of the other ops.
fn transact_op_key<'a>(op: &'a TransactWriteOp<'_>) -> (&'a TableKeyInfo, &'a Item) {
    match op {
        TransactWriteOp::Put { key_info, item, .. } => (key_info, *item),
        TransactWriteOp::Delete { key_info, key, .. }
        | TransactWriteOp::Update { key_info, key, .. }
        | TransactWriteOp::ConditionCheck { key_info, key, .. } => (key_info, *key),
    }
}

/// Extract the table name from a transactional write operation.
fn transact_op_table_name<'a>(op: &'a TransactWriteOp<'_>) -> &'a str {
    match op {
        TransactWriteOp::Put { key_info, .. }
        | TransactWriteOp::Delete { key_info, .. }
        | TransactWriteOp::Update { key_info, .. }
        | TransactWriteOp::ConditionCheck { key_info, .. } => &key_info.table_name,
    }
}

/// Extract the `table_id` from a transactional write operation.
fn transact_op_table_id<'a>(op: &'a TransactWriteOp<'_>) -> &'a str {
    match op {
        TransactWriteOp::Put { key_info, .. }
        | TransactWriteOp::Delete { key_info, .. }
        | TransactWriteOp::Update { key_info, .. }
        | TransactWriteOp::ConditionCheck { key_info, .. } => &key_info.table_id,
    }
}

/// The table metadata of a transactional write operation.
fn transact_op_key_info<'a>(op: &'a TransactWriteOp<'_>) -> &'a TableKeyInfo {
    match op {
        TransactWriteOp::Put { key_info, .. }
        | TransactWriteOp::Delete { key_info, .. }
        | TransactWriteOp::Update { key_info, .. }
        | TransactWriteOp::ConditionCheck { key_info, .. } => key_info,
    }
}

/// The stream capture of a transactional write operation, if its table has an
/// enabled stream. A `ConditionCheck` writes nothing and records nothing.
fn transact_op_stream<'a>(op: &'a TransactWriteOp<'_>) -> Option<&'a StreamCapture> {
    match op {
        TransactWriteOp::Put { stream, .. }
        | TransactWriteOp::Delete { stream, .. }
        | TransactWriteOp::Update { stream, .. } => stream.as_ref(),
        TransactWriteOp::ConditionCheck { .. } => None,
    }
}

/// Error type for individual transactional write operations.
///
/// Separates user-driven cancellations (condition failures, validation errors)
/// from infrastructure errors (PG connection failures, serialization errors).
/// This prevents internal error details from leaking into client-visible
/// cancellation reasons (BLOCKER #3 fix).
/// Build [`validation::IndexKeyRef`] views over the table's indexes for
/// secondary-index key validation.
pub(super) fn index_key_refs(indexes: &[IndexMeta]) -> Vec<validation::IndexKeyRef<'_>> {
    indexes
        .iter()
        .map(|idx| validation::IndexKeyRef {
            index_name: &idx.index_name,
            key_schema: &idx.key_schema,
        })
        .collect()
}

enum TxnOpError {
    /// User-driven failure — becomes a per-item cancellation reason.
    Cancel(CancellationReason),
    /// Infrastructure failure — bubbles up as `StorageError::Internal`.
    Storage(StorageError),
}

impl From<CancellationReason> for TxnOpError {
    fn from(r: CancellationReason) -> Self {
        Self::Cancel(r)
    }
}

/// Execute a single transactional write operation, including sync GSI/LSI updates.
///
/// Only sync indexes (delay=0) are processed here. Async indexes are enqueued
/// by the caller after the transaction commits.
///
/// Returns `(old_item, new_item)` on success for async GSI enqueue.
async fn execute_transact_write_op(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    op: &TransactWriteOp<'_>,
    indexes: &[IndexMeta],
    max_item_size_bytes: usize,
    sys_delay: u64,
) -> Result<(Option<Item>, Option<Item>), TxnOpError> {
    match op {
        TransactWriteOp::Put {
            key_info,
            item,
            condition,
            maps,
            return_values_on_ccf,
            ..
        } => {
            // Key type validation inside the transaction so mismatches produce
            // TransactionCanceledException with ValidationError cancellation
            // reasons, matching real DynamoDB behavior.
            // Key checks ran in the pre-pass; repeated so the arm stays
            // correct if called on its own.
            transact_op_key_checks(
                op,
                &index_key_refs(indexes),
                fresh_attr_defs(indexes, &key_info.attribute_definitions),
            )
            .map_err(TxnOpError::Cancel)?;
            let mut existing = fetch_item_for_update(tx, key_info, item)
                .await
                .map_err(TxnOpError::Storage)?;
            let empty = Item::new();
            eval_condition(
                *condition,
                existing.as_ref().unwrap_or(&empty),
                maps,
                *return_values_on_ccf,
                existing.as_ref(),
            )?;
            if existing.is_some() {
                // The locking read above holds the row: no concurrent writer can
                // slip between the condition check and this write.
                upsert_item_in_tx(tx, key_info, item)
                    .await
                    .map_err(TxnOpError::Storage)?;
            } else {
                // No row existed for the read above to lock, so a concurrent
                // transaction may create the item first. Arbitrate with an
                // atomic insert-if-absent. On losing, re-read FOR UPDATE (the
                // arbiter insert already waited out the winner, so its row is
                // committed and lockable) and re-evaluate
                // the condition against the winner's committed item, so an
                // `attribute_not_exists` racer cancels with
                // ConditionalCheckFailed instead of silently overwriting the
                // winner, and `sync_indexes` sees the winner as the old item
                // instead of colliding on a bare index insert. Same race, same
                // shape, as the measured fix on the non-transactional
                // UpdateItem path.
                let mut attempt: u32 = 0;
                loop {
                    attempt += 1;
                    if insert_item_if_absent_in_tx(tx, key_info, item)
                        .await
                        .map_err(TxnOpError::Storage)?
                    {
                        break;
                    }
                    let winner = fetch_item_for_update(tx, key_info, item)
                        .await
                        .map_err(TxnOpError::Storage)?;
                    if let Some(winner) = winner {
                        eval_condition(
                            *condition,
                            &winner,
                            maps,
                            *return_values_on_ccf,
                            Some(&winner),
                        )?;
                        // The re-read locked the winner's row; safe to overwrite.
                        upsert_item_in_tx(tx, key_info, item)
                            .await
                            .map_err(TxnOpError::Storage)?;
                        existing = Some(winner);
                        break;
                    }
                    // No committed winner is visible: the conflicting insert was
                    // followed by a delete before our re-read. Retry the insert.
                    if attempt >= MAX_CREATE_RACE_ATTEMPTS {
                        // Sustained create-then-delete churn. Surface as a
                        // canceled transaction with a TransactionConflict
                        // reason, the DDB-canonical contention shape, never a
                        // 500 (matches the MongoDB backend's exhaustion path).
                        return Err(TxnOpError::Cancel(
                            CancellationReason::transaction_conflict(),
                        ));
                    }
                }
            }
            if !indexes.is_empty() {
                sync_indexes(
                    tx,
                    &key_info.key_schema,
                    indexes,
                    existing.as_ref(),
                    Some(item),
                    sys_delay,
                )
                .await
                .map_err(TxnOpError::Storage)?;
            }
            Ok((existing, Some((*item).clone())))
        }
        TransactWriteOp::Delete {
            key_info,
            key,
            condition,
            maps,
            return_values_on_ccf,
            ..
        } => {
            validation::validate_batch_key_only(
                key,
                &key_info.key_schema,
                &key_info.attribute_definitions,
            )
            .map_err(|e| {
                TxnOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
            })?;
            let mut existing = fetch_item_for_update(tx, key_info, key)
                .await
                .map_err(TxnOpError::Storage)?;
            if existing.is_none() {
                existing = reserve_missing_item(tx, key_info, key).await?;
            }
            let empty = Item::new();
            eval_condition(
                *condition,
                existing.as_ref().unwrap_or(&empty),
                maps,
                *return_values_on_ccf,
                existing.as_ref(),
            )?;
            // Deleting a missing item is a no-op. Its key is reserved, so no
            // concurrent create can commit before this transaction ends.
            if existing.is_some() {
                delete_item_in_tx(tx, key_info, key)
                    .await
                    .map_err(TxnOpError::Storage)?;
            }
            if !indexes.is_empty() {
                sync_indexes(
                    tx,
                    &key_info.key_schema,
                    indexes,
                    existing.as_ref(),
                    None,
                    sys_delay,
                )
                .await
                .map_err(TxnOpError::Storage)?;
            }
            Ok((existing, None))
        }
        TransactWriteOp::Update {
            key_info,
            key,
            actions,
            condition,
            maps,
            return_values_on_ccf,
            ..
        } => {
            let idx_refs = index_key_refs(indexes);
            let attr_defs = fresh_attr_defs(indexes, &key_info.attribute_definitions);
            transact_op_key_checks(op, &idx_refs, attr_defs).map_err(TxnOpError::Cancel)?;
            let mut existing = fetch_item_for_update(tx, key_info, key)
                .await
                .map_err(TxnOpError::Storage)?;
            // A removal-only update on a key that holds no row writes nothing
            // (issue #510), which makes it the same shape as deleting a missing
            // item: reserve the key so a concurrent create cannot commit
            // between the condition check and the end of this transaction. The
            // reservation returns the winner's item when a create raced in, and
            // the normal write path below then runs against it.
            if existing.is_none() && expression::removes_only(actions) {
                existing = reserve_missing_item(tx, key_info, key).await?;
            }
            // Compute and validate the post-update item from a given base.
            // Runs once on the fast path, and again when a create race is
            // lost and the loser's expression must re-apply on top of the
            // winner's committed item (the merge semantics measured against
            // the real service on the non-transactional UpdateItem path).
            let compute_item = |base: Option<&Item>| -> Result<Item, TxnOpError> {
                let mut item = base.cloned().unwrap_or_else(|| (*key).clone());
                expression::apply_update_validated(
                    actions,
                    &mut item,
                    maps,
                    &key_info.vector_indexes,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| {
                    TxnOpError::Cancel(CancellationReason::validation_error(e.to_string()))
                })?;
                // A transacted Update is sized on the finished item, with the
                // update wording in the cancellation reason.
                validation::validate_transact_update_item_size(&item, max_item_size_bytes)
                    .map_err(|e| {
                        TxnOpError::Cancel(CancellationReason::validation_error(e.to_string()))
                    })?;
                // Secondary-index keys on the written item: a wrong-typed value
                // the statement wrote from an attribute reference or from
                // if_not_exists, reported with the service's computed-value
                // wording, and a key such a value leaves empty (an empty
                // literal was found before any member ran). With the path
                // absent the if_not_exists fallback is a literal from the
                // request, which the service ranks with the values taken from
                // the item. The type fault is a plain positional reason: the
                // service leaves the other members' outcomes in place beside
                // it, where a wrong type supplied in the request (the
                // pre-pass) masks them.
                validation::validate_index_key_types_after_update(&item, &idx_refs, attr_defs)
                    .map_err(|e| {
                        TxnOpError::Cancel(CancellationReason::validation_error(e.to_string()))
                    })?;
                validation::validate_index_key_not_empty(
                    &item,
                    &idx_refs,
                    validation::SecondaryIndexEmptyContext::UpdateExpression,
                )
                .map_err(|e| {
                    TxnOpError::Cancel(CancellationReason::index_key_empty_abort(e.to_string()))
                })?;
                // An index key this backend cannot store, computed by the
                // update.
                if refuse_nul_index_keys(&item, indexes).is_err() {
                    return Err(TxnOpError::Cancel(CancellationReason::validation_error(
                        NUL_IN_KEY,
                    )));
                }
                Ok(item)
            };
            // Evaluate condition against empty item if non-existent (DynamoDB semantics)
            let empty = Item::new();
            eval_condition(
                *condition,
                existing.as_ref().unwrap_or(&empty),
                maps,
                *return_values_on_ccf,
                existing.as_ref(),
            )?;
            let mut item = compute_item(existing.as_ref())?;
            if existing.is_none() && expression::removes_only(actions) {
                // The key was reserved above and the actions ran for their
                // validation errors only. Nothing is written, so no stream
                // record and no index work follow from this op.
                return Ok((None, None));
            }
            if existing.is_some() {
                // The locking read above holds the row: no concurrent writer can
                // slip between the condition check and this write.
                upsert_item_in_tx(tx, key_info, &item)
                    .await
                    .map_err(TxnOpError::Storage)?;
            } else {
                // Same create race as the transactional Put above: no row
                // existed to lock, so arbitrate with insert-if-absent and, on
                // losing, re-evaluate the condition against the winner and
                // re-apply the update expression on top of its item.
                let mut attempt: u32 = 0;
                loop {
                    attempt += 1;
                    if insert_item_if_absent_in_tx(tx, key_info, &item)
                        .await
                        .map_err(TxnOpError::Storage)?
                    {
                        break;
                    }
                    let winner = fetch_item_for_update(tx, key_info, key)
                        .await
                        .map_err(TxnOpError::Storage)?;
                    if let Some(winner) = winner {
                        eval_condition(
                            *condition,
                            &winner,
                            maps,
                            *return_values_on_ccf,
                            Some(&winner),
                        )?;
                        item = compute_item(Some(&winner))?;
                        // The re-read locked the winner's row; safe to overwrite.
                        upsert_item_in_tx(tx, key_info, &item)
                            .await
                            .map_err(TxnOpError::Storage)?;
                        existing = Some(winner);
                        break;
                    }
                    // No committed winner is visible: the conflicting insert was
                    // followed by a delete before our re-read. Retry the insert.
                    if attempt >= MAX_CREATE_RACE_ATTEMPTS {
                        // Sustained create-then-delete churn. Same
                        // TransactionConflict cancellation as the Put arm.
                        return Err(TxnOpError::Cancel(
                            CancellationReason::transaction_conflict(),
                        ));
                    }
                }
            }
            if !indexes.is_empty() {
                sync_indexes(
                    tx,
                    &key_info.key_schema,
                    indexes,
                    existing.as_ref(),
                    Some(&item),
                    sys_delay,
                )
                .await
                .map_err(TxnOpError::Storage)?;
            }
            Ok((existing, Some(item)))
        }
        TransactWriteOp::ConditionCheck {
            key_info,
            key,
            condition,
            maps,
            return_values_on_ccf,
        } => {
            validation::validate_batch_key_only(
                key,
                &key_info.key_schema,
                &key_info.attribute_definitions,
            )
            .map_err(|e| {
                TxnOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
            })?;
            let mut existing = fetch_item_for_update(tx, key_info, key)
                .await
                .map_err(TxnOpError::Storage)?;
            if existing.is_none() {
                existing = reserve_missing_item(tx, key_info, key).await?;
            }
            let empty = Item::new();
            let check_against = existing.as_ref().unwrap_or(&empty);
            eval_condition(
                Some(condition),
                check_against,
                maps,
                *return_values_on_ccf,
                existing.as_ref(),
            )?;
            Ok((None, None))
        }
    }
}

/// Hold the key of a missing item until commit, for an op that reads the
/// item but does not create it (ConditionCheck, Delete).
///
/// A missing item has no row for `FOR UPDATE` to lock, so a concurrent
/// transaction could create it while this one still relies on its absence.
/// Inserting a key-only row and deleting it again leaves the key's unique
/// index entry owned by this open transaction: every insert of the key,
/// transactional or not, waits for this transaction to end, and no other
/// transaction ever sees the row. PostgreSQL documents that wait in
/// <https://www.postgresql.org/docs/current/index-unique-checks.html>.
/// Returns the item, locked, when another transaction created it first.
async fn reserve_missing_item(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    key_info: &TableKeyInfo,
    key: &Item,
) -> Result<Option<Item>, TxnOpError> {
    for _ in 0..MAX_CREATE_RACE_ATTEMPTS {
        if insert_item_if_absent_in_tx(tx, key_info, key)
            .await
            .map_err(TxnOpError::Storage)?
        {
            // A placeholder left behind would commit as a key-only item.
            let deleted = delete_item_in_tx(tx, key_info, key)
                .await
                .map_err(TxnOpError::Storage)?;
            if deleted != 1 {
                return Err(TxnOpError::Storage(StorageError::Internal(format!(
                    "deleting the reserved key removed {deleted} rows, expected 1"
                ))));
            }
            return Ok(None);
        }
        // Lost to a concurrent create, which has committed by now: lock it.
        if let Some(item) = fetch_item_for_update(tx, key_info, key)
            .await
            .map_err(TxnOpError::Storage)?
        {
            return Ok(Some(item));
        }
    }
    // Sustained create-then-delete churn, as on the create paths.
    Err(TxnOpError::Cancel(
        CancellationReason::transaction_conflict(),
    ))
}

/// Evaluate a condition expression, returning a `CancellationReason` on failure.
///
/// When `return_values_on_ccf` is `AllOld`, the existing item is included in the
/// cancellation reason so the client can see what caused the condition to fail.
fn eval_condition(
    condition: Option<&extenddb_core::expression::Expr>,
    item: &std::collections::BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
    existing: Option<&Item>,
) -> Result<(), CancellationReason> {
    if let Some(cond) = condition {
        let passed = expression::evaluate_condition(cond, item, maps)
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
        if !passed {
            let item_to_return =
                if return_values_on_ccf == ReturnValuesOnConditionCheckFailure::AllOld {
                    existing.cloned()
                } else {
                    None
                };
            return Err(CancellationReason::condition_check_failed_with_item(
                item_to_return,
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use extenddb_core::types::{KeySchemaElement, KeyType, TableKeyInfo};

    use super::*;

    fn table(id: &str) -> TableKeyInfo {
        TableKeyInfo {
            table_id: id.to_owned(),
            key_schema: vec![
                KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                },
                KeySchemaElement {
                    attribute_name: "sk".to_owned(),
                    key_type: KeyType::Range,
                },
            ],
            ..TableKeyInfo::default()
        }
    }

    fn key(pk: &str, sk: &str) -> Item {
        Item::from([
            ("pk".to_owned(), AttributeValue::S(pk.to_owned())),
            ("sk".to_owned(), AttributeValue::S(sk.to_owned())),
        ])
    }

    fn delete<'a>(
        key_info: &'a TableKeyInfo,
        key: &'a Item,
        maps: &'a ExpressionMaps,
    ) -> TransactWriteOp<'a> {
        TransactWriteOp::Delete {
            key_info,
            key,
            condition: None,
            maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }
    }

    /// The items each request locks, in the order it locks them.
    fn locked(ops: &[TransactWriteOp<'_>]) -> Vec<(String, Vec<String>)> {
        execution_order(ops)
            .into_iter()
            .map(|i| {
                let (t, k) = lock_key(&ops[i]);
                (t.to_owned(), k.into_iter().map(Cow::into_owned).collect())
            })
            .collect()
    }

    #[test]
    fn requests_lock_shared_items_in_the_same_order() {
        let (t1, t2) = (table("t1"), table("t2"));
        let maps = ExpressionMaps::default();
        let (a, b, c) = (key("a", "1"), key("a", "2"), key("b", "1"));
        let forward = [
            delete(&t2, &a, &maps),
            delete(&t1, &c, &maps),
            delete(&t1, &b, &maps),
            delete(&t1, &a, &maps),
        ];
        let backward = [
            delete(&t1, &a, &maps),
            delete(&t1, &b, &maps),
            delete(&t1, &c, &maps),
            delete(&t2, &a, &maps),
        ];
        assert_eq!(locked(&forward), locked(&backward));
        assert_eq!(execution_order(&forward), vec![3, 2, 1, 0]);
        assert_eq!(execution_order(&backward), vec![0, 1, 2, 3]);
    }

    #[test]
    fn a_conflict_abort_outside_the_ops_cancels_every_item() {
        let deadlock = StorageError::Internal("SQLSTATE 40P01: deadlock detected".to_owned());
        match conflict_cancels_all(deadlock, 3) {
            StorageError::TransactionCanceled(reasons) => {
                assert_eq!(reasons.len(), 3);
                for r in reasons {
                    assert_eq!(r.code, "TransactionConflict");
                    assert_eq!(
                        r.message.as_deref(),
                        Some("Transaction is ongoing for the item")
                    );
                }
            }
            other => panic!("expected a cancellation, got {other:?}"),
        }
        let other = StorageError::Internal("SQLSTATE 23505: duplicate key".to_owned());
        assert!(matches!(
            conflict_cancels_all(other, 3),
            StorageError::Internal(_)
        ));
    }
}
