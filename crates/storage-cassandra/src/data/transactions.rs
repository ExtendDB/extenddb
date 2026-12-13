// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB transaction implementations for Cassandra backend.

use super::transact_stream::{commit_old_image, secondary_effect_batches};
use crate::cassandra_util::PolicySession as _;
use cdrs_tokio::frame::Envelope;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::value::Bytes;
use extenddb_core::expression::{self, ExpressionMaps};
use extenddb_core::types::{
    AttributeValue, CancellationReason, Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo,
};
use extenddb_core::validation;
use extenddb_storage::StreamCapture;
use extenddb_storage::TransactGetOp;
use extenddb_storage::TransactWriteOp;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, composite_pk_to_text, parse_sk, sk_column, sk_info};
use std::time::Duration;
use uuid::Uuid;

use crate::CassandraEngine;
use crate::cassandra_util::{Stmt, get_column, query_optional};
use crate::data::ddl::data_table_name;
use crate::data::transaction_ledger::{LedgerOp, TransactionState};
use crate::data::{query_with_pk_sk_item_txnid_ts, query_with_pk_sk_txnid, select_by_pk};

/// How long a `ClientRequestToken` row lives after its last write: the
/// service keeps a token used 9 minutes after its request, committed or
/// cancelled, and treats it as new 11 minutes after (measured 2026-11-05),
/// as the 10 minutes the other backends read through `created_at`. A send
/// that fails after the reservation or the take leaves its running row for
/// as long.
const IDEMPOTENCY_TOKEN_TTL_SECONDS: u32 = 600;

/// What the transaction paths read from one base row.
#[derive(Debug, Default)]
struct TransactionRow {
    /// The row's `item_data`.
    item: Option<Item>,
    /// Whether a PREPARE planted the row (see `fetch_row_for_transaction`).
    created_to_prepare: bool,
    /// The row's `version` (`data::version`).
    version: Option<i64>,
    /// The row's `item_data` as stored, which the PREPARE marker of a row
    /// with a null `version` compares (`prepare_item`).
    item_data: Option<String>,
}

/// Create a transaction conflict cancellation reason.
fn transaction_conflict_reason() -> CancellationReason {
    CancellationReason {
        code: "TransactionConflict".to_owned(),
        // Must match the canonical conflict message used by the core transaction
        // type (crates/core) and wait_for_commit_and_read, which clients and the
        // integration tests assert on. Keep these in sync.
        message: Some("Transaction is ongoing for the item".to_owned()),
        item: None,
    }
}

/// A total-order sort key for the item a `TransactWriteOp` targets, used to pick
/// a key-sorted PREPARE acquisition order (see `execute_prepare_phase`).
/// `"{table_id}\u{0}{json key}"`: `Item` is a `BTreeMap`, so `serde_json`
/// serializes it with sorted, deterministic key order; the table id prefix
/// keeps items on different tables from interleaving by coincidence, and `\0`
/// cannot appear in a table id. The engine layer rejects a transaction with
/// duplicate target keys before this is reached, so within one transaction this
/// is a total order with no ties.
fn prepare_order_key(op: &TransactWriteOp<'_>) -> String {
    let (table_id, key) = match op {
        TransactWriteOp::Put { key_info, item, .. } => (&key_info.table_id, *item),
        TransactWriteOp::Delete { key_info, key, .. }
        | TransactWriteOp::Update { key_info, key, .. }
        | TransactWriteOp::ConditionCheck { key_info, key, .. } => (&key_info.table_id, *key),
    };
    format!(
        "{table_id}\u{0}{}",
        serde_json::to_string(key).unwrap_or_default()
    )
}

/// Map a key-type validation failure in PREPARE (table key, or a
/// secondary-index key checked on a written item or a literal operand) to the
/// internal reason the shared resolver recognises.
fn key_type_mismatch_cancel(e: extenddb_core::error::DynamoDbError) -> CancellationReason {
    CancellationReason::key_type_mismatch(e.to_string())
}

/// Map a `StorageError` raised while reading an item during PREPARE into a
/// `CancellationReason`. A `TransactionConflict` (e.g. a concurrent transaction
/// still holds the row, surfaced by `fetch_item_for_transaction` via
/// `wait_for_commit_and_read`) must keep its code and message so the client sees
/// `TransactionConflict`, not `ValidationError`. Everything else is a genuine
/// validation/infra failure.
fn prepare_read_error_reason(e: StorageError) -> CancellationReason {
    match e {
        StorageError::TransactionConflict(message) => CancellationReason {
            code: "TransactionConflict".to_owned(),
            message: Some(message),
            item: None,
        },
        other => CancellationReason::validation_error(other.to_string()),
    }
}

impl CassandraEngine {
    /// [`validation::IndexKeyRef`] views over the indexes `key_info` carries,
    /// GSIs first then LSIs, for secondary-index key validation inside a
    /// transaction without a catalog read.
    fn transact_index_key_refs(key_info: &TableKeyInfo) -> Vec<validation::IndexKeyRef<'_>> {
        key_info
            .global_secondary_indexes
            .iter()
            .chain(key_info.local_secondary_indexes.iter())
            .map(|idx| validation::IndexKeyRef {
                index_name: &idx.index_name,
                key_schema: &idx.key_schema,
            })
            .collect()
    }

    /// A wrong-typed secondary-index key on the item a transaction Put member
    /// writes is a per-item cancellation reason. The service reports it before
    /// it evaluates the member's condition. Carried with the
    /// internal key-type-mismatch reason and rewritten to `ValidationError` at
    /// the boundary.
    fn cancel_on_index_key_type_mismatch(
        key_info: &TableKeyInfo,
        written: &Item,
    ) -> Result<(), CancellationReason> {
        let idx_refs = Self::transact_index_key_refs(key_info);
        if idx_refs.is_empty() {
            return Ok(());
        }
        validation::validate_index_key_types(written, &idx_refs, &key_info.attribute_definitions)
            .map_err(key_type_mismatch_cancel)
    }

    /// A literal operand an Update member assigns to a secondary-index key
    /// must carry the key's declared type. The service checks this on the
    /// statement itself, ahead of the member's condition and ahead of
    /// applying any action. Same carrier code as the Put form.
    fn cancel_on_index_key_literal_mismatch(
        key_info: &TableKeyInfo,
        actions: &[expression::UpdateAction],
        maps: &ExpressionMaps,
    ) -> Result<(), CancellationReason> {
        let idx_refs = Self::transact_index_key_refs(key_info);
        if idx_refs.is_empty() {
            return Ok(());
        }
        validation::validate_index_key_literal_operands(
            actions,
            &idx_refs,
            &key_info.attribute_definitions,
            maps,
        )
        .map_err(key_type_mismatch_cancel)
    }

    /// A secondary-index key left empty on the item a transaction member
    /// would write is a top-level `ValidationException` that aborts the whole
    /// transaction. It is carried out of PREPARE as an internal reason and
    /// converted by the caller once the markers placed so far have been rolled
    /// back.
    fn abort_on_empty_index_key(
        key_info: &TableKeyInfo,
        written: &Item,
        ctx: validation::SecondaryIndexEmptyContext,
    ) -> Result<(), CancellationReason> {
        let idx_refs = Self::transact_index_key_refs(key_info);
        if idx_refs.is_empty() {
            return Ok(());
        }
        validation::validate_index_key_not_empty(written, &idx_refs, ctx)
            .map_err(|e| CancellationReason::index_key_empty_abort(e.to_string()))
    }

    /// Compute the item a transacted Update member writes over `existing`,
    /// running the checks in the order the service applies them: a literal
    /// operand of the wrong type on a secondary-index key (a cancellation
    /// reason) ahead of the member's condition, then the condition against the
    /// pre-update image, then the statement itself, then on the written item a
    /// computed index-key value of the wrong type (a cancellation reason) and
    /// an index key such a value leaves empty (a top-level abort). An empty
    /// literal never reaches this: the request-level checks find it first.
    ///
    /// Used on the first PREPARE pass and again on every create-race retry, so
    /// the two paths cannot drift apart.
    fn compute_transact_update(
        key_info: &TableKeyInfo,
        key: &Item,
        existing: Option<&Item>,
        actions: &[expression::UpdateAction],
        condition: Option<&expression::Expr>,
        maps: &ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
    ) -> Result<Item, CancellationReason> {
        Self::cancel_on_index_key_literal_mismatch(key_info, actions, maps)?;
        let empty = Item::new();
        eval_condition(
            condition,
            existing.unwrap_or(&empty),
            maps,
            return_values_on_ccf,
            existing,
        )?;
        let mut item = existing.cloned().unwrap_or_else(|| key.clone());
        expression::apply_update_validated(actions, &mut item, maps, &[], &[])
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
        let idx_refs = Self::transact_index_key_refs(key_info);
        if !idx_refs.is_empty() {
            // A value written from an attribute reference or from
            // if_not_exists is only known now, and the service reports a wrong
            // type with its own wording as a cancellation reason. With the
            // path absent the if_not_exists fallback is a literal from the
            // request, which the service ranks with the values taken from the
            // item.
            validation::validate_index_key_types_after_update(
                &item,
                &idx_refs,
                &key_info.attribute_definitions,
            )
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
            Self::abort_on_empty_index_key(
                key_info,
                &item,
                validation::SecondaryIndexEmptyContext::UpdateExpression,
            )?;
        }
        Ok(item)
    }

    /// Implementation of `DataEngine::transact_get_items`.
    ///
    /// Uses a two-phase read protocol to ensure serializability:
    /// 1. Read all items with timestamps and `prepared_txn_id`
    /// 2. Verify timestamps and `prepared_txn_id` haven't changed
    pub(crate) async fn transact_get_items_impl(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> Result<Vec<Option<Item>>, StorageError> {
        // T2.1: Request parsing and validation
        // Validate key types before reading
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

        // Verify all operations are in the same account (same keyspace)
        if ops.len() > 1 {
            let first_account = &ops[0].key_info.account_id;
            for op in &ops[1..] {
                if &op.key_info.account_id != first_account {
                    return Err(StorageError::Validation(
                        "Cross-account transactions not supported".to_owned(),
                    ));
                }
            }
        }

        // T2.2: Two-phase read protocol
        // Phase 1: Read all items with timestamps
        let mut phase1_results = Vec::with_capacity(ops.len());
        for op in ops {
            let result = self.read_item_with_metadata(op).await?;
            phase1_results.push(result);
        }

        // Check for prepared transactions in Phase 1 data
        for (i, result) in phase1_results.iter().enumerate() {
            if let Some((_, _, prepared_txn_id)) = result
                && prepared_txn_id.is_some()
            {
                // Item is in a prepared transaction - conflict
                let mut reasons = vec![CancellationReason::none(); ops.len()];
                reasons[i] = transaction_conflict_reason();
                return Err(StorageError::TransactionCanceled(reasons));
            }
        }

        // Phase 2: Verify timestamps haven't changed
        for (i, op) in ops.iter().enumerate() {
            let phase1_metadata = &phase1_results[i];
            let phase2_metadata = self.read_item_metadata_only(op).await?;

            // Compare timestamps and prepared_txn_id
            match (phase1_metadata, &phase2_metadata) {
                (Some((_, ts1, prep1)), Some((ts2, prep2))) => {
                    if ts1 != ts2 || prep1 != prep2 {
                        // Timestamp changed or transaction started
                        let mut reasons = vec![CancellationReason::none(); ops.len()];
                        reasons[i] = transaction_conflict_reason();
                        return Err(StorageError::TransactionCanceled(reasons));
                    }
                }
                (None, Some(_)) => {
                    // Item was created between phases
                    let mut reasons = vec![CancellationReason::none(); ops.len()];
                    reasons[i] = transaction_conflict_reason();
                    return Err(StorageError::TransactionCanceled(reasons));
                }
                _ => {
                    // Both None or phase2 is None (item deleted) - acceptable
                }
            }
        }

        // All verifications passed - return Phase 1 item data
        Ok(phase1_results
            .into_iter()
            .map(|r| r.map(|(item, _, _)| item))
            .collect())
    }

    /// Read an item with full metadata for Phase 1.
    ///
    /// Returns: Option<(Item, `last_committed_txn_timestamp`, `prepared_txn_id`)>
    async fn read_item_with_metadata(
        &self,
        op: &TransactGetOp<'_>,
    ) -> Result<Option<(Item, i64, Option<uuid::Uuid>)>, StorageError> {
        let keyspace = self.account_keyspace(&op.key_info.account_id);
        let table = data_table_name(&op.key_info.table_id);
        let pk_text = composite_pk_to_text(op.key, &op.key_info.key_schema)?;
        let (sk, sk_col) = resolve_sk_get(op)?;

        let Some(row) = select_by_pk(
            &self.session,
            &keyspace,
            &table,
            "item_data, last_committed_txn_timestamp, prepared_txn_id",
            pk_text.as_str(),
            sk.as_ref(),
            sk_col.as_deref(),
        )
        .await?
        else {
            return Ok(None);
        };

        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        let Some(item_data) = item_data else {
            return Ok(None);
        };
        let item: Item =
            serde_json::from_str(&item_data).map_err(|e| StorageError::Internal(e.to_string()))?;
        let last_committed: Option<i64> = row
            .get_by_name("last_committed_txn_timestamp")
            .ok()
            .flatten();
        let prepared_txn_id: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        Ok(Some((item, last_committed.unwrap_or(0), prepared_txn_id)))
    }

    async fn read_item_metadata_only(
        &self,
        op: &TransactGetOp<'_>,
    ) -> Result<Option<(i64, Option<uuid::Uuid>)>, StorageError> {
        let keyspace = self.account_keyspace(&op.key_info.account_id);
        let table = data_table_name(&op.key_info.table_id);
        let pk_text = composite_pk_to_text(op.key, &op.key_info.key_schema)?;
        let (sk, sk_col) = resolve_sk_get(op)?;

        let Some(row) = select_by_pk(
            &self.session,
            &keyspace,
            &table,
            "item_data, last_committed_txn_timestamp, prepared_txn_id",
            pk_text.as_str(),
            sk.as_ref(),
            sk_col.as_deref(),
        )
        .await?
        else {
            return Ok(None);
        };

        let last_committed: Option<i64> = row
            .get_by_name("last_committed_txn_timestamp")
            .ok()
            .flatten();
        let prepared_txn_id: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        if item_data.is_none() && prepared_txn_id.is_none() {
            return Ok(None);
        }
        Ok(Some((last_committed.unwrap_or(0), prepared_txn_id)))
    }

    /// Implementation of `DataEngine::transact_write_items`.
    ///
    /// Implements a two-phase commit protocol using Lightweight Transactions (LWT):
    /// 1. PREPARE: Mark all items with transaction ID using LWT
    /// 2. COMMIT/ROLLBACK: Apply or revert changes atomically
    pub(crate) async fn transact_write_items_impl(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<(&str, &str, &str)>,
    ) -> Result<extenddb_storage::TransactWriteImages, StorageError> {
        // T4.1: Request parsing and ledger creation

        // Validate: all operations in same account (same keyspace)
        if ops.is_empty() {
            return Ok(Vec::new());
        }

        let first_account = transact_write_op_account_id(&ops[0]);
        for op in &ops[1..] {
            if transact_write_op_account_id(op) != first_account {
                return Err(StorageError::Validation(
                    "Cross-account transactions not supported".to_owned(),
                ));
            }
        }

        let account_keyspace = self.account_keyspace(first_account);

        // Key checks first, for every member in request order, before the
        // token is checked and before the ledger entry and PREPARE. They need
        // only the request and the table metadata, and a fault among them
        // decides the request under the service's precedence (the first such
        // fault in request order) and leaves the token unused, before any
        // item is read or any marker is written, as on the other backends.
        extenddb_storage::transact_key_check_pass(ops.iter().map(|op| {
            let key_info = transact_write_op_key_info(op);
            extenddb_storage::transact_op_key_checks(
                op,
                &Self::transact_index_key_refs(key_info),
                &key_info.attribute_definitions,
            )
        }))?;
        // The first Update member with an empty index-key literal. Only the
        // members before it are prepared: an empty value one of them writes
        // from the item answers ahead of the literal, and no member after it
        // is read or marked.
        let empty_literal = extenddb_storage::transact_first_empty_literal(ops.iter().map(|op| {
            extenddb_storage::transact_op_empty_literal_checks(
                op,
                &Self::transact_index_key_refs(transact_write_op_key_info(op)),
            )
        }));
        let run_ops = &ops[..empty_literal.as_ref().map_or(ops.len(), |(p, _)| *p)];
        // The reasons of the members that ran, the empty literal at its
        // position, `None` after it, resolved as the service ranks them.
        let decide = |mut reasons: Vec<CancellationReason>| {
            if let Some((_, reason)) = &empty_literal {
                reasons.truncate(run_ops.len());
                reasons.push(reason.clone());
                reasons.resize(ops.len(), CancellationReason::none());
            }
            match CancellationReason::resolve_key_faults(reasons) {
                Ok(reasons) => StorageError::TransactionCanceled(reasons),
                Err(message) => StorageError::Validation(message),
            }
        };

        // Check the account-scoped idempotency token before creating the ledger.
        if let Some((idempotency_account, token, fingerprint)) = idempotency {
            if idempotency_account != first_account {
                return Err(StorageError::Validation(
                    "Idempotency account does not match transaction account".to_owned(),
                ));
            }
            self.check_idempotency_token(
                &self.catalog_keyspace(),
                idempotency_account,
                token,
                fingerprint,
            )
            .await?;
        }

        if run_ops.is_empty() {
            // The first member's empty literal decides: nothing to prepare.
            self.record_cancelled_token(idempotency).await;
            return Err(decide(Vec::new()));
        }

        // Generate unique transaction ID
        let txn_id = Uuid::new_v4();
        let started_at = crate::cassandra_util::now_millis();

        // Build initial ledger ops (pk/sk known; item_data for UPDATE filled in after PREPARE)
        let mut ledger_ops = Self::initial_ledger_ops(run_ops)?;
        let initial_blob = serde_json::to_string(&ledger_ops)
            .map_err(|e| StorageError::Internal(format!("serialize ledger ops: {e}")))?;

        // Write ledger entry with state='preparing'
        self.write_ledger_entry(
            &account_keyspace,
            txn_id,
            TransactionState::Preparing,
            started_at,
            idempotency.map(|(_, token, _)| token),
            idempotency.map(|(_, _, fingerprint)| fingerprint),
            &initial_blob,
        )
        .await?;

        // T4.2: PREPARE phase - returns computed item_data for UPDATE ops
        let prepare_result = self
            .execute_prepare_phase(run_ops, txn_id, started_at)
            .await;

        match prepare_result {
            Ok(_) if empty_literal.is_some() => {
                // The members before the empty literal prepared cleanly, so
                // the literal decides: roll them back.
                if let Err(e) = self
                    .execute_rollback_phase(&account_keyspace, run_ops, txn_id)
                    .await
                {
                    tracing::error!("transact_write: rollback failed for txn {txn_id}: {e}");
                }
                self.record_cancelled_token(idempotency).await;
                Err(decide(vec![CancellationReason::none(); run_ops.len()]))
            }
            Ok(computed_items) => {
                // Fill in the UPDATE post-images and every op's pre-commit
                // image now that PREPARE has read them.
                for (ledger_op, (computed, pre_commit)) in
                    ledger_ops.iter_mut().zip(computed_items.iter())
                {
                    if let Some(data) = computed {
                        ledger_op.item_data = Some(data.clone());
                    }
                    ledger_op.pre_commit_item_data = pre_commit.clone();
                }
                // Update ledger blob with full data before transitioning to COMMITTING
                self.update_ledger_blob(&account_keyspace, txn_id, &ledger_ops)
                    .await?;
                // T4.3: COMMIT phase
                let prepared_items: Vec<Option<String>> =
                    computed_items.iter().map(|(c, _)| c.clone()).collect();
                self.execute_commit_phase(
                    &account_keyspace,
                    ops,
                    &prepared_items,
                    txn_id,
                    started_at,
                )
                .await?;
                // The write has committed: mark the token first, so a send of
                // the same request answers as a replay even if an image below
                // fails to parse.
                self.mark_token_committed(idempotency).await;
                // The (old, new) image of each member: PREPARE's read for the
                // old one, the request's item (Put) or the computed post-image
                // (Update) for the new one.
                ops.iter()
                    .zip(&computed_items)
                    .map(|(op, (post, pre))| {
                        let parse = |json: &Option<String>| {
                            json.as_deref()
                                .map(serde_json::from_str::<Item>)
                                .transpose()
                                .map_err(|e| StorageError::Internal(e.to_string()))
                        };
                        let new = match op {
                            TransactWriteOp::Put { item, .. } => Some((*item).clone()),
                            TransactWriteOp::Update { .. } => parse(post)?,
                            TransactWriteOp::Delete { .. }
                            | TransactWriteOp::ConditionCheck { .. } => None,
                        };
                        let old = match op {
                            TransactWriteOp::ConditionCheck { .. } => None,
                            _ => parse(pre)?,
                        };
                        Ok((old, new))
                    })
                    .collect()
            }
            Err(reasons) => {
                // T4.4: ROLLBACK phase
                tracing::debug!(
                    "transact_write: PREPARE failed ({} reasons), rolling back txn {txn_id}",
                    reasons.len()
                );
                if let Err(e) = self
                    .execute_rollback_phase(&account_keyspace, run_ops, txn_id)
                    .await
                {
                    // Rollback failures are recoverable by the background worker.
                    // Do not replace the original cancellation error.
                    tracing::error!("transact_write: rollback failed for txn {txn_id}: {e}");
                }
                // The request passed the key checks, so its token stays used,
                // as the service keeps it; the same request runs again (B5).
                self.record_cancelled_token(idempotency).await;
                // Key faults leave PREPARE under internal reason codes; the
                // shared resolver applies the service's precedence across
                // members and decides between a cancellation and a top-level
                // ValidationException.
                Err(decide(reasons))
            }
        }
    }

    /// Execute PREPARE phase: validate conditions and mark items with transaction ID.
    ///
    /// Returns `Ok(computed_items)` where each entry is `Some(item_data_json)` for
    /// UPDATE ops (the post-mutation state) and `None` for all other op types.
    ///
    /// PREPARE acquires each op's prepare marker in a key-sorted order rather than
    /// the caller's order. Two transactions touching the same items in opposite
    /// request order (`[a, b]` vs `[b, a]`) would otherwise each grab one marker
    /// and block on the other, both lose and retry, repeat — a livelock that
    /// starved throughput to a couple of transactions per second under
    /// contention. Acquiring in a globally consistent order means both
    /// transactions contend for the same item first: one wins cleanly, the other
    /// cancels immediately. The engine layer already rejects a transaction with
    /// duplicate target keys before this is reached, so the sort key is a total
    /// order over this transaction's ops with no ties.
    ///
    /// `reasons` and `computed` are still indexed by the caller's original
    /// position — only the *order markers are acquired in* changes, not the
    /// per-op results the client sees, which DynamoDB returns positionally.
    async fn execute_prepare_phase(
        &self,
        ops: &[TransactWriteOp<'_>],
        txn_id: Uuid,
        txn_timestamp: i64,
    ) -> Result<Vec<(Option<String>, Option<String>)>, Vec<CancellationReason>> {
        let mut reasons: Vec<CancellationReason> = vec![CancellationReason::none(); ops.len()];
        let mut computed: Vec<(Option<String>, Option<String>)> = vec![(None, None); ops.len()];
        let mut any_failed = false;

        let mut order: Vec<usize> = (0..ops.len()).collect();
        order.sort_by(|&a, &b| prepare_order_key(&ops[a]).cmp(&prepare_order_key(&ops[b])));

        for &i in &order {
            match self
                .prepare_single_operation(&ops[i], txn_id, txn_timestamp)
                .await
            {
                Ok(item_data) => computed[i] = item_data,
                Err(r) => {
                    any_failed = true;
                    reasons[i] = r;
                }
            }
        }

        if any_failed {
            Err(reasons)
        } else {
            crate::test_hooks::transact_prepared::after_prepare(transact_write_op_account_id(
                &ops[0],
            ))
            .await;
            Ok(computed)
        }
    }

    /// Serialize a pre-commit image for ledger persistence.
    fn pre_commit_json(existing: Option<&Item>) -> Result<Option<String>, CancellationReason> {
        existing
            .map(|item| {
                serde_json::to_string(item)
                    .map_err(|e| CancellationReason::validation_error(e.to_string()))
            })
            .transpose()
    }

    /// Prepare a single transactional operation.
    ///
    /// Returns `Ok(Some(item_data_json))` for UPDATE (the post-mutation state),
    /// `Ok(None)` for PUT/DELETE/CHECK and for an UPDATE that writes nothing
    /// because its actions only remove and the key holds no item, or
    /// `Err(reason)` on failure.
    async fn prepare_single_operation(
        &self,
        op: &TransactWriteOp<'_>,
        txn_id: Uuid,
        txn_timestamp: i64,
    ) -> Result<(Option<String>, Option<String>), CancellationReason> {
        match op {
            TransactWriteOp::Put {
                key_info,
                item,
                condition,
                maps,
                return_values_on_ccf,
                ..
            } => {
                // Validate item keys
                validation::validate_item_keys(
                    item,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(key_type_mismatch_cancel)?;

                // Read existing item
                let row = self
                    .fetch_item_for_transaction(key_info, item, None)
                    .await
                    .map_err(prepare_read_error_reason)?;
                let existing = &row.item;

                tracing::debug!(
                    "prepare Put: table={} pk_keys={:?} existing={}",
                    key_info.table_name,
                    item.keys().collect::<Vec<_>>(),
                    existing.is_some()
                );

                // On a Put member both secondary-index key checks run ahead of
                // the condition: a wrong type is a cancellation reason, an
                // empty value aborts the whole transaction.
                Self::cancel_on_index_key_type_mismatch(key_info, item)?;
                Self::abort_on_empty_index_key(
                    key_info,
                    item,
                    validation::SecondaryIndexEmptyContext::Item,
                )?;

                // Evaluate condition
                let empty = Item::new();
                eval_condition(
                    *condition,
                    existing.as_ref().unwrap_or(&empty),
                    maps,
                    *return_values_on_ccf,
                    existing.as_ref(),
                )?;

                // For new items (PUT), check partition_max_delete_timestamp
                if existing.is_none() {
                    self.check_partition_max_delete_timestamp(key_info, item, txn_timestamp)
                        .await?;
                }

                // Execute PREPARE, with create-race retry loop: on a
                // TransactionConflict, wait for the conflicting writer to commit
                // or roll back, then re-evaluate our condition (if any) against
                // its result before retrying. This is always correct — a
                // condition gets re-checked, and an unconditional write has
                // nothing to re-check but must still succeed (DynamoDB does not
                // let an unconditional write fail on contention) — regardless of
                // whether the item was absent or already existed when we read it;
                // "already existed" does not distinguish a late arrival to a
                // multi-writer create race from steady-state contention. An
                // earlier version of this comment proposed gating the wait on
                // `existing.is_none()` or on `condition.is_some()` to avoid
                // waiting on genuinely independent contention (e.g. two
                // transactions racing to update long-lived counters in opposite
                // orders — see `test_opposite_order_transactions_cancel_instead_of_failing`).
                // Both gates broke multi-writer create races past the first hop
                // or past the first writer (a late writer that only ever sees the
                // item as already-created never retries at all). The actual fix
                // for that latency problem is `execute_prepare_phase`'s key-sorted
                // PREPARE acquisition order (see its doc comment): it removes the
                // mutual-abort livelock that made repeated waits necessary in the
                // first place, so a single wait-and-retry here resolves quickly.
                let existing = self
                    .prepare_item_with_read_again(
                        key_info,
                        item,
                        txn_id,
                        txn_timestamp,
                        true,
                        row,
                        *condition,
                        maps,
                        *return_values_on_ccf,
                    )
                    .await?;
                Ok((None, Self::pre_commit_json(existing.as_ref())?))
            }
            TransactWriteOp::Delete {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
                ..
            } => {
                // Validate key
                validation::validate_key_only(
                    key,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(key_type_mismatch_cancel)?;

                // Read existing item
                let row = self
                    .fetch_item_for_transaction(key_info, key, None)
                    .await
                    .map_err(prepare_read_error_reason)?;
                let existing = &row.item;

                // Evaluate condition
                let empty = Item::new();
                eval_condition(
                    *condition,
                    existing.as_ref().unwrap_or(&empty),
                    maps,
                    *return_values_on_ccf,
                    existing.as_ref(),
                )?;

                // A *conditional* Delete of an ABSENT item (e.g. delete-if
                // attribute_not_exists(pk)) establishes a read-dependency on the
                // item staying absent, exactly like a ConditionCheck. It must
                // leave a conflict-detectable prepare marker so a concurrent
                // transaction that creates the item collides and one of them
                // cancels — otherwise two "delete-if-absent the other's key, then
                // put my key" transactions both commit (write skew). Plant the
                // same `created_to_prepare` INSERT ... IF NOT EXISTS marker
                // ConditionCheck uses; it is a phantom row removed on commit (the
                // Delete commit's `DELETE ... IF prepared_txn_id = ?`), on rollback,
                // and in recovery (the generic created_to_prepare cleanup).
                //
                // Gated on `condition.is_some()`: an *unconditional* delete of a
                // missing item must NOT plant the INSERT marker (DynamoDB lets
                // two such deletes serialize without mutual cancellation, see
                // test_deletes_of_missing_items_serialize); it takes the
                // UPDATE-IF marker below, as a delete of an item that already
                // exists does on the real row.
                let existing = if condition.is_some() && existing.is_none() {
                    self.check_partition_max_delete_timestamp(key_info, key, txn_timestamp)
                        .await?;
                    let mut attempt = 0u32;
                    loop {
                        attempt += 1;
                        match self
                            .prepare_item(key_info, key, txn_id, txn_timestamp, true, None, None)
                            .await
                        {
                            Ok(()) => break,
                            Err(r) if r.code == "TransactionConflict" && attempt < 5 => {
                                // Another transaction created the key between our
                                // read and prepare. Wait for it, then re-evaluate
                                // the condition against the committed winner — if
                                // the item now exists, a delete-if-not-exists
                                // condition fails and this transaction cancels.
                                let committed =
                                    self.wait_for_commit_and_read(key_info, key).await?;
                                match committed.item {
                                    Some(winner) => {
                                        eval_condition(
                                            *condition,
                                            &winner,
                                            maps,
                                            *return_values_on_ccf,
                                            Some(&winner),
                                        )?;
                                        // Condition still holds against the winner,
                                        // which now exists: no marker needed, the
                                        // winner's row provides conflict detection.
                                        break;
                                    }
                                    None => {
                                        // Winner rolled back; retry the marker.
                                    }
                                }
                            }
                            Err(r) => return Err(r),
                        }
                    }
                    None
                } else {
                    // Delete of an existing item (mark the real row), or an
                    // unconditional delete of a missing item (the UPDATE-IF
                    // marker on the absent row, which the commit's DELETE
                    // removes). When a single-item write or another
                    // transaction changed the row since the read, the marker
                    // fails, and the delete reads the row again and evaluates
                    // its condition again, as the Put arm does. A delete whose
                    // read again finds the key absent also takes the UPDATE-IF
                    // marker on the absent row.
                    self.prepare_item_with_read_again(
                        key_info,
                        key,
                        txn_id,
                        txn_timestamp,
                        false,
                        row,
                        *condition,
                        maps,
                        *return_values_on_ccf,
                    )
                    .await?
                };
                Ok((None, Self::pre_commit_json(existing.as_ref())?))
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
                // Validate key
                validation::validate_key_only(
                    key,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(key_type_mismatch_cancel)?;

                // Read existing item
                let TransactionRow {
                    item: mut existing,
                    mut version,
                    mut item_data,
                    ..
                } = self
                    .fetch_item_for_transaction(key_info, key, None)
                    .await
                    .map_err(prepare_read_error_reason)?;

                // Index-key checks, condition and apply, in the service's order.
                let mut item = Self::compute_transact_update(
                    key_info,
                    key,
                    existing.as_ref(),
                    actions,
                    *condition,
                    maps,
                    *return_values_on_ccf,
                )?;

                // Validate item size
                const MAX_ITEM_SIZE_BYTES: usize = 400 * 1024;
                validation::validate_item_size(&item, MAX_ITEM_SIZE_BYTES)
                    .map_err(|e| CancellationReason::validation_error(e.to_string()))?;

                // For new items, check partition_max_delete_timestamp
                if existing.is_none() {
                    self.check_partition_max_delete_timestamp(key_info, &item, txn_timestamp)
                        .await?;
                }

                // Execute PREPARE, with the same create-race retry loop as the
                // Put arm above — see its comment for why there is no gate on
                // `existing.is_none()`/`condition.is_some()`, and why
                // `execute_prepare_phase`'s key-sorted PREPARE order is what
                // actually keeps contended transactions fast.
                let mut attempt = 0u32;
                loop {
                    attempt += 1;
                    match self
                        .prepare_item(
                            key_info,
                            key,
                            txn_id,
                            txn_timestamp,
                            existing.is_none(),
                            version,
                            item_data.as_deref(),
                        )
                        .await
                    {
                        Ok(()) => break,
                        Err(r) if r.code == "TransactionConflict" && attempt < 5 => {
                            // Recompute over the winner's committed image (or
                            // over the key alone if the winner rolled back or a
                            // single-item delete removed the row), through the
                            // same sequence as the first pass.
                            let committed = self
                                .fetch_item_for_transaction(key_info, key, None)
                                .await
                                .map_err(prepare_read_error_reason)?;
                            existing = committed.item;
                            version = committed.version;
                            item_data = committed.item_data;
                            item = Self::compute_transact_update(
                                key_info,
                                key,
                                existing.as_ref(),
                                actions,
                                *condition,
                                maps,
                                *return_values_on_ccf,
                            )?;
                        }
                        // Retries exhausted: surface as a conflict, matching
                        // DynamoDB's behaviour for persistent write contention.
                        Err(r) => return Err(r),
                    }
                }

                // REMOVE and DELETE on a key that holds no item change nothing:
                // the service writes no item and emits no stream record (issue
                // #510). The actions ran above for their validation errors, and
                // the PREPARE marker planted above stays, so a concurrent
                // transaction that creates the key still collides, as it does
                // for a ConditionCheck on an absent item. No `item_data` in the
                // ledger tells COMMIT, and recovery, to remove the marker
                // instead of writing an item.
                if existing.is_none() && expression::removes_only(actions) {
                    return Ok((None, Self::pre_commit_json(existing.as_ref())?));
                }

                // Return the computed final item so the caller can update the ledger blob
                let item_json = serde_json::to_string(&item)
                    .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
                Ok((Some(item_json), Self::pre_commit_json(existing.as_ref())?))
            }
            TransactWriteOp::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
            } => {
                // Validate key
                validation::validate_key_only(
                    key,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(key_type_mismatch_cancel)?;

                // Read existing item
                let mut existing = self
                    .fetch_item_for_transaction(key_info, key, None)
                    .await
                    .map_err(prepare_read_error_reason)?
                    .item;

                // Evaluate condition
                let empty = Item::new();
                let check_against = existing.as_ref().unwrap_or(&empty);
                eval_condition(
                    Some(condition),
                    check_against,
                    maps,
                    *return_values_on_ccf,
                    existing.as_ref(),
                )?;

                // A ConditionCheck on an ABSENT item must still leave a
                // conflict-detectable prepare marker, so a concurrent transaction
                // that creates the item collides and one of them cancels (otherwise
                // two "check absent, then write the other's key" transactions both
                // commit — write skew). Plant the same `created_to_prepare`
                // INSERT ... IF NOT EXISTS marker Put/Update use. The marker is a
                // phantom row with no real item; it is removed on commit (below in
                // commit_single_operation's ConditionCheck arm) and on rollback (the
                // created_to_prepare DELETE path). For an item that already exists,
                // the existing prepared_txn_id fencing provides conflict detection,
                // so no new marker is planted.
                if existing.is_none() {
                    self.check_partition_max_delete_timestamp(key_info, key, txn_timestamp)
                        .await?;
                    let mut attempt = 0u32;
                    loop {
                        attempt += 1;
                        match self
                            .prepare_item(key_info, key, txn_id, txn_timestamp, true, None, None)
                            .await
                        {
                            Ok(()) => break,
                            Err(r) if r.code == "TransactionConflict" && attempt < 5 => {
                                // Another transaction created/grabbed the key between
                                // our read and prepare. Wait for it, then re-evaluate
                                // the condition against the committed winner.
                                let committed =
                                    self.wait_for_commit_and_read(key_info, key).await?;
                                match committed.item {
                                    Some(winner) => {
                                        eval_condition(
                                            Some(condition),
                                            &winner,
                                            maps,
                                            *return_values_on_ccf,
                                            Some(&winner),
                                        )?;
                                        // Condition still holds against the winner,
                                        // which now exists: no marker needed, the
                                        // winner's row provides conflict detection.
                                        existing = Some(winner);
                                        break;
                                    }
                                    None => {
                                        // Winner rolled back; retry the insert marker.
                                        existing = None;
                                    }
                                }
                            }
                            Err(r) => return Err(r),
                        }
                    }
                }

                Ok((None, Self::pre_commit_json(existing.as_ref())?))
            }
        }
    }

    /// Execute COMMIT phase: apply changes and update ledger.
    ///
    /// `prepared_items` holds, per op, the post-image PREPARE computed (the
    /// first half of each `prepare_single_operation` result).
    ///
    /// A stream record needs the image the item held before this transaction
    /// touched it, to tell an insert from a modify and to carry OldImage. Each
    /// arm reads it here, from the row together with its `created_to_prepare`
    /// column, and applies the rule in `commit_old_image`: a row PREPARE
    /// planted has no old image, otherwise the old image is the row's
    /// `item_data`, which may itself be absent.
    ///
    /// The row's `item_data` alone would not do, because PREPARE plants a
    /// placeholder row for a key that was absent, carrying the request's own
    /// item for a Put and the bare key for an Update; `created_to_prepare` is
    /// what tells that row from a pre-existing one. The commit reads the row
    /// again under its own fence for the version it advances and for
    /// `created_to_prepare`. Reading at commit time costs one round trip per
    /// streamed Put and Delete op; the Update arm reads the row anyway.
    async fn execute_commit_phase(
        &self,
        account_keyspace: &str,
        ops: &[TransactWriteOp<'_>],
        prepared_items: &[Option<String>],
        txn_id: Uuid,
        txn_timestamp: i64,
    ) -> Result<(), StorageError> {
        // Update ledger state to 'committing'
        self.update_ledger_state(account_keyspace, txn_id, TransactionState::Committing)
            .await?;
        // The recovery worker commits a transaction whose ledger row is
        // COMMITTING, so a read that fails from here on has not kept the
        // request from applying.
        self.commit_members(account_keyspace, ops, prepared_items, txn_id, txn_timestamp)
            .await
            .map_err(crate::cassandra_util::written)
    }

    /// The COMMIT phase after the ledger row is COMMITTING.
    async fn commit_members(
        &self,
        account_keyspace: &str,
        ops: &[TransactWriteOp<'_>],
        prepared_items: &[Option<String>],
        txn_id: Uuid,
        txn_timestamp: i64,
    ) -> Result<(), StorageError> {
        crate::test_hooks::read_after_write_error(account_keyspace).map_or(Ok(()), Err)?;

        // Capture the pre-commit image of every item on a TTL-enabled table.
        // Reconciliation needs it to retire the expiration entry the item had
        // *before* this transaction: unlike an ordinary write, a transactional
        // write cannot carry the queue delete in the same batch as the base
        // mutation, so without this a changed or removed TTL leaves its old
        // entry behind until that entry's original due time.
        let mut pre_commit_images: Vec<Option<Item>> = Vec::with_capacity(ops.len());
        for op in ops {
            let image = match op {
                TransactWriteOp::Put { key_info, item, .. } => {
                    self.pre_commit_ttl_image(key_info, item).await?
                }
                TransactWriteOp::Update { key_info, key, .. }
                | TransactWriteOp::Delete { key_info, key, .. } => {
                    self.pre_commit_ttl_image(key_info, key).await?
                }
                TransactWriteOp::ConditionCheck { .. } => None,
            };
            pre_commit_images.push(image);
        }

        // The system GSI delay, read live at most once for the whole
        // transaction, and only if some item's table has a GSI that follows
        // the system setting (see `commit_secondary_effects`).
        let sys_delay = tokio::sync::OnceCell::new();

        // TODO: Execute COMMIT operations for each item in parallel
        // For now, sequential execution
        for (member, (op, prepared_item)) in ops.iter().zip(prepared_items).enumerate() {
            crate::test_hooks::transact_prepared::before_commit_of_member(
                transact_write_op_account_id(op),
                member,
            )
            .await?;
            self.commit_single_operation(
                op,
                prepared_item.as_deref(),
                txn_id,
                txn_timestamp,
                &sys_delay,
            )
            .await?;
        }

        for (op, old_image) in ops.iter().zip(&pre_commit_images) {
            match op {
                TransactWriteOp::Put { key_info, item, .. } => {
                    self.reconcile_ttl_transition(key_info, old_image.as_ref(), Some(item))
                        .await?;
                }
                TransactWriteOp::Update { key_info, key, .. } => {
                    let new_image = self.get_item_quorum(key_info, key).await?;
                    self.reconcile_ttl_transition(key_info, old_image.as_ref(), new_image.as_ref())
                        .await?;
                }
                TransactWriteOp::Delete { key_info, .. } => {
                    self.reconcile_ttl_transition(key_info, old_image.as_ref(), None)
                        .await?;
                }
                TransactWriteOp::ConditionCheck { .. } => {}
            }
        }

        // Delete transaction from ledger
        self.delete_ledger_entry(account_keyspace, txn_id).await?;

        Ok(())
    }

    /// Execute ROLLBACK phase: clean up prepared items.
    ///
    /// Every op is rolled back, even after the rollback of one fails, for
    /// example on a database error, so that the ops after it do not keep this
    /// transaction's markers. If an op failed, the ledger entry stays for the
    /// recovery worker, whose statements apply only to a row that holds this
    /// transaction's marker. The first error is returned. Both callers log it
    /// and build their answer without it: from the reasons of PREPARE, or
    /// from the empty index-key literal after the members that prepared.
    async fn execute_rollback_phase(
        &self,
        account_keyspace: &str,
        ops: &[TransactWriteOp<'_>],
        txn_id: Uuid,
    ) -> Result<(), StorageError> {
        // Update ledger state to 'rollback' (uses CANCELLING state)
        self.update_ledger_state(account_keyspace, txn_id, TransactionState::Cancelling)
            .await?;

        // TODO: Execute ROLLBACK operations for each item in parallel
        // For now, sequential execution
        let mut first_error = None;
        for op in ops {
            if let Err(e) = self.rollback_single_operation(op, txn_id).await {
                tracing::error!("execute_rollback_phase: rollback_single_operation failed: {e}");
                first_error.get_or_insert(e);
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }

        // Delete transaction from ledger
        self.delete_ledger_entry(account_keyspace, txn_id).await?;

        Ok(())
    }
}

/// Evaluate a condition expression, returning a `CancellationReason` on failure.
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

/// Extract `account_id` from a `TransactWriteOp`.
fn transact_write_op_account_id<'a>(op: &'a TransactWriteOp<'_>) -> &'a str {
    &transact_write_op_key_info(op).account_id
}

/// The table metadata of a `TransactWriteOp`.
fn transact_write_op_key_info<'a>(op: &'a TransactWriteOp<'_>) -> &'a TableKeyInfo {
    match op {
        TransactWriteOp::Put { key_info, .. }
        | TransactWriteOp::Delete { key_info, .. }
        | TransactWriteOp::Update { key_info, .. }
        | TransactWriteOp::ConditionCheck { key_info, .. } => key_info,
    }
}

impl CassandraEngine {
    /// Serialize `TransactWriteOps` to JSON for ledger storage.
    /// Build initial `LedgerOp`s from the request ops.
    ///
    /// Written to the ledger before PREPARE starts. Contains pk/sk so a crash
    /// during PREPARE can be rolled back. `item_data` for UPDATE is `None` here
    /// and filled in after PREPARE succeeds (before transitioning to COMMITTING).
    fn initial_ledger_ops(ops: &[TransactWriteOp<'_>]) -> Result<Vec<LedgerOp>, StorageError> {
        ops.iter()
            .map(|op| {
                let (op_type, key_info, key) = match op {
                    TransactWriteOp::Put { key_info, item, .. } => ("PUT", *key_info, *item),
                    TransactWriteOp::Delete { key_info, key, .. } => ("DELETE", *key_info, *key),
                    TransactWriteOp::Update { key_info, key, .. } => ("UPDATE", *key_info, *key),
                    TransactWriteOp::ConditionCheck { key_info, key, .. } => {
                        ("CHECK", *key_info, *key)
                    }
                };
                let pk = composite_pk_to_text(key, &key_info.key_schema)?;
                // Store sk_col/sk_val for recovery without type-checking the value.
                // A type mismatch is caught later by validate_key_only in
                // prepare_single_operation; failing here would surface as
                // StorageError::Internal instead of TransactionCanceledException.
                let (sk_col, sk_val) = if let Some((sk_name, sk_type)) =
                    sk_info(&key_info.key_schema, &key_info.attribute_definitions)
                {
                    let sk_value = key
                        .get(sk_name)
                        .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
                    let col = sk_column(sk_type).to_owned();
                    let val = match sk_value {
                        AttributeValue::S(s) => s.clone(),
                        AttributeValue::N(n) => n.clone(),
                        AttributeValue::B(b) => {
                            use base64::Engine as _;
                            base64::engine::general_purpose::STANDARD.encode(b)
                        }
                        // Any other type will be caught by validate_key_only.
                        _ => String::new(),
                    };
                    (Some(col), Some(val))
                } else {
                    (None, None)
                };
                // For PUT, item_data is known immediately.
                // For UPDATE, item_data is filled in after PREPARE (update_ledger_blob).
                // For DELETE and CHECK, item_data is never needed.
                let item_data = if op_type == "PUT" {
                    let item = match op {
                        TransactWriteOp::Put { item, .. } => *item,
                        _ => unreachable!(),
                    };
                    Some(
                        serde_json::to_string(item)
                            .map_err(|e| StorageError::Internal(e.to_string()))?,
                    )
                } else {
                    None
                };
                Ok(LedgerOp {
                    op: op_type.to_owned(),
                    table_id: key_info.table_id.clone(),
                    pk,
                    sk_col,
                    sk_val,
                    item_data,
                    pre_commit_item_data: None,
                })
            })
            .collect()
    }

    /// Check and reserve an account-scoped idempotency token.
    ///
    /// Returns `Ok(())` when the token is freshly reserved, or taken back from
    /// a cancellation of the same request. The row then holds the request's
    /// fingerprint after [`RUNNING_TOKEN_PREFIX`] until the request commits
    /// ([`Self::mark_token_committed`]) or is cancelled
    /// ([`Self::record_cancelled_token`]).
    /// Returns `Err(IdempotentReplay)` / `Err(IdempotentMismatch)` when already present.
    /// Returns `Err(TransactionInProgress)` when another send of the same
    /// request holds the token and still runs, or won the reservation or the
    /// take.
    async fn check_idempotency_token(
        &self,
        keyspace: &str,
        account_id: &str,
        token: &str,
        fingerprint: &str,
    ) -> Result<(), StorageError> {
        let select_query = format!(
            "SELECT fingerprint FROM {keyspace}.idempotency_tokens_by_account \
             WHERE account_id = ? AND \"token\" = ?"
        );

        // Fast path: token already present (common on retry).
        if let Some(row) = query_optional::<StorageError>(
            &self.session,
            &select_query,
            cdrs_tokio::query_values!(account_id, token),
            "check_idempotency_token",
        )
        .await?
        {
            let stored_fp: String = get_column(&row, "fingerprint", "check_idempotency_token")?;
            return self
                .answer_token_row(keyspace, account_id, token, fingerprint, &stored_fp)
                .await;
        }

        // Reserve with LWT to handle concurrent requests racing on the same token.
        // The row expires IDEMPOTENCY_TOKEN_TTL_SECONDS after this write, so
        // a send that fails before it commits or is cancelled leaves its
        // running row for 10 minutes (#837).
        let result = self
            .insert_token_row(
                keyspace,
                account_id,
                token,
                &running_token_fingerprint(fingerprint),
                "check_idempotency_token insert",
            )
            .await?;

        if !result {
            // Lost the LWT race: another send reserved the token between the
            // read above and the insert. Read it back to answer as the
            // service does (measured 2026-11-05): the same request still
            // running answers TransactionInProgressException, the same
            // request cancelled runs again, another request is the mismatch.
            let row = query_optional::<StorageError>(
                &self.session,
                &select_query,
                cdrs_tokio::query_values!(account_id, token),
                "check_idempotency_token recheck",
            )
            .await?;
            let Some(row) = row else {
                // The winner's row is gone already: let the client send again.
                return Err(StorageError::TransactionInProgress);
            };
            let stored_fp: String =
                get_column(&row, "fingerprint", "check_idempotency_token recheck")?;
            return self
                .answer_token_row(keyspace, account_id, token, fingerprint, &stored_fp)
                .await;
        }

        Ok(())
    }

    /// Write the token row with `fingerprint`, the time now and a TTL of
    /// [`IDEMPOTENCY_TOKEN_TTL_SECONDS`], unless the token has a row. The
    /// write is an LWT. Returns whether it applied.
    async fn insert_token_row(
        &self,
        keyspace: &str,
        account_id: &str,
        token: &str,
        fingerprint: &str,
        context: &str,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "INSERT INTO {keyspace}.idempotency_tokens_by_account \
             (account_id, \"token\", fingerprint, created_at) VALUES (?, ?, ?, ?) \
             IF NOT EXISTS USING TTL {IDEMPOTENCY_TOKEN_TTL_SECONDS}"
        );
        let now = crate::cassandra_util::now_millis();
        crate::cassandra_util::apply_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, token, fingerprint, now),
            context,
        )
        .await
    }

    /// Answer a request with `fingerprint` from the token row that holds
    /// `stored_fp` (see [`token_row`]): a running send of the same request
    /// answers `TransactionInProgress`, a committed one a replay, a
    /// cancelled one is taken back to run again, and another request is the
    /// mismatch.
    async fn answer_token_row(
        &self,
        keyspace: &str,
        account_id: &str,
        token: &str,
        fingerprint: &str,
        stored_fp: &str,
    ) -> Result<(), StorageError> {
        match token_row(stored_fp, fingerprint) {
            TokenRow::Replay => Err(StorageError::IdempotentReplay),
            TokenRow::Mismatch => Err(StorageError::IdempotentMismatch),
            TokenRow::InProgress => Err(StorageError::TransactionInProgress),
            TokenRow::Rerun => {
                self.take_cancelled_token(keyspace, account_id, token, fingerprint, stored_fp)
                    .await
            }
        }
    }

    /// Take back a token that a cancellation of the same request left
    /// (`stored_fp` is its `cancelled:` fingerprint) for this run. The take
    /// restarts the token's window of [`IDEMPOTENCY_TOKEN_TTL_SECONDS`]. Of two
    /// sends of the request at once one takes it, and the other answers
    /// `TransactionInProgress`, as the service does.
    async fn take_cancelled_token(
        &self,
        keyspace: &str,
        account_id: &str,
        token: &str,
        fingerprint: &str,
        stored_fp: &str,
    ) -> Result<(), StorageError> {
        let taken = self
            .swap_token_fingerprint(
                keyspace,
                account_id,
                token,
                stored_fp,
                &running_token_fingerprint(fingerprint),
                "check_idempotency_token rerun",
            )
            .await?;
        if taken {
            Ok(())
        } else {
            // Another send of the same request took it and is running.
            Err(StorageError::TransactionInProgress)
        }
    }

    /// Replace the fingerprint `from` of the token row with `to` and the time
    /// now, and restart the row's TTL of [`IDEMPOTENCY_TOKEN_TTL_SECONDS`].
    /// The write is an LWT, as every write of the row is, so it applies only
    /// while the row holds `from`. Returns whether it applied.
    async fn swap_token_fingerprint(
        &self,
        keyspace: &str,
        account_id: &str,
        token: &str,
        from: &str,
        to: &str,
        context: &str,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "UPDATE {keyspace}.idempotency_tokens_by_account \
             USING TTL {IDEMPOTENCY_TOKEN_TTL_SECONDS} \
             SET fingerprint = ?, created_at = ? \
             WHERE account_id = ? AND \"token\" = ? IF fingerprint = ?"
        );
        let now = crate::cassandra_util::now_millis();
        crate::cassandra_util::apply_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(to, now, account_id, token, from),
            context,
        )
        .await
    }

    /// Replace the running fingerprint of the request's token row with the
    /// plain fingerprint once the request has committed, so a send of the
    /// same request then answers as a replay. A failed write is logged: the
    /// row keeps the running fingerprint, so the same request answers
    /// `TransactionInProgress` until the row expires, 10 minutes after the
    /// reservation or the take. The mark writes the row with
    /// [`IDEMPOTENCY_TOKEN_TTL_SECONDS`], so the committed token stays used
    /// for 10 minutes from the commit.
    async fn mark_token_committed(&self, idempotency: Option<(&str, &str, &str)>) {
        let Some((account_id, token, fingerprint)) = idempotency else {
            return;
        };
        let keyspace = self.catalog_keyspace();
        let mark_query = format!(
            "UPDATE {keyspace}.idempotency_tokens_by_account \
             USING TTL {IDEMPOTENCY_TOKEN_TTL_SECONDS} \
             SET fingerprint = ? WHERE account_id = ? AND \"token\" = ? IF fingerprint = ?"
        );
        let marked: Result<bool, StorageError> = crate::cassandra_util::apply_lwt(
            &self.session,
            &mark_query,
            cdrs_tokio::query_values!(
                fingerprint,
                account_id,
                token,
                running_token_fingerprint(fingerprint)
            ),
            "mark_token_committed",
        )
        .await;
        match marked {
            Ok(true) => {}
            Ok(false) => tracing::warn!(
                "mark_token_committed: the token row no longer holds the running fingerprint"
            ),
            Err(e) => tracing::warn!("mark_token_committed failed (the token stays running): {e}"),
        }
    }

    /// Keep a reserved token used after its request was cancelled past the
    /// request-level key checks, as the service keeps it: replace the running
    /// fingerprint of the request's token row with
    /// [`extenddb_storage::cancelled_token_fingerprint`], or write a row with
    /// it when the send's row expired, so a different request with the token
    /// answers `IdempotentParameterMismatchException` and the same request
    /// runs again (B5: a retry is not answered as a replay of a write that
    /// never happened). Either write gives the row a TTL of
    /// [`IDEMPOTENCY_TOKEN_TTL_SECONDS`], so the token stays used for
    /// 10 minutes from the last cancellation (measured 2026-11-05).
    ///
    /// Both writes are LWTs, as every write of the row is: the UPDATE applies
    /// only to a row that holds the request's running fingerprint, and the
    /// INSERT only where the token has no row.
    async fn record_cancelled_token(&self, idempotency: Option<(&str, &str, &str)>) {
        let Some((account_id, token, fingerprint)) = idempotency else {
            return;
        };
        let keyspace = self.catalog_keyspace();
        let cancelled_fp = extenddb_storage::cancelled_token_fingerprint(fingerprint);
        let cancelled = match self
            .swap_token_fingerprint(
                &keyspace,
                account_id,
                token,
                &running_token_fingerprint(fingerprint),
                &cancelled_fp,
                "record_cancelled_token",
            )
            .await
        {
            // The send's row expired while it ran: store the cancelled token
            // unless another send or request reserved the token since.
            Ok(false) => {
                self.insert_token_row(
                    &keyspace,
                    account_id,
                    token,
                    &cancelled_fp,
                    "record_cancelled_token insert",
                )
                .await
            }
            other => other,
        };
        match cancelled {
            Ok(true) => {}
            // Another send or request holds the token row: leave it.
            Ok(false) => tracing::warn!(
                "record_cancelled_token: the token row no longer holds the running fingerprint"
            ),
            // If the write did not apply, the token row stays as it was. A
            // running row of the request answers a different request with the
            // mismatch and the same request with TransactionInProgress (#837)
            // until it expires 10 minutes after the reservation or the take.
            // The request keeps its own answer.
            Err(e) => tracing::warn!("record_cancelled_token failed: {e}"),
        }
    }

    /// Fetch an item for transaction, as a [`Stmt::Read`](crate::cassandra_util::Stmt::Read)
    /// of [`fetch_row_for_transaction`](Self::fetch_row_for_transaction): its
    /// `item_data` and the `version` PREPARE binds in its marker's fence.
    ///
    /// If `skip_txn_id` is `Some(id)`, rows prepared by that transaction are
    /// read directly (the caller owns that PREPARE and must not wait on itself).
    async fn fetch_item_for_transaction(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        skip_txn_id: Option<Uuid>,
    ) -> Result<TransactionRow, StorageError> {
        self.fetch_row_for_transaction(
            key_info,
            key,
            skip_txn_id,
            crate::cassandra_util::Stmt::Read,
        )
        .await
    }

    /// Plant a Put or Delete member's PREPARE marker on `row`, the row its
    /// read returned, and return the item of the row the marker holds. When
    /// the marker fails with `TransactionConflict` (a writer won the INSERT
    /// race, another transaction holds the row, or a single-item write
    /// changed the row since the read), read the row again, waiting for a
    /// transaction that holds it, evaluate the member's condition over what
    /// the key holds now, and plant the marker again, five markers at most.
    /// With `insert_when_absent` (a Put), an absent key takes the INSERT
    /// marker; otherwise it takes the UPDATE-IF marker.
    #[allow(clippy::too_many_arguments)]
    async fn prepare_item_with_read_again(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        txn_id: Uuid,
        txn_timestamp: i64,
        insert_when_absent: bool,
        mut row: TransactionRow,
        condition: Option<&extenddb_core::expression::Expr>,
        maps: &ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
    ) -> Result<Option<Item>, CancellationReason> {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match self
                .prepare_item(
                    key_info,
                    key,
                    txn_id,
                    txn_timestamp,
                    insert_when_absent && row.item.is_none(),
                    row.version,
                    row.item_data.as_deref(),
                )
                .await
            {
                Ok(()) => return Ok(row.item),
                Err(r) if r.code == "TransactionConflict" && attempt < 5 => {
                    row = self
                        .fetch_item_for_transaction(key_info, key, None)
                        .await
                        .map_err(prepare_read_error_reason)?;
                    eval_condition(
                        condition,
                        row.item.as_ref().unwrap_or(&Item::new()),
                        maps,
                        return_values_on_ccf,
                        row.item.as_ref(),
                    )?;
                }
                // Retries exhausted: surface as a conflict, matching
                // DynamoDB's behaviour for persistent write contention.
                Err(r) => return Err(r),
            }
        }
    }

    /// Fetch a row for transaction: its `item_data`, whether PREPARE created
    /// the row (from `created_to_prepare`), and its `version`, which PREPARE
    /// binds in the fence of its marker and COMMIT needs to compute the
    /// version it stores and the write timestamp of the index rows it
    /// produces (`data::version`).
    ///
    /// The flag is `false` when there is no row, when the row was not planted by
    /// a PREPARE, and when the row had to be read through
    /// `wait_for_commit_and_read`, which returns another transaction's committed
    /// item, and therefore a real old image, with the version that commit wrote.
    ///
    /// `read` is the kind of the read. COMMIT reads its own fenced row as a
    /// [`Stmt::SerialRead`](crate::cassandra_util::Stmt::SerialRead), at
    /// `LOCAL_SERIAL`: the read supplies the old image whose index rows
    /// the commit removes and the version it advances, and the commit's
    /// `IF prepared_txn_id = ?` checks neither, so a replica that missed the
    /// latest write must not answer it.
    async fn fetch_row_for_transaction(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        skip_txn_id: Option<Uuid>,
        read: crate::cassandra_util::Stmt,
    ) -> Result<TransactionRow, StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema)?;
        let (sk, sk_col) = resolve_sk(key_info, key)?;

        let Some(row) = super::select_by_pk_at(
            &self.session,
            &keyspace,
            &table,
            "item_data, version, prepared_txn_id, created_to_prepare, \
             last_committed_txn_timestamp",
            pk_text.as_str(),
            sk.as_ref(),
            sk_col.as_deref(),
            read,
        )
        .await?
        else {
            return Ok(TransactionRow::default());
        };
        let version: Option<i64> = row.get_by_name("version").ok().flatten();

        // If a *different* transaction has this row in PREPARE state, wait for
        // it to commit or roll back. Returning the PREPARE-state item
        // (key-only placeholder) would cause condition expressions like
        // attribute_not_exists(pk) to fail against stale data with no ALL_OLD.
        let prepared_txn_id: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        if prepared_txn_id.is_some() && prepared_txn_id != skip_txn_id {
            return self
                .wait_for_commit_and_read(key_info, key)
                .await
                .map_err(|e| {
                    // Preserve a TransactionConflict code and message (e.g. "Transaction
                    // is ongoing for the item" from a wait timeout) instead of flattening
                    // every reason to Internal, which callers surface as ValidationError.
                    if e.code == "TransactionConflict" {
                        StorageError::TransactionConflict(
                            e.message
                                .unwrap_or_else(|| "TransactionConflict".to_owned()),
                        )
                    } else {
                        StorageError::Internal(e.message.unwrap_or_default())
                    }
                });
        }

        let created_to_prepare: Option<bool> = row.get_by_name("created_to_prepare").ok().flatten();
        let last_committed: Option<i64> = row
            .get_by_name("last_committed_txn_timestamp")
            .ok()
            .flatten();
        // A row PREPARE planted has never had a transacted commit land on it:
        // only commit_put_or_update and recover_commit_op write
        // last_committed_txn_timestamp, and planting requires the row to be
        // absent. A release before this branch did not clear the flag on
        // commit, so a row it committed carries both; it is a committed item,
        // not a placeholder.
        let created_to_prepare = created_to_prepare == Some(true) && last_committed.is_none();

        let item_data: Option<String> = row.get_by_name("item_data").ok().flatten();
        let item = item_data
            .as_deref()
            .map(|item_data| {
                serde_json::from_str(item_data).map_err(|e| StorageError::Internal(e.to_string()))
            })
            .transpose()?;
        Ok(TransactionRow {
            item,
            created_to_prepare,
            version,
            item_data,
        })
    }
    /// Wait for a concurrently-prepared item to commit or roll back, then return
    /// its committed state.
    ///
    /// After losing an `INSERT IF NOT EXISTS` LWT race, the winning transaction
    /// may still be in PREPARE state. This method polls with a single SELECT of
    /// `item_data, version, prepared_txn_id` until `prepared_txn_id` is NULL,
    /// then returns:
    /// - a row with `Some(item)` and the version the commit wrote: the winner
    ///   committed; use as the re-read existing item.
    /// - a row with no item: the winner rolled back and deleted the row; the
    ///   caller should retry the insert.
    ///
    /// Returns `Err` only on infrastructure failure.
    async fn wait_for_commit_and_read(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> Result<TransactionRow, CancellationReason> {
        const MAX_POLLS: u32 = 20;
        const POLL_SLEEP_MS: u64 = 50;

        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema)
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
        let (sk, sk_col) = resolve_sk(key_info, key)
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;

        for _ in 0..MAX_POLLS {
            let row = select_by_pk(
                &self.session,
                &keyspace,
                &table,
                "item_data, version, prepared_txn_id, last_committed_txn_timestamp",
                pk_text.as_str(),
                sk.as_ref(),
                sk_col.as_deref(),
            )
            .await
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;

            let Some(row) = row else {
                // Row gone — winner rolled back and deleted it.
                return Ok(TransactionRow::default());
            };

            let prepared_txn_id: Option<uuid::Uuid> =
                row.get_by_name("prepared_txn_id").ok().flatten();
            let last_committed: Option<i64> = row
                .get_by_name("last_committed_txn_timestamp")
                .ok()
                .flatten();

            // Only treat the row as committed when prepared_txn_id is NULL
            // AND last_committed_txn_timestamp is set. This guards against a
            // stale replica that has cleared prepared_txn_id but not yet
            // propagated the updated item_data from commit_put_or_update.
            if prepared_txn_id.is_none() && last_committed.is_some() {
                let item_data: String = get_column::<String, StorageError>(
                    &row,
                    "item_data",
                    "wait_for_commit_and_read",
                )
                .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
                let item: Item = serde_json::from_str(&item_data)
                    .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
                return Ok(TransactionRow {
                    item: Some(item),
                    created_to_prepare: false,
                    version: row.get_by_name("version").ok().flatten(),
                    item_data: Some(item_data),
                });
            }

            tokio::time::sleep(Duration::from_millis(POLL_SLEEP_MS)).await;
        }

        // Timed out waiting — treat as conflict.
        Err(CancellationReason {
            code: "TransactionConflict".to_owned(),
            message: Some("Transaction is ongoing for the item".to_owned()),
            item: None,
        })
    }

    /// Check `partition_max_delete_timestamp` for new items.
    async fn check_partition_max_delete_timestamp(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        txn_timestamp: i64,
    ) -> Result<(), CancellationReason> {
        let account_keyspace = self.account_keyspace(&key_info.account_id);
        let table_name = data_table_name(&key_info.table_id);

        let pk_text = composite_pk_to_text(key, &key_info.key_schema)
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;

        let query = format!(
            "SELECT partition_max_delete_timestamp FROM {account_keyspace}.{table_name} WHERE pk = ? LIMIT 1"
        );

        let result = self
            .session
            .run(
                Stmt::Read,
                &query,
                cdrs_tokio::query_values!(pk_text.as_str()),
            )
            .await
            .map_err(|e| {
                tracing::error!("check_partition_max_delete_timestamp: {e}");
                CancellationReason::validation_error("Database error".to_owned())
            })?;

        let body = result.response_body().map_err(|e| {
            tracing::error!("check_partition_max_delete_timestamp response_body: {e}");
            CancellationReason::validation_error("Database error".to_owned())
        })?;

        let rows = body.into_rows().unwrap_or_default();
        if let Some(row) = rows.into_iter().next() {
            let max_ts: Option<i64> = row
                .get_by_name("partition_max_delete_timestamp")
                .ok()
                .flatten();
            if let Some(max_ts) = max_ts
                && txn_timestamp <= max_ts
            {
                return Err(CancellationReason::validation_error(
                    "Item was deleted at a later timestamp".to_owned(),
                ));
            }
        }

        Ok(())
    }

    /// PREPARE an item: mark with transaction ID using LWT.
    ///
    /// For existing items: UPDATE with IF `prepared_txn_id` = null AND
    /// `version` = the version PREPARE's read returned (`version`). A
    /// single-item write that commits between that read and this marker
    /// moves `version` (`occ_write`, `delete_item`), and a delete leaves no
    /// row, which no non-null version matches, so the marker then fails and
    /// the caller re-reads; `IF prepared_txn_id = null` alone holds on both.
    /// A row whose `version` is null, as a transaction stored it before rows
    /// carried one, is fenced on `version = null AND item_data = ?` with the
    /// `item_data` the read returned (`item_data`, null for no row), because
    /// `version = null` alone also holds on a row a delete removed.
    /// For new items: INSERT with IF NOT EXISTS + `created_to_prepare=true`
    #[allow(clippy::too_many_arguments)]
    async fn prepare_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        txn_id: Uuid,
        txn_timestamp: i64,
        is_new_item: bool,
        version: Option<i64>,
        item_data: Option<&str>,
    ) -> Result<(), CancellationReason> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = super::ddl::data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema)
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?;

        let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());
        let (fence, fence_arg) = match version {
            Some(_) => ("version = ?", super::version::fence_value(version)),
            None => (
                "version = null AND item_data = ?",
                cdrs_tokio::types::value::Value::from(item_data),
            ),
        };

        crate::test_hooks::before_prepare_marker(&key_info.account_id).await;

        let result = if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions) {
            let sk_value = key.get(sk_name).ok_or_else(|| {
                CancellationReason::validation_error("missing sort key".to_owned())
            })?;
            let sk = parse_sk(sk_value, sk_type)
                .map_err(|e| CancellationReason::validation_error(e.to_string()))?;
            let sk_col = sk_column(sk_type);

            if is_new_item {
                let item_text = serde_json::to_value(key)
                    .map_err(|e| CancellationReason::validation_error(e.to_string()))?
                    .to_string();
                let query = format!(
                    "INSERT INTO {keyspace}.{ddb_table} (pk, {sk_col}, item_data, prepared_txn_id, prepared_txn_timestamp, created_to_prepare) \
                     VALUES (?, ?, ?, ?, ?, true) IF NOT EXISTS"
                );
                query_with_pk_sk_item_txnid_ts(&self.session, &query, pk_text.as_str(), &sk, &item_text, txn_id_bytes, txn_timestamp).await
            } else {
                let query = format!(
                    "UPDATE {keyspace}.{ddb_table} SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                     WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = null AND {fence}"
                );
                self.session
                    .run(
                        Stmt::Lwt,
                        &query,
                        cdrs_tokio::query_values!(
                            txn_id_bytes,
                            txn_timestamp,
                            pk_text.as_str(),
                            super::index::sk_to_value(&sk),
                            fence_arg
                        ),
                    )
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))
            }
        } else if is_new_item {
            let item_text = serde_json::to_value(key)
                .map_err(|e| CancellationReason::validation_error(e.to_string()))?
                .to_string();
            let query = format!(
                "INSERT INTO {keyspace}.{ddb_table} (pk, item_data, prepared_txn_id, prepared_txn_timestamp, created_to_prepare) \
                 VALUES (?, ?, ?, ?, true) IF NOT EXISTS"
            );
            self.session
                .run(Stmt::Lwt, &query, cdrs_tokio::query_values!(pk_text.as_str(), item_text, txn_id_bytes, txn_timestamp))
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        } else {
            let query = format!(
                "UPDATE {keyspace}.{ddb_table} SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = ? IF prepared_txn_id = null AND {fence}"
            );
            self.session
                .run(
                    Stmt::Lwt,
                    &query,
                    cdrs_tokio::query_values!(
                        txn_id_bytes,
                        txn_timestamp,
                        pk_text.as_str(),
                        fence_arg
                    ),
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        }
        .map_err(|e| {
            tracing::error!("prepare_item: {e}");
            CancellationReason::validation_error("Database error".to_owned())
        })?;

        match check_lwt_applied(&result, "prepare_item") {
            // The INSERT does not apply to a row that holds no item and no
            // transaction, such as a row that holds only
            // partition_max_delete_timestamp, which recovery of a Delete
            // wrote on a key with no row before #1684 was fixed. The key
            // holds no item, so PREPARE takes the row.
            Err(r) if is_new_item && r.code == "TransactionConflict" => {
                self.prepare_row_without_item(key_info, key, txn_id, txn_timestamp)
                    .await
            }
            applied => applied,
        }
    }

    /// PREPARE a new item on a row that holds no item and no transaction:
    /// write what the `INSERT ... IF NOT EXISTS` of `prepare_item` writes,
    /// `IF item_data = null AND prepared_txn_id = null`.
    async fn prepare_row_without_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        txn_id: Uuid,
        txn_timestamp: i64,
    ) -> Result<(), CancellationReason> {
        let to_reason = |e: StorageError| CancellationReason::validation_error(e.to_string());
        let keyspace = self.account_keyspace(&key_info.account_id);
        let table = data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema).map_err(to_reason)?;
        let (sk, sk_col) = resolve_sk(key_info, key).map_err(to_reason)?;
        let item_text = serde_json::to_value(key)
            .map_err(|e| CancellationReason::validation_error(e.to_string()))?
            .to_string();
        let mut query = format!(
            "UPDATE {keyspace}.{table} SET item_data = ?, prepared_txn_id = ?, \
             prepared_txn_timestamp = ?, created_to_prepare = true WHERE pk = ?"
        );
        let mut values = vec![
            cdrs_tokio::types::value::Value::from(item_text),
            Bytes::new(txn_id.as_bytes().to_vec()).into(),
            txn_timestamp.into(),
            cdrs_tokio::types::value::Value::from(pk_text.as_str()),
        ];
        if let (Some(sk), Some(sk_col)) = (&sk, &sk_col) {
            query.push_str(&format!(" AND {sk_col} = ?"));
            values.push(super::index::sk_to_value(sk));
        }
        query.push_str(" IF item_data = null AND prepared_txn_id = null");
        let result = self
            .session
            .run(
                Stmt::Lwt,
                &query,
                cdrs_tokio::query::QueryValues::SimpleValues(values),
            )
            .await
            .map_err(|e| {
                tracing::error!("prepare_item row without item: {e}");
                CancellationReason::validation_error("Database error".to_owned())
            })?;
        check_lwt_applied(&result, "prepare_item row without item")
    }

    /// COMMIT a single operation: apply changes.
    ///
    /// For Put/Update: Write final `item_data`, clear `prepared_txn_id`, set `last_committed_txn_timestamp`
    /// For Delete: Update `partition_max_delete_timestamp`, then delete the item
    ///
    /// `prepared_item` is the post-image PREPARE computed for an Update, as it
    /// went into the ledger. `None` there means the update writes nothing: its
    /// actions only remove, and the key held no item when PREPARE read it.
    /// PREPARE makes that decision and the ledger records it because recovery
    /// replays from the ledger, which carries `item_data` and not the update's
    /// actions. Ignored for the other three kinds.
    async fn commit_single_operation(
        &self,
        op: &TransactWriteOp<'_>,
        prepared_item: Option<&str>,
        txn_id: Uuid,
        txn_timestamp: i64,
        sys_delay: &tokio::sync::OnceCell<u64>,
    ) -> Result<(), StorageError> {
        let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());

        match op {
            TransactWriteOp::Put {
                key_info,
                item,
                stream,
                ..
            } => {
                // This transaction holds the row's PREPARE fence, so the row
                // read here is the one the commit replaces. The one read gives
                // the stream record its old image, the index sync the image
                // whose rows it removes, and the version the commit advances.
                // The item carries the key attributes, so it resolves the row
                // by itself.
                let row = self
                    .fetch_row_for_transaction(
                        key_info,
                        item,
                        Some(txn_id),
                        crate::cassandra_util::Stmt::SerialRead,
                    )
                    .await?;
                let old_image = commit_old_image(row.item, row.created_to_prepare);
                let next_version = super::version::next_row_version(row.version)?;
                let indexes = self.indexes_for_commit(key_info).await?;
                self.commit_put_or_update(
                    key_info,
                    item,
                    txn_id_bytes.clone(),
                    txn_timestamp,
                    next_version,
                )
                .await?;
                let (stream_stmt, stream_unstored) = self
                    .transact_stream_statement(
                        key_info,
                        stream.as_ref(),
                        old_image.as_ref(),
                        Some(item),
                    )
                    .unzip();
                self.commit_secondary_effects(
                    key_info,
                    old_image.as_ref(),
                    Some(item),
                    &indexes,
                    stream_stmt,
                    stream_unstored,
                    next_version,
                    sys_delay,
                )
                .await
            }
            TransactWriteOp::Update {
                key_info,
                key,
                actions,
                maps,
                stream,
                ..
            } => {
                // PREPARE recorded no post-image for an update whose actions
                // only remove on a key that held no item: it writes nothing
                // (issue #510). PREPARE left a created_to_prepare marker row
                // carrying the key, so remove that row rather than clear its
                // prepared_txn_id, which would leave a phantom later readers
                // see as an item. Same CQL as a ConditionCheck on an absent
                // item, and no index work follows.
                if prepared_item.is_none() {
                    return self.commit_condition_check(key_info, key, txn_id).await;
                }
                // Re-fetch and re-apply update (idempotent)
                let row = self
                    .fetch_row_for_transaction(
                        key_info,
                        key,
                        Some(txn_id),
                        crate::cassandra_util::Stmt::SerialRead,
                    )
                    .await?;
                let mut final_item = row.item.clone().unwrap_or_else(|| (*key).clone());
                expression::apply_update_validated(actions, &mut final_item, maps, &[], &[])
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                // The row was read before the base write, so it is still the
                // old image.
                let old_image = commit_old_image(row.item, row.created_to_prepare);
                let next_version = super::version::next_row_version(row.version)?;
                let indexes = self.indexes_for_commit(key_info).await?;
                self.commit_put_or_update(
                    key_info,
                    &final_item,
                    txn_id_bytes,
                    txn_timestamp,
                    next_version,
                )
                .await?;
                let (stream_stmt, stream_unstored) = self
                    .transact_stream_statement(
                        key_info,
                        stream.as_ref(),
                        old_image.as_ref(),
                        Some(&final_item),
                    )
                    .unzip();
                self.commit_secondary_effects(
                    key_info,
                    old_image.as_ref(),
                    Some(&final_item),
                    &indexes,
                    stream_stmt,
                    stream_unstored,
                    next_version,
                    sys_delay,
                )
                .await
            }
            TransactWriteOp::Delete {
                key_info,
                key,
                stream,
                ..
            } => {
                // The row as it stands before the delete, read under this
                // transaction's fence: the stream record's old image and the
                // image whose index rows the delete removes.
                let row = self
                    .fetch_row_for_transaction(
                        key_info,
                        key,
                        Some(txn_id),
                        crate::cassandra_util::Stmt::SerialRead,
                    )
                    .await?;
                let old_image = commit_old_image(row.item, row.created_to_prepare);
                // Taken from the version read under the fence, before the
                // commit's LWT, as the single-item delete takes its stamp
                // (`version::delete_stamp`).
                let delete_stamp = super::version::delete_stamp(row.version)?;
                let indexes = if old_image.is_some() {
                    self.indexes_for_commit(key_info).await?
                } else {
                    Vec::new()
                };
                let keyspace = self.account_keyspace(&key_info.account_id);
                let ddb_table = super::ddl::data_table_name(&key_info.table_id);
                let pk_text = composite_pk_to_text(key, &key_info.key_schema)?;

                // Step 1: Update partition_max_delete_timestamp
                // First, try to update if it's null (most common case - first delete in partition)
                let update_max_ts_null_query = format!(
                    "UPDATE {keyspace}.{ddb_table} SET partition_max_delete_timestamp = ? WHERE pk = ? \
                     IF partition_max_delete_timestamp = null"
                );

                let result = self
                    .session
                    .run(
                        Stmt::Lwt,
                        &update_max_ts_null_query,
                        cdrs_tokio::query_values!(txn_timestamp, pk_text.as_str()),
                    )
                    .await
                    .map_err(|e| {
                        tracing::error!(
                            "commit_single_operation (delete update partition_max): {e}"
                        );
                        StorageError::Internal("Database error".to_owned())
                    })?;

                // If that failed (column already has a value), try updating only if our timestamp is higher
                if check_lwt_applied(&result, "partition_max update").is_err() {
                    let update_max_ts_query = format!(
                        "UPDATE {keyspace}.{ddb_table} SET partition_max_delete_timestamp = ? WHERE pk = ? \
                         IF partition_max_delete_timestamp < ?"
                    );

                    let _result2 = self
                        .session
                        .run(
                            Stmt::Lwt,
                            &update_max_ts_query,
                            cdrs_tokio::query_values!(
                                txn_timestamp,
                                pk_text.as_str(),
                                txn_timestamp
                            ),
                        )
                        .await
                        .map_err(|e| {
                            tracing::error!(
                                "commit_single_operation (delete update partition_max compare): {e}"
                            );
                            StorageError::Internal("Database error".to_owned())
                        })?;
                    // We don't check LWT here - if another transaction set a higher timestamp, that's fine
                }

                // Step 2: Delete the item with LWT check
                let result = if let Some((sk_name, sk_type)) =
                    sk_info(&key_info.key_schema, &key_info.attribute_definitions)
                {
                    let sk_value = key
                        .get(sk_name)
                        .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
                    let sk = parse_sk(sk_value, sk_type)?;
                    let sk_col = sk_column(sk_type);
                    let delete_query = format!(
                        "DELETE FROM {keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = ?"
                    );
                    query_with_pk_sk_txnid(
                        &self.session,
                        &delete_query,
                        pk_text.as_str(),
                        &sk,
                        txn_id_bytes,
                    )
                    .await
                } else {
                    let delete_query = format!(
                        "DELETE FROM {keyspace}.{ddb_table} WHERE pk = ? IF prepared_txn_id = ?"
                    );
                    self.session
                        .run(Stmt::Lwt, &delete_query, cdrs_tokio::query_values!(pk_text.as_str(), txn_id_bytes))
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))
                }
                .map_err(|e| {
                    tracing::error!("commit_single_operation (delete): {e}");
                    StorageError::Internal("Database error".to_owned())
                })?;

                check_lwt_applied(&result, "commit_single_operation").map_err(|_| {
                    StorageError::Internal("Transaction conflict during commit".to_owned())
                })?;
                // A key that was already absent has no pre-image: the record
                // builder then returns no statement and there are no index rows
                // to remove, so a transacted delete of a missing item writes
                // nothing more, as the single-item delete does.
                let (stream_stmt, stream_unstored) = self
                    .transact_stream_statement(key_info, stream.as_ref(), old_image.as_ref(), None)
                    .unzip();
                self.commit_secondary_effects(
                    key_info,
                    old_image.as_ref(),
                    None,
                    &indexes,
                    stream_stmt,
                    stream_unstored,
                    delete_stamp,
                    sys_delay,
                )
                .await
            }
            TransactWriteOp::ConditionCheck { key_info, key, .. } => {
                self.commit_condition_check(key_info, key, txn_id).await
            }
        }
    }

    /// COMMIT a ConditionCheck: remove the `created_to_prepare` marker left by
    /// PREPARE for a check against an item that was absent (see
    /// `prepare_single_operation`'s `ConditionCheck` arm). A ConditionCheck never
    /// materializes a real item, so on commit the marker row — if any — must be
    /// deleted rather than kept around as a phantom row with a cleared
    /// `prepared_txn_id`, which would make the key look present to later readers.
    /// A ConditionCheck against an item that already existed never plants a
    /// marker, so the `IF ... AND created_to_prepare = true` guard is a no-op
    /// there (nothing is deleted, nothing is harmed).
    async fn commit_condition_check(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        txn_id: Uuid,
    ) -> Result<(), StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = super::ddl::data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema)?;
        let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());

        let result = if let Some((sk_name, sk_type)) =
            sk_info(&key_info.key_schema, &key_info.attribute_definitions)
        {
            let sk_value = key
                .get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);
            let query = format!(
                "DELETE FROM {keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ? \
                 IF prepared_txn_id = ? AND created_to_prepare = true"
            );
            query_with_pk_sk_txnid(&self.session, &query, pk_text.as_str(), &sk, txn_id_bytes).await
        } else {
            let query = format!(
                "DELETE FROM {keyspace}.{ddb_table} WHERE pk = ? \
                 IF prepared_txn_id = ? AND created_to_prepare = true"
            );
            self.session
                .run(
                    Stmt::Lwt,
                    &query,
                    cdrs_tokio::query_values!(pk_text.as_str(), txn_id_bytes),
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        }
        .map_err(|e| {
            tracing::error!("commit_condition_check: {e}");
            StorageError::Internal("Database error".to_owned())
        })?;

        // Either outcome is fine: applied means the phantom marker was removed;
        // not-applied means there was no marker to remove (the checked item
        // already existed, or was never prepared by this txn).
        let _ = check_lwt_applied(&result, "commit_condition_check");
        Ok(())
    }

    /// Helper to commit a Put or Update operation.
    ///
    /// `next_version` is the version the row stores from here on
    /// (`data::version`). It is bound as a value rather than computed in CQL:
    /// `version + 1` on a row that PREPARE created leaves `version` null, and
    /// no ordinary write can then pass the `IF version = ?` fence.
    ///
    /// Clears `created_to_prepare` as well as `prepared_txn_id`. The column
    /// marks a row that exists only because a PREPARE planted it, and rollback
    /// deletes such a row: `rollback_single_operation` and `recover_rollback_op`
    /// run `DELETE .. IF prepared_txn_id = ? AND created_to_prepare = true`
    /// before they fall back to clearing the marker: `prepared_txn_id`, and in
    /// `recover_rollback_op` also `prepared_txn_timestamp`. A committed row that
    /// kept the flag would match that DELETE when a later transaction that
    /// touched the key was cancelled, and the committed item would be lost.
    /// Clearing the flag here makes the DELETE skip the row.
    ///
    /// Rows committed before this clearing existed still carry the flag, and a
    /// cancelled transaction still deletes them. The commit phase reads the
    /// flag too, to decide whether a mutation has an old image (see
    /// `commit_old_image`), and tells those rows apart by
    /// `last_committed_txn_timestamp`, which only a commit writes.
    async fn commit_put_or_update(
        &self,
        key_info: &TableKeyInfo,
        final_item: &Item,
        txn_id_bytes: Bytes,
        txn_timestamp: i64,
        next_version: i64,
    ) -> Result<(), StorageError> {
        let keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = super::ddl::data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(final_item, &key_info.key_schema)?;

        let item_json =
            serde_json::to_value(final_item).map_err(|e| StorageError::Internal(e.to_string()))?;
        let item_text = item_json.to_string();

        let result = if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions) {
            let sk_value = final_item.get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);

            let query = format!(
                "UPDATE {keyspace}.{ddb_table} SET item_data = ?, prepared_txn_id = NULL, created_to_prepare = false, version = ?, last_committed_txn_timestamp = ? \
                 WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = ?"
            );
            self.session
                .run(Stmt::Lwt, &query, cdrs_tokio::query::QueryValues::SimpleValues(vec![
                        item_text.as_str().into(),
                        next_version.into(),
                        txn_timestamp.into(),
                        cdrs_tokio::types::value::Value::from(pk_text.as_str()),
                        super::index::sk_to_value(&sk),
                        txn_id_bytes.into(),
                    ]))
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        } else {
            let query = format!(
                "UPDATE {keyspace}.{ddb_table} SET item_data = ?, prepared_txn_id = NULL, created_to_prepare = false, version = ?, last_committed_txn_timestamp = ? \
                 WHERE pk = ? IF prepared_txn_id = ?"
            );
            self.session
                .run(Stmt::Lwt, &query, cdrs_tokio::query_values!(item_text, next_version, txn_timestamp, pk_text.as_str(), txn_id_bytes))
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        }
        .map_err(|e| {
            tracing::error!("commit_put_or_update: {e}");
            StorageError::Internal("Database error".to_owned())
        })?;

        check_lwt_applied(&result, "commit_put_or_update")
            .map_err(|_| StorageError::Internal("Transaction conflict during commit".to_owned()))?;
        Ok(())
    }

    /// Build the stream record statement for one transacted mutation, or `None`
    /// when the table has no stream enabled or the mutation records nothing (a
    /// delete of a key that was already absent).
    ///
    /// Calls the same `stream_util::stream_record_statement` the single-item
    /// write paths call, with the same image pair, so a transacted write records
    /// the same event name, the same images for the table's view type, the same
    /// shard assignment and the same sequence-number clock as the equivalent
    /// `PutItem`, `UpdateItem` or `DeleteItem`.
    ///
    /// The statement takes its sequence number when it is built, so callers
    /// build it once the base write has been applied. A number taken earlier
    /// can be lower than the number of a record already published for a later
    /// write on the same shard.
    fn transact_stream_statement(
        &self,
        key_info: &TableKeyInfo,
        stream: Option<&StreamCapture>,
        old_item: Option<&Item>,
        new_item: Option<&Item>,
    ) -> Option<(String, crate::stream_util::UnstoredSequence)> {
        let capture = stream?;
        crate::stream_util::stream_record_statement(
            &self.account_keyspace(&key_info.account_id),
            &key_info.table_id,
            key_info,
            old_item,
            new_item,
            capture,
            &self.hlc,
            self.stream_retention_seconds,
        )
    }

    /// The table's index metadata, read before the base mutation commits.
    ///
    /// `fetch_indexes_for_table` is an uncached catalog read. Running it after
    /// the base LWT would make every record and index row wait a round trip
    /// behind an item that has already committed, widening the window in which
    /// a crash leaves the item mutated and its secondary effects unwritten.
    async fn indexes_for_commit(
        &self,
        key_info: &TableKeyInfo,
    ) -> Result<Vec<super::index::IndexMeta>, StorageError> {
        super::index::fetch_indexes_for_table(
            &key_info.table_id,
            &self.session,
            &self.catalog_keyspace(),
        )
        .await
    }

    /// Run the secondary-effects LOGGED BATCH for one committed transactional
    /// mutation: the LSI/GSI index rows and the stream record.
    ///
    /// Runs after the base-row LWT commit, since Cassandra does not allow LWT
    /// statements to be batched with writes to other partitions. The single-item
    /// paths have the same two-step shape for the same reason: `occ_write`
    /// commits the base row by LWT, then carries the index rows and the stream
    /// record in one LOGGED BATCH. A failure or crash after the base LWT leaves
    /// the index rows and the record unwritten; a retry does not write them, and
    /// recovery writes the index rows only for an operation whose commit it
    /// applies itself (`recover_transaction`).
    ///
    /// `index_old_item` is the image the index sync removes rows for and
    /// `new_item` the image it writes rows for; a delete passes `None` as
    /// `new_item`, so the batch removes the old image's rows. The stream
    /// record's own images are already baked into `stream_stmt`, and
    /// `stream_unstored` holds its number until the batches return.
    ///
    /// The index statements carry `stamp`, the version the commit stored (for
    /// a delete, the stamp above the deleted row's version), so its rows
    /// resolve in base-row commit order against any other writer's index
    /// batch; the queue rows and the stream record keep Cassandra's timestamp
    /// (`data::version`).
    ///
    /// The statements run as `secondary_effect_batches` groups them: one batch
    /// holding the index rows and the record together, or the index batch
    /// followed by the record as a batch of its own when the two are too large
    /// to share one. The queue row that `enqueue_async_indexes` adds for an
    /// asynchronous GSI goes into the index batch with the index rows.
    #[allow(clippy::too_many_arguments)]
    async fn commit_secondary_effects(
        &self,
        key_info: &TableKeyInfo,
        index_old_item: Option<&Item>,
        new_item: Option<&Item>,
        indexes: &[super::index::IndexMeta],
        stream_stmt: Option<String>,
        stream_unstored: Option<crate::stream_util::UnstoredSequence>,
        stamp: i64,
        sys_delay: &tokio::sync::OnceCell<u64>,
    ) -> Result<(), StorageError> {
        let data_keyspace = self.account_keyspace(&key_info.account_id);

        if indexes.is_empty() && stream_stmt.is_none() {
            return Ok(());
        }

        let mut batch = crate::cassandra_util::batch();
        let mut async_enqueued = 0;

        if !indexes.is_empty() {
            // Read live once for the transaction: the first item whose table
            // has a GSI following the system setting fills `sys_delay`, and
            // later items reuse it. An item with none reads nothing.
            let sys_delay = self.system_index_delay_once(indexes, sys_delay).await;
            super::index::sync_indexes_at(
                &mut batch,
                &data_keyspace,
                &key_info.key_schema,
                &key_info.attribute_definitions,
                indexes,
                index_old_item,
                new_item,
                sys_delay,
                Some(stamp),
            )?;

            async_enqueued = super::index::enqueue_async_indexes(
                &self.session,
                &mut batch,
                &data_keyspace,
                key_info,
                indexes,
                index_old_item,
                new_item,
                sys_delay,
                stamp,
            )
            .await?;
        }

        let index_batch = batch
            .build()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        crate::stream_util::run_record_batches(
            &self.session,
            secondary_effect_batches(index_batch, stream_stmt),
            stream_unstored,
            &key_info.account_id,
        )
        .await
        .map_err(|e| StorageError::Internal(format!("commit_secondary_effects batch: {e}")))?;

        if async_enqueued > 0 {
            self.gsi_queue.notify_workers();
        }

        Ok(())
    }
    /// ROLLBACK a single operation: clean up prepared state.
    ///
    /// For items created during PREPARE (`created_to_prepare=true)`: DELETE the item
    /// For existing items: Clear `prepared_txn_id` to restore unprepared state
    /// For a key with no item: release this transaction's marker row
    async fn rollback_single_operation(
        &self,
        op: &TransactWriteOp<'_>,
        txn_id: Uuid,
    ) -> Result<(), StorageError> {
        // A ConditionCheck on an item that existed at PREPARE time never writes a
        // marker (the item's own prepared_txn_id fencing handles conflicts), so
        // there is nothing to roll back for it. A ConditionCheck on an ABSENT item
        // plants a created_to_prepare marker (see prepare_single_operation) and
        // DOES need cleanup here. The generic logic below handles both: it reads
        // the row, returns at once if another writer's marker is on it, releases
        // this txn's marker when the key holds no item, and otherwise deletes a
        // created_to_prepare row or clears prepared_txn_id on a pre-existing one.
        let key_info = match op {
            TransactWriteOp::Put { key_info, .. }
            | TransactWriteOp::Delete { key_info, .. }
            | TransactWriteOp::Update { key_info, .. }
            | TransactWriteOp::ConditionCheck { key_info, .. } => key_info,
        };

        let key = match op {
            TransactWriteOp::Put { item, .. } => *item,
            TransactWriteOp::Delete { key, .. } | TransactWriteOp::Update { key, .. } => *key,
            TransactWriteOp::ConditionCheck { key, .. } => *key,
        };

        let keyspace = self.account_keyspace(&key_info.account_id);
        let ddb_table = super::ddl::data_table_name(&key_info.table_id);
        let pk_text = composite_pk_to_text(key, &key_info.key_schema)?;
        let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());

        // The statements below change the row only while it holds this
        // transaction's marker. Every marker write needs a row with no marker
        // or with the writer's own, and this transaction writes none after
        // PREPARE, so a row that holds another marker has nothing to roll
        // back: the read does not wait on it as PREPARE's read does.
        //
        // The read is at `LOCAL_SERIAL`, as COMMIT's read is: whether it finds
        // an item decides between the DELETE of PREPARE's placeholder and the
        // release below. A read at `LOCAL_QUORUM` does not see a PREPARE that
        // Paxos accepted and did not commit, as when PREPARE's answer was
        // lost. A read at `LOCAL_SERIAL` completes that proposal first.
        let (sk, sk_col) = resolve_sk(key_info, key)?;
        let read = Stmt::SerialRead;
        let row = super::select_by_pk_at(
            &self.session,
            &keyspace,
            &ddb_table,
            "item_data, prepared_txn_id",
            pk_text.as_str(),
            sk.as_ref(),
            sk_col.as_deref(),
            read,
        )
        .await?
        .filter(|_| !crate::test_hooks::rollback_read_missed(&key_info.account_id, &pk_text, read));
        let marker: Option<Uuid> = row
            .as_ref()
            .and_then(|row| row.get_by_name("prepared_txn_id").ok().flatten());
        if marker.is_some_and(|marker| marker != txn_id) {
            return Ok(());
        }
        let existing: Option<String> =
            row.and_then(|row| row.get_by_name("item_data").ok().flatten());

        // No item: PREPARE's UPDATE-IF of an unconditional Delete, or a Delete
        // whose read again finds the key absent, wrote the row. The row holds
        // only the two marker columns, the row shape a TTL claim writes. Clear
        // both if the marker is ours: clearing `prepared_txn_id` alone leaves
        // the row, and a later `INSERT ... IF NOT EXISTS` on the key fails.
        if existing.is_none() {
            return self.release_ttl_claim(key_info, key, txn_id).await;
        }

        crate::test_hooks::rollback_write_failure(&key_info.account_id, &pk_text)?;

        // Try DELETE first (for items created during PREPARE with created_to_prepare=true).
        // If that fails, fall back to clearing prepared_txn_id (for pre-existing items).
        let delete_result = if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions) {
            let sk_value = key.get(sk_name)
                .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
            let sk = parse_sk(sk_value, sk_type)?;
            let sk_col = sk_column(sk_type);

            let delete_query = format!(
                "DELETE FROM {keyspace}.{ddb_table} WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = ? AND created_to_prepare = true"
            );
            let update_query = format!(
                "UPDATE {keyspace}.{ddb_table} SET prepared_txn_id = null WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = ?"
            );

            let dr = query_with_pk_sk_txnid(&self.session, &delete_query, pk_text.as_str(), &sk, txn_id_bytes.clone())
                .await
                .map_err(|e| { tracing::error!("rollback delete: {e}"); e })?;
            if check_lwt_applied(&dr, "rollback delete").is_ok() {
                return Ok(());
            }
            query_with_pk_sk_txnid(&self.session, &update_query, pk_text.as_str(), &sk, txn_id_bytes).await
        } else {
            let delete_query = format!(
                "DELETE FROM {keyspace}.{ddb_table} WHERE pk = ? IF prepared_txn_id = ? AND created_to_prepare = true"
            );
            let update_query = format!(
                "UPDATE {keyspace}.{ddb_table} SET prepared_txn_id = null WHERE pk = ? IF prepared_txn_id = ?"
            );

            let dr = self.session
                .run(Stmt::Lwt, &delete_query, cdrs_tokio::query_values!(pk_text.as_str(), txn_id_bytes.clone()))
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
                .map_err(|e| { tracing::error!("rollback delete: {e}"); e })?;
            if check_lwt_applied(&dr, "rollback delete").is_ok() {
                return Ok(());
            }
            self.session
                .run(Stmt::Lwt, &update_query, cdrs_tokio::query_values!(pk_text.as_str(), txn_id_bytes))
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        }
        .map_err(|e| {
            tracing::error!("rollback_single_operation: {e}");
            StorageError::Internal("Database error".to_owned())
        })?;

        check_lwt_applied(&delete_result, "rollback update").unwrap_or(());
        Ok(())
    }

    /// Recover a single stale transaction found by the recovery worker.
    ///
    /// Reads the ledger entry, parses `LedgerOp`s, then resumes COMMIT or
    /// executes ROLLBACK depending on the recorded state.  Errors during
    /// individual item operations are logged but do not abort recovery of the
    /// remaining items; the ledger entry is deleted only when all items have
    /// been processed successfully.
    #[doc(hidden)]
    pub async fn recover_transaction(
        &self,
        keyspace: &str,
        txn_id: Uuid,
    ) -> Result<(), StorageError> {
        let entry = match self.read_ledger_entry(keyspace, txn_id).await? {
            Some(e) => e,
            None => return Ok(()), // already cleaned up
        };

        let ops = entry.parse_ops()?;
        let state = TransactionState::from_str(&entry.state);
        let txn_timestamp = entry.started_at;
        let mut first_error = None;

        match state {
            Some(TransactionState::Committing) => {
                let mut committed = Vec::with_capacity(ops.len());
                for op in &ops {
                    match self
                        .recover_commit_op(keyspace, op, txn_id, txn_timestamp)
                        .await
                    {
                        Ok(stamp) => committed.push((op, stamp)),
                        Err(e) => {
                            tracing::error!("recover_transaction commit op {txn_id}: {e}");
                            first_error.get_or_insert(e);
                        }
                    }
                }
                // Each op that did not fail is synced in this pass, also when
                // another op or another op's sync failed: a later pass finds
                // the row of a Delete gone, gets no stamp for it and leaves its
                // index rows.
                for (op, stamp) in committed {
                    // The ledger persists the pre-commit image at PREPARE, so
                    // recovery retires the queue entry the item had before the
                    // transaction as well as registering the committed one —
                    // the same transition the live commit path performs. That
                    // covers DELETE ops too, which previously left their old
                    // entry queued until its original due time. A ledger
                    // written before the field exists deserializes it as None,
                    // and recovery for it stays insert-only (the worker
                    // revalidates before deleting anything, so the stale entry
                    // is inert garbage, not a hazard).
                    // Index rows are synced for a row this recovery pass
                    // committed itself (`stamp` is the version it stored), and
                    // for a Put or Update whose live commit landed and whose row
                    // still holds the ledger's image (`stamp` is its current
                    // version). A row a later writer has rewritten is left to
                    // that writer, whose index batch carries a higher stamp.
                    let new = match op.op.as_str() {
                        "PUT" | "UPDATE" => op.item_data.as_deref(),
                        "DELETE" => None,
                        _ => continue,
                    };
                    let pre = op.pre_commit_item_data.as_deref();
                    let ttl = self
                        .reconcile_ttl_transition_by_table_id(&op.table_id, pre, new)
                        .await;
                    let index = match stamp {
                        Some(stamp) => {
                            self.recover_index_rows_by_table_id(&op.table_id, pre, new, stamp)
                                .await
                        }
                        None => Ok(()),
                    };
                    for e in [ttl, index].into_iter().filter_map(Result::err) {
                        tracing::error!("recover_transaction sync op {txn_id}: {e}");
                        first_error.get_or_insert(e);
                    }
                }
            }
            // PREPARING or CANCELLING (or unknown) → rollback
            _ => {
                for op in &ops {
                    if let Err(e) = self.recover_rollback_op(keyspace, op, txn_id).await {
                        tracing::error!("recover_transaction rollback op {txn_id}: {e}");
                        first_error.get_or_insert(e);
                    }
                }
            }
        }
        if let Some(e) = first_error {
            return Err(e);
        }

        self.delete_ledger_entry(keyspace, txn_id).await
    }

    /// The `version` of one base row, by its stored key text, read at
    /// `LOCAL_SERIAL` for the reason COMMIT reads its row there. Used by
    /// recovery, which has the ledger's key text rather than an item.
    async fn read_version_by_pk(
        &self,
        keyspace: &str,
        table: &str,
        pk: &str,
        sk: Option<&(extenddb_storage::util::SortKeyValue, String)>,
    ) -> Result<Option<i64>, StorageError> {
        let row = super::select_by_pk_at(
            &self.session,
            keyspace,
            table,
            "version",
            pk,
            sk.map(|(value, _)| value),
            sk.map(|(_, col)| col.as_str()),
            crate::cassandra_util::Stmt::SerialRead,
        )
        .await?;
        Ok(row.and_then(|row| row.get_by_name("version").ok().flatten()))
    }

    /// The version of a row the live COMMIT of this transaction wrote and
    /// nothing has rewritten since: no fence on it, `last_committed_txn_timestamp`
    /// equal to `txn_timestamp`, and `item_data` equal to the ledger's
    /// committed image. `None` for any other row. Read at `LOCAL_SERIAL`.
    async fn landed_commit_version(
        &self,
        keyspace: &str,
        table: &str,
        pk: &str,
        sk: Option<&(extenddb_storage::util::SortKeyValue, String)>,
        txn_timestamp: i64,
        item_data: &str,
    ) -> Result<Option<i64>, StorageError> {
        let Some(row) = super::select_by_pk_at(
            &self.session,
            keyspace,
            table,
            "item_data, version, prepared_txn_id, last_committed_txn_timestamp",
            pk,
            sk.map(|(value, _)| value),
            sk.map(|(_, col)| col.as_str()),
            crate::cassandra_util::Stmt::SerialRead,
        )
        .await?
        else {
            return Ok(None);
        };
        let prepared: Option<Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
        let committed_at: Option<i64> = row
            .get_by_name("last_committed_txn_timestamp")
            .ok()
            .flatten();
        if prepared.is_some() || committed_at != Some(txn_timestamp) {
            return Ok(None);
        }
        let stored: Option<String> = row.get_by_name("item_data").ok().flatten();
        let parse = |data: &str| serde_json::from_str::<Item>(data).ok();
        let same_image = match (stored.as_deref().and_then(parse), parse(item_data)) {
            (Some(stored), Some(ledger)) => stored == ledger,
            _ => false,
        };
        Ok(if same_image {
            row.get_by_name("version").ok().flatten()
        } else {
            None
        })
    }

    /// Re-run the index-row sync a committed operation would have performed
    /// had the process survived, from the two images the ledger kept: the
    /// pre-commit image recorded at PREPARE and the committed image. `stamp`
    /// is the version this recovery pass stored on the base row, so the batch
    /// is ordered against other writers' index batches exactly as the live
    /// commit's would have been. Callers reach here when the recovery commit
    /// fence applied, or for a Put or Update whose live commit landed and whose
    /// row nothing has rewritten since (`landed_commit_version`); a row a later
    /// writer owns is left to that writer.
    /// A ledger written before the pre-image field exists has no old image and
    /// the sync is insert-only: a key the transaction moved leaves its old row
    /// behind, the same class of leftover as before this sync existed.
    async fn recover_index_rows_by_table_id(
        &self,
        table_id: &str,
        old_item_data: Option<&str>,
        new_item_data: Option<&str>,
        stamp: i64,
    ) -> Result<(), StorageError> {
        if old_item_data.is_none() && new_item_data.is_none() {
            return Ok(());
        }
        let query = format!(
            "SELECT account_id, table_name FROM {}.tables WHERE table_id = ?",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(table_id),
            "recover_index_rows_by_table_id",
        )
        .await?;
        let Some(row) = rows.first() else {
            return Ok(());
        };
        let account_id: String =
            crate::cassandra_util::get_column(row, "account_id", "recover_index_rows_by_table_id")?;
        let table_name: String =
            crate::cassandra_util::get_column(row, "table_name", "recover_index_rows_by_table_id")?;
        let key_info = self.fetch_table_key_info(&account_id, &table_name).await?;
        let parse = |data: Option<&str>| -> Result<Option<Item>, StorageError> {
            data.map(|data| {
                serde_json::from_str(data).map_err(|error| {
                    StorageError::Internal(format!("Parse recovered item: {error}"))
                })
            })
            .transpose()
        };
        let old = parse(old_item_data)?;
        let new = parse(new_item_data)?;
        let indexes = self.indexes_for_commit(&key_info).await?;
        // Background recovery: the cached delay, not a live read, as the TTL
        // sweep does.
        let sys_delay = tokio::sync::OnceCell::new_with(Some(
            self.gsi_default_delay_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        ));
        // Recovery writes no stream record (issue #579), so the batch carries
        // the index rows alone.
        self.commit_secondary_effects(
            &key_info,
            old.as_ref(),
            new.as_ref(),
            &indexes,
            None,
            None,
            stamp,
            &sys_delay,
        )
        .await
    }

    /// Commit a single operation during recovery.
    ///
    /// PUT/UPDATE: write `item_data`, clear `prepared_txn_id`, set `last_committed_txn_timestamp`.
    /// DELETE: on a table with a sort key, update the static
    /// `partition_max_delete_timestamp` first; then delete the row.
    /// CHECK: delete the `created_to_prepare` marker if PREPARE planted one for an
    /// absent item; no-op if the checked item already existed.
    /// UPDATE with no `item_data`: a removal-only update on an absent key, which
    /// writes nothing (issue #510), so its marker is deleted like a CHECK's.
    ///
    /// Returns the version stamp this call committed the row under; for a Put
    /// or Update whose fence did not apply, the row's version when the live
    /// commit landed and nothing has rewritten the row since; otherwise `None`
    /// (a later writer has taken the row, a Delete the live commit already
    /// applied, and CHECK and an UPDATE with no `item_data`, which write no
    /// item).
    async fn recover_commit_op(
        &self,
        keyspace: &str,
        op: &crate::data::transaction_ledger::LedgerOp,
        txn_id: Uuid,
        txn_timestamp: i64,
    ) -> Result<Option<i64>, StorageError> {
        if op.op == "CHECK" || (op.op == "UPDATE" && op.item_data.is_none()) {
            // A ConditionCheck never materializes an item. If PREPARE planted a
            // created_to_prepare marker (because the checked item was absent — see
            // prepare_single_operation's ConditionCheck arm), commit must delete
            // that phantom row rather than leave it behind. If the checked item
            // already existed, no marker was planted and this DELETE's `IF ... AND
            // created_to_prepare = true` guard simply does not apply — a no-op.
            // An UPDATE whose actions only remove, on an absent key, writes
            // nothing either (issue #510): PREPARE recorded no item_data for it
            // and left the same marker, so it is cleaned up the same way.
            let table = data_table_name(&op.table_id);
            let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());
            let sk = ledger_sk(op)?;
            let result = if let Some((sk_val, sk_col)) = &sk {
                let dq = format!(
                    "DELETE FROM {keyspace}.{table} WHERE pk = ? AND {sk_col} = ? \
                     IF prepared_txn_id = ? AND created_to_prepare = true",
                );
                query_with_pk_sk_txnid(&self.session, &dq, &op.pk, sk_val, txn_id_bytes).await
            } else {
                let dq = format!(
                    "DELETE FROM {keyspace}.{table} WHERE pk = ? \
                     IF prepared_txn_id = ? AND created_to_prepare = true",
                );
                self.session
                    .run(
                        Stmt::Lwt,
                        &dq,
                        cdrs_tokio::query_values!(op.pk.as_str(), txn_id_bytes),
                    )
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))
            }
            .map_err(|e| {
                tracing::error!("recover_commit_op CHECK: {e}");
                StorageError::Internal("Database error".to_owned())
            })?;
            let _ = check_lwt_applied(&result, "recover_commit CHECK");
            return Ok(None);
        }

        let table = data_table_name(&op.table_id);
        let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());
        let sk = ledger_sk(op)?;

        match op.op.as_str() {
            "PUT" | "UPDATE" => {
                let item_data = op.item_data.as_deref().ok_or_else(|| {
                    StorageError::Internal(format!(
                        "ledger op {} missing item_data for {}",
                        op.op, txn_id
                    ))
                })?;

                // The row is still fenced by this transaction (or the commit
                // already landed and the fence below does not apply), so the
                // version read here is the one the commit replaces. Bound as a
                // value for the same reason as `commit_put_or_update`.
                let next_version = super::version::next_row_version(
                    self.read_version_by_pk(keyspace, &table, &op.pk, sk.as_ref())
                        .await?,
                )?;

                let result = if let Some((sk_val, sk_col)) = &sk {
                    let query = format!(
                        "UPDATE {keyspace}.{table} SET item_data = ?, prepared_txn_id = NULL, \
                         created_to_prepare = false, version = ?, \
                         last_committed_txn_timestamp = ? \
                         WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = ?",
                    );
                    self.session
                        .run(
                            Stmt::Lwt,
                            &query,
                            cdrs_tokio::query::QueryValues::SimpleValues(vec![
                                item_data.into(),
                                next_version.into(),
                                txn_timestamp.into(),
                                cdrs_tokio::types::value::Value::from(op.pk.as_str()),
                                super::index::sk_to_value(sk_val),
                                txn_id_bytes.into(),
                            ]),
                        )
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))
                } else {
                    let query = format!(
                        "UPDATE {keyspace}.{table} SET item_data = ?, prepared_txn_id = NULL, \
                         created_to_prepare = false, version = ?, \
                         last_committed_txn_timestamp = ? \
                         WHERE pk = ? IF prepared_txn_id = ?",
                    );
                    self.session
                        .run(
                            Stmt::Lwt,
                            &query,
                            cdrs_tokio::query_values!(
                                item_data,
                                next_version,
                                txn_timestamp,
                                op.pk.as_str(),
                                txn_id_bytes
                            ),
                        )
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))
                }
                .map_err(|e| {
                    tracing::error!("recover_commit_op PUT/UPDATE: {e}");
                    StorageError::Internal("Database error".to_owned())
                })?;

                if check_lwt_applied(&result, "recover_commit PUT/UPDATE").is_ok() {
                    return Ok(Some(next_version));
                }
                // The fence does not apply when the live commit landed before
                // the crash or a later writer has taken the row. A row that
                // holds this transaction's commit timestamp and the ledger's
                // image is the live commit's, whose index batch may be what
                // the crash cut off, so it is re-synced at its current
                // version; a later writer's batch carries a higher stamp and
                // still wins. Any other row is left to its owner.
                self.landed_commit_version(
                    keyspace,
                    &table,
                    &op.pk,
                    sk.as_ref(),
                    txn_timestamp,
                    item_data,
                )
                .await
            }
            "DELETE" => {
                // The stamp the index tombstones carry if this pass deletes the
                // row, taken from its current version as the live path's is.
                let delete_stamp = super::version::delete_stamp(
                    self.read_version_by_pk(keyspace, &table, &op.pk, sk.as_ref())
                        .await?,
                )?;
                // Step 1: update partition_max_delete_timestamp. Without a sort
                // key the column is on the item's row, so the row delete removes
                // it, and on a key with no row this update would create one.
                if sk.is_some() {
                    let update_null = format!(
                        "UPDATE {keyspace}.{table} SET partition_max_delete_timestamp = ? \
                         WHERE pk = ? IF partition_max_delete_timestamp = null",
                    );
                    let r1 = self
                        .session
                        .run(
                            Stmt::Lwt,
                            &update_null,
                            cdrs_tokio::query_values!(txn_timestamp, op.pk.as_str()),
                        )
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))
                        .map_err(|e| {
                            tracing::error!("recover_commit_op delete max_ts null: {e}");
                            e
                        })?;

                    if check_lwt_applied(&r1, "recover_commit delete max_ts null").is_err() {
                        let update_cmp = format!(
                            "UPDATE {keyspace}.{table} SET partition_max_delete_timestamp = ? \
                             WHERE pk = ? IF partition_max_delete_timestamp < ?",
                        );
                        let _ = self
                            .session
                            .run(
                                Stmt::Lwt,
                                &update_cmp,
                                cdrs_tokio::query_values!(
                                    txn_timestamp,
                                    op.pk.as_str(),
                                    txn_timestamp
                                ),
                            )
                            .await
                            .map_err(|e| StorageError::Internal(e.to_string()))
                            .map_err(|e| {
                                tracing::error!("recover_commit_op delete max_ts cmp: {e}");
                                e
                            })?;
                    }
                }

                // Step 2: delete the row
                let result = if let Some((sk_val, sk_col)) = &sk {
                    let query = format!(
                        "DELETE FROM {keyspace}.{table} WHERE pk = ? AND {sk_col} = ? \
                         IF prepared_txn_id = ?",
                    );
                    query_with_pk_sk_txnid(&self.session, &query, &op.pk, sk_val, txn_id_bytes)
                        .await
                } else {
                    let query = format!(
                        "DELETE FROM {keyspace}.{table} WHERE pk = ? IF prepared_txn_id = ?",
                    );
                    self.session
                        .run(
                            Stmt::Lwt,
                            &query,
                            cdrs_tokio::query_values!(op.pk.as_str(), txn_id_bytes),
                        )
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))
                }
                .map_err(|e| {
                    tracing::error!("recover_commit_op DELETE: {e}");
                    StorageError::Internal("Database error".to_owned())
                })?;

                // Same rule as PUT/UPDATE: a delete that did not apply left the
                // row to whoever holds it now, so its index rows are theirs.
                Ok(check_lwt_applied(&result, "recover_commit DELETE")
                    .is_ok()
                    .then_some(delete_stamp))
            }
            other => Err(StorageError::Internal(format!(
                "unknown op in ledger: {other}"
            ))),
        }
    }

    /// Rollback a single operation during recovery.
    ///
    /// Tries DELETE with `IF prepared_txn_id = ? AND created_to_prepare = true` first.
    /// Falls back to clearing both marker columns: a row with no `item_data` that
    /// keeps `prepared_txn_timestamp` makes a later `INSERT ... IF NOT EXISTS` fail.
    /// CHECK: same as above — deletes a marker planted for an absent checked item,
    /// a no-op if the checked item already existed.
    async fn recover_rollback_op(
        &self,
        keyspace: &str,
        op: &crate::data::transaction_ledger::LedgerOp,
        txn_id: Uuid,
    ) -> Result<(), StorageError> {
        // CHECK falls through to the generic logic below: a created_to_prepare
        // marker (planted when the checked item was absent) is deleted; a
        // pre-existing checked item was never prepared, so neither the DELETE nor
        // the UPDATE below that clears both marker columns applies to it, and
        // both are no-ops.
        let table = data_table_name(&op.table_id);
        let txn_id_bytes = Bytes::new(txn_id.as_bytes().to_vec());
        let sk = ledger_sk(op)?;

        let (delete_result, update_query) = if let Some((sk_val, sk_col)) = &sk {
            let dq = format!(
                "DELETE FROM {keyspace}.{table} WHERE pk = ? AND {sk_col} = ? \
                 IF prepared_txn_id = ? AND created_to_prepare = true",
            );
            let uq = format!(
                "UPDATE {keyspace}.{table} SET prepared_txn_id = null, prepared_txn_timestamp = null \
                 WHERE pk = ? AND {sk_col} = ? IF prepared_txn_id = ?",
            );
            let dr =
                query_with_pk_sk_txnid(&self.session, &dq, &op.pk, sk_val, txn_id_bytes.clone())
                    .await
                    .map_err(|e| {
                        tracing::error!("recover_rollback_op delete: {e}");
                        StorageError::Internal("Database error".to_owned())
                    })?;
            (dr, uq)
        } else {
            let dq = format!(
                "DELETE FROM {keyspace}.{table} WHERE pk = ? \
                 IF prepared_txn_id = ? AND created_to_prepare = true",
            );
            let uq = format!(
                "UPDATE {keyspace}.{table} SET prepared_txn_id = null, prepared_txn_timestamp = null \
                 WHERE pk = ? IF prepared_txn_id = ?",
            );
            let dr = self
                .session
                .run(
                    Stmt::Lwt,
                    &dq,
                    cdrs_tokio::query_values!(op.pk.as_str(), txn_id_bytes.clone()),
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
                .map_err(|e| {
                    tracing::error!("recover_rollback_op delete: {e}");
                    e
                })?;
            (dr, uq)
        };

        if check_lwt_applied(&delete_result, "recover_rollback delete").is_ok() {
            return Ok(());
        }

        // Not a created_to_prepare row: clear the transaction marker
        let result = if let Some((sk_val, _sk_col)) = &sk {
            query_with_pk_sk_txnid(&self.session, &update_query, &op.pk, sk_val, txn_id_bytes).await
        } else {
            self.session
                .run(
                    Stmt::Lwt,
                    &update_query,
                    cdrs_tokio::query_values!(op.pk.as_str(), txn_id_bytes),
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
        }
        .map_err(|e| {
            tracing::error!("recover_rollback_op update: {e}");
            StorageError::Internal("Database error".to_owned())
        })?;

        let _ = check_lwt_applied(&result, "recover_rollback update");
        Ok(())
    }
}

/// Resolve sort key value and column name from `key_info` + item.
fn resolve_sk(
    key_info: &TableKeyInfo,
    key: &Item,
) -> Result<(Option<SortKeyValue>, Option<String>), StorageError> {
    if let Some((sk_name, sk_type)) = sk_info(&key_info.key_schema, &key_info.attribute_definitions)
    {
        let sk_value = key
            .get(sk_name)
            .ok_or_else(|| StorageError::Internal("missing sort key".to_owned()))?;
        let sk = parse_sk(sk_value, sk_type)?;
        Ok((Some(sk), Some(sk_column(sk_type).to_owned())))
    } else {
        Ok((None, None))
    }
}

/// Resolve sort key value and column name from a `TransactGetOp`.
fn resolve_sk_get(
    op: &TransactGetOp<'_>,
) -> Result<(Option<SortKeyValue>, Option<String>), StorageError> {
    resolve_sk(op.key_info, op.key)
}

/// Check if LWT was applied successfully.
fn check_lwt_applied(result: &Envelope, context: &str) -> Result<(), CancellationReason> {
    let body = result.response_body().map_err(|e| {
        tracing::error!("{} response_body: {e}", context);
        CancellationReason::validation_error("Database error".to_owned())
    })?;

    if let Some(rows) = body.into_rows()
        && let Some(row) = rows.first()
    {
        let applied: bool = get_column::<bool, StorageError>(row, "[applied]", context)
            .map_err(|_| transaction_conflict_reason())?;
        if !applied {
            return Err(transaction_conflict_reason());
        }
    }

    Ok(())
}

/// Extract sort key from a `LedgerOp` as `Option<(SortKeyValue, col_name)>`.
fn ledger_sk(
    op: &crate::data::transaction_ledger::LedgerOp,
) -> Result<Option<(SortKeyValue, String)>, StorageError> {
    match (&op.sk_col, &op.sk_val) {
        (Some(col), Some(val)) => Ok(Some((ledger_sk_to_sort_key(col, val)?, col.clone()))),
        _ => Ok(None),
    }
}

/// Reconstruct a `SortKeyValue` from the text representation stored in `LedgerOp`.
///
/// `sk_col` encodes the type ("`sk_s`" → S, "`sk_n`" → N, "`sk_b`" → B).
pub(super) fn ledger_sk_to_sort_key(
    sk_col: &str,
    sk_val: &str,
) -> Result<SortKeyValue, StorageError> {
    match sk_col {
        "sk_s" => Ok(SortKeyValue::S(sk_val.to_owned())),
        "sk_n" => {
            let d = sk_val.parse::<bigdecimal::BigDecimal>().map_err(|e| {
                StorageError::Internal(format!("invalid numeric sk in ledger: {e}"))
            })?;
            Ok(SortKeyValue::N(d))
        }
        "sk_b" => {
            use base64::Engine as _;
            let b = base64::engine::general_purpose::STANDARD
                .decode(sk_val)
                .map_err(|e| StorageError::Internal(format!("invalid binary sk in ledger: {e}")))?;
            Ok(SortKeyValue::B(b))
        }
        other => Err(StorageError::Internal(format!(
            "unknown sk_col in ledger: {other}"
        ))),
    }
}

/// Prefix of the fingerprint a token row holds while the send that reserved
/// or took the token runs. The send replaces it with the plain fingerprint
/// when it commits, and with the cancelled fingerprint when it is cancelled.
/// A request fingerprint is hex, so no request fingerprint carries it.
const RUNNING_TOKEN_PREFIX: &str = "running:";

fn running_token_fingerprint(fingerprint: &str) -> String {
    format!("{RUNNING_TOKEN_PREFIX}{fingerprint}")
}

/// What a token row answers a request with `fingerprint`.
enum TokenRow {
    /// The request committed: answer as a replay.
    Replay,
    /// Another request holds the token: answer the mismatch.
    Mismatch,
    /// The request was cancelled: take the token back and run again.
    Rerun,
    /// Another send of the request holds the token and still runs: answer
    /// `TransactionInProgress`, as the service does (measured 2026-11-05).
    InProgress,
}

fn token_row(stored_fp: &str, fingerprint: &str) -> TokenRow {
    if let Some(running) = stored_fp.strip_prefix(RUNNING_TOKEN_PREFIX) {
        return if running == fingerprint {
            TokenRow::InProgress
        } else {
            TokenRow::Mismatch
        };
    }
    match extenddb_storage::StoredToken::of(stored_fp, fingerprint) {
        extenddb_storage::StoredToken::Replay => TokenRow::Replay,
        extenddb_storage::StoredToken::Mismatch => TokenRow::Mismatch,
        extenddb_storage::StoredToken::Rerun => TokenRow::Rerun,
    }
}
