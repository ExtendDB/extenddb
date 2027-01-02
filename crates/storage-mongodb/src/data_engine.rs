// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DataEngine` trait implementation for `MongoEngine`.

use crate::data::stored::StoredDoc;
use bson::{Document, doc};
use futures::future::BoxFuture;
use mongodb::options::{FindOneAndReplaceOptions, ReturnDocument};

use extenddb_core::expression::{
    self, Expr, ExpressionMaps, KeyCondition, PathElement, SortKeyCondition, UpdateAction,
    resolve_name_ref,
};
use extenddb_core::types::{
    AttributeValue, Item, KeySchemaElement, ReturnValuesOnConditionCheckFailure,
    ScalarAttributeType, StreamEventName, StreamRecord, StreamRecordData, TableKeyInfo,
    extract_key, item_size_bytes,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    composite_pk_to_text, encode_netstring_composite, pk_to_text, scan_segment, sk_info,
};
use extenddb_storage::{
    DataEngine, IdempotencyKey, ItemPairResult, QueryResult, ReadOptions, StreamCapture,
    TransactGetOp, TransactWriteOp,
};

use crate::MongoEngine;
use crate::condition::condition_to_filter;
use crate::data::{
    NAMES_ESCAPED, binary_sk_to_hex, composite_id, data_collection_name, document_to_item,
    index_document, index_entry_filter, item_to_document, json_to_item_data, names_need_escape,
    pk_filter, sk_field_name, sk_suffix,
};
use crate::pushdown::{Pushable, is_pushable};
use index_recheck::PriorImage;

use extenddb_core::types::{Projection, ProjectionType};

/// Resolve a single-component update path for the native MongoDB fast path.
/// Literal attribute names containing dots or beginning with `$` cannot be
/// represented safely by MongoDB's ordinary update paths, and a name
/// containing U+0000 or U+0001 is stored escaped in a document marked
/// `names_escaped` and as it is in another, which this path does not read,
/// so they must use the Rust/session path.
fn native_attribute_name(path: &[PathElement], maps: &ExpressionMaps) -> Option<String> {
    if path.len() != 1 {
        return None;
    }
    let PathElement::Attribute(raw_name) = &path[0] else {
        return None;
    };
    let attr_name = resolve_name_ref(raw_name, maps).ok()?;
    update_create::is_plain_path_name(&attr_name).then(|| attr_name.into_owned())
}

/// The top-level attributes a native update changes. Every action of an
/// update `try_build_native_update` accepted names one top-level attribute.
fn native_changed_names(actions: &[UpdateAction], maps: &ExpressionMaps) -> Vec<String> {
    actions
        .iter()
        .filter_map(|action| match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => native_attribute_name(path, maps),
        })
        .collect()
}

/// The most digits each operand of a numeric `ADD` can have on the native
/// `MongoDB` fast path when both operands are integers. The sum then has at
/// most 34 digits, which a BSON `Decimal128` holds exactly.
const NATIVE_ADD_INTEGER_DIGITS: usize = 33;

/// The most digits before the decimal point that each operand can have on the
/// native fast path when either operand has a fraction. Twenty digits hold
/// every 64-bit integer.
const NATIVE_ADD_DECIMAL_INTEGER_DIGITS: usize = 20;

/// The most digits after the decimal point that each operand can have on the
/// native fast path. With [`NATIVE_ADD_DECIMAL_INTEGER_DIGITS`], the aligned
/// sum has at most 21 + 13 = 34 digits.
const NATIVE_ADD_DECIMAL_FRACTION_DIGITS: usize = 13;

/// A numeric `ADD` delta the native fast path can add, with the stored values
/// it can be added to.
struct NativeAddDelta {
    /// The `Decimal128` of the delta's normalized text.
    value: bson::Decimal128,
    /// The pattern the stored `.N` text must match: a number written without
    /// an exponent, within the digit limits that keep the sum exact.
    stored: String,
}

/// The delta of a numeric `ADD` as the native fast path adds it. An integer
/// of at most [`NATIVE_ADD_INTEGER_DIGITS`] digits can be added to a stored
/// integer of at most as many digits. A delta within
/// [`NATIVE_ADD_DECIMAL_INTEGER_DIGITS`] and
/// [`NATIVE_ADD_DECIMAL_FRACTION_DIGITS`] can be added to a stored number
/// within the same limits. Either way the sum is exact, and a nonzero sum is
/// at least 1E-13 and below 2E33 in magnitude, so `DynamoDB` can store it.
/// `None` sends the update to the session path, where the update evaluator
/// range checks both operands and the sum.
///
/// A `Decimal128` keeps 34 digits and holds magnitudes the service refuses.
/// Without these limits, `GetItem` on `MongoDB` 7 returned
/// `99999999999999999999999999999999990000` after
/// `99999999999999999999999999999999999999 + 1` and
/// `1.000000000000000000000000000000000E+126` after `5E125 + 5E125`, where
/// the service answers `100000000000000000000000000000000000000` and
/// `Number overflow` (measured 2026-11-03).
///
/// The pipeline writes the sum as `Decimal128` text, which reads normalize:
/// `2.25 + -0.25` is written `2.00`, and a sum below 1E-6 in magnitude can be
/// written with an exponent, such as `1E-7` or `0E-13`. The pattern refuses
/// an exponent, so the next `ADD` to such a value takes the session path,
/// which writes the normalized text.
fn native_add_delta(n: &str) -> Option<NativeAddDelta> {
    let normalized = extenddb_core::validation::number::validate_and_normalize_number(n).ok()?;
    let unsigned = normalized.strip_prefix('-').unwrap_or(&normalized);
    let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let digits_only = integer
        .bytes()
        .chain(fraction.bytes())
        .all(|b| b.is_ascii_digit());
    if !digits_only {
        return None;
    }
    let integers = format!("[0-9]{{1,{NATIVE_ADD_INTEGER_DIGITS}}}");
    let decimals = format!(
        r"[0-9]{{1,{NATIVE_ADD_DECIMAL_INTEGER_DIGITS}}}(\.[0-9]{{1,{NATIVE_ADD_DECIMAL_FRACTION_DIGITS}}})?"
    );
    let fits_decimals = integer.len() <= NATIVE_ADD_DECIMAL_INTEGER_DIGITS
        && fraction.len() <= NATIVE_ADD_DECIMAL_FRACTION_DIGITS;
    let stored = match (fraction.is_empty(), fits_decimals) {
        (true, true) => format!(r"\A-?({integers}|{decimals})\z"),
        (true, false) if integer.len() <= NATIVE_ADD_INTEGER_DIGITS => {
            format!(r"\A-?{integers}\z")
        }
        (false, true) => format!(r"\A-?{decimals}\z"),
        _ => return None,
    };
    Some(NativeAddDelta {
        value: normalized.parse().ok()?,
        stored,
    })
}

#[derive(Clone, Copy)]
enum TransactionKind {
    ReadOnly,
    Write,
}

fn transaction_options(
    read_concern: mongodb::options::ReadConcern,
    kind: TransactionKind,
) -> mongodb::options::TransactionOptions {
    match kind {
        TransactionKind::ReadOnly => mongodb::options::TransactionOptions::builder()
            .read_concern(read_concern)
            .build(),
        TransactionKind::Write => mongodb::options::TransactionOptions::builder()
            .read_concern(read_concern)
            .write_concern(
                mongodb::options::WriteConcern::builder()
                    .w(mongodb::options::Acknowledgment::Majority)
                    .build(),
            )
            .build(),
    }
}

/// The options of the catalog transactions of a restore's registration and
/// of the decision of `DeleteBackup`. They read at `majority`, whatever
/// `transaction_read_concern` says, and commit at `w: majority`.
///
/// At `snapshot` the read point trails a write that a `local` read already
/// returns while an earlier write is still in progress. At `majority` a
/// transaction reads the newest committed data, as `DescribeBackup` and
/// `DescribeTable` do at `local` (`catalog_database`), and a commit at
/// `w: majority` returns once that data is majority-committed.
pub(crate) fn catalog_transaction_options() -> mongodb::options::TransactionOptions {
    transaction_options(
        mongodb::options::ReadConcern::majority(),
        TransactionKind::Write,
    )
}

impl DataEngine for MongoEngine {
    fn put_item(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key_info = key_info.clone();
        let item = item.clone();
        let condition = condition.cloned();
        let maps = maps.clone();
        let stream = stream.cloned();
        Box::pin(async move {
            self.put_item_impl(
                &key_info,
                item,
                return_old,
                condition.as_ref(),
                &maps,
                stream.as_ref(),
            )
            .await
        })
    }

    /// `_opts.consistent_read` is accepted and not acted on. On a replica-set
    /// connection every read goes to the primary: `guarded_client_options`
    /// (behind `connect_guarded` and `MongoEngine::new`) refuses a connection
    /// string with a non-primary read preference. A `directConnection=true`
    /// string pins one member instead, and the driver sends its reads with
    /// `$readPreference: primaryPreferred`, as the server selection
    /// specification asks for a direct connection, so a member that stepped
    /// down keeps answering reads. A routing change would select
    /// `secondaryPreferred` per operation on a `false` read against a replica
    /// set; `true` stays on the primary.
    fn get_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key_info = key_info.clone();
        let key = key.clone();
        Box::pin(async move { self.get_item_impl(&key_info, &key).await })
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
        let key_info = key_info.clone();
        let key = key.clone();
        let condition = condition.cloned();
        let maps = maps.clone();
        let stream = stream.cloned();
        Box::pin(async move {
            self.delete_item_impl(
                &key_info,
                &key,
                return_old,
                condition.as_ref(),
                &maps,
                stream.as_ref(),
            )
            .await
        })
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
        let key_info = key_info.clone();
        let key = key.clone();
        let actions = actions.to_vec();
        let condition = condition.cloned();
        let maps = maps.clone();
        let stream = stream.cloned();
        Box::pin(async move {
            self.update_item_impl(
                &key_info,
                &key,
                &actions,
                return_old,
                return_new,
                condition.as_ref(),
                &maps,
                stream.as_ref(),
            )
            .await
        })
    }

    /// `_opts`: see `get_item`.
    fn query(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, QueryResult> {
        let key_info = key_info.clone();
        let key_condition = key_condition.clone();
        let maps = maps.clone();
        let exclusive_start_key = exclusive_start_key.cloned();
        let index_name = index_name.map(std::string::ToString::to_string);
        Box::pin(async move {
            self.query_impl(
                &key_info,
                &key_condition,
                &maps,
                forward,
                limit,
                exclusive_start_key.as_ref(),
                index_name.as_deref(),
            )
            .await
        })
    }

    /// `_opts`: see `get_item`.
    fn scan(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, QueryResult> {
        let key_info = key_info.clone();
        let exclusive_start_key = exclusive_start_key.cloned();
        let index_name = index_name.map(std::string::ToString::to_string);
        Box::pin(async move {
            self.scan_impl(
                &key_info,
                limit,
                exclusive_start_key.as_ref(),
                segment,
                total_segments,
                index_name.as_deref(),
            )
            .await
        })
    }

    fn scan_key_in_segment(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        _index_name: Option<&str>,
    ) -> BoxFuture<'_, Result<bool, StorageError>> {
        // Same CRC32-of-pk assignment the scan's per-item segment filter uses,
        // evaluated for the candidate key. `key_info` is scan-shaped, so
        // `key_schema` names the pk of whichever table (data or index) the
        // scan targets, matching what the filter hashes. Pure computation, no
        // round trip.
        let key_schema = key_info.key_schema.clone();
        let key = key.clone();
        Box::pin(async move {
            let pk_text = composite_pk_to_text(&key, &key_schema)?;
            Ok(scan_segment(pk_text.as_bytes(), total_segments) == segment)
        })
    }

    fn transact_get_items(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>> {
        let ops_data: Vec<_> = ops
            .iter()
            .map(|op| (op.key_info.clone(), op.key.clone()))
            .collect();
        Box::pin(async move { self.transact_get_items_impl(&ops_data).await })
    }

    fn transact_write_items(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> BoxFuture<'_, Result<extenddb_storage::TransactWriteImages, StorageError>> {
        let ops_owned: Vec<_> = ops.iter().map(clone_transact_write_op).collect();
        let idempotency_owned = idempotency.map(|k| {
            (
                k.account_id.to_owned(),
                k.token.to_owned(),
                k.fingerprint.to_owned(),
            )
        });
        Box::pin(async move {
            let idem_ref = idempotency_owned.as_ref().map(|(a, t, f)| IdempotencyKey {
                account_id: a.as_str(),
                token: t.as_str(),
                fingerprint: f.as_str(),
            });
            self.transact_write_items_impl(&ops_owned, idem_ref).await
        })
    }

    fn cleanup_expired_idempotency_tokens(
        &self,
        max_age_seconds: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        Box::pin(async move {
            let coll = self.data_db.collection::<Document>("idempotency_tokens");
            let cutoff = time::OffsetDateTime::now_utc()
                - std::time::Duration::from_secs(max_age_seconds as u64);
            let cutoff_bson = mongodb::bson::DateTime::from_millis(cutoff.unix_timestamp() * 1000);
            let result = coll
                .delete_many(doc! { "created_at": { "$lt": cutoff_bson } })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            Ok(result.deleted_count)
        })
    }
}

/// Distinguishes live GSI creation, where concurrent writes are possible,
/// from restore backfills, where the target table is still unavailable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GsiBackfillMode {
    Live,
    Restore,
}

/// Invariants shared by every item in one GSI backfill batch.
pub(crate) struct GsiBackfillContext<'a> {
    pub(crate) key_info: &'a TableKeyInfo,
    pub(crate) index_id: &'a str,
    pub(crate) idx_key_schema: &'a [KeySchemaElement],
    pub(crate) projection: &'a Projection,
    pub(crate) mode: GsiBackfillMode,
}

#[async_trait::async_trait]
trait GsiIndexWriter: Send + Sync {
    async fn replace_in_session(
        &self,
        filter: Document,
        replacement: Document,
        options: mongodb::options::ReplaceOptions,
        session: &mut mongodb::ClientSession,
    ) -> Result<(), StorageError>;
}

#[async_trait::async_trait]
impl GsiIndexWriter for mongodb::Collection<Document> {
    async fn replace_in_session(
        &self,
        filter: Document,
        replacement: Document,
        options: mongodb::options::ReplaceOptions,
        session: &mut mongodb::ClientSession,
    ) -> Result<(), StorageError> {
        self.replace_one(filter, replacement)
            .with_options(options)
            .session(session)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(())
    }
}
impl MongoEngine {
    fn read_transaction_options(&self) -> mongodb::options::TransactionOptions {
        transaction_options(self.transaction_read_concern(), TransactionKind::ReadOnly)
    }

    pub(crate) fn write_transaction_options(&self) -> mongodb::options::TransactionOptions {
        transaction_options(self.transaction_read_concern(), TransactionKind::Write)
    }

    async fn put_item_impl(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<Option<Item>, StorageError> {
        // Up-front index-key validation — must run before any write
        // work so the caller sees a top-level ValidationException on
        // wrong-type or empty index-key attributes (D-M10, RFC-0003
        // §2.3).
        self.validate_index_keys_for_item(key_info, &item).await?;

        let coll_name = data_collection_name(&key_info.table_id);
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let key_filter = pk_filter(&item, &key_info.key_schema, &key_info.attribute_definitions)?;

        // Sessionless fast path for unconditional PutItem on a plain
        // table (no cond, no stream, no GSI). DDB's contract is
        // last-writer-wins with no client-visible conflict error
        // (RFC-0003 §4.1). Wrapping this in a snapshot transaction
        // would convert same-key contention into WriteConflict
        // aborts that eventually surface as `Internal` — a wire-
        // visible error DDB never emits. Rely on WiredTiger's
        // single-document atomicity instead. Two concurrent writes
        // serialize at the storage engine level; one wins the last-
        // writer-wins race and the other's version is overwritten.
        //
        // The one exception is two puts that both create the item: each
        // finds no document and each inserts, and the second insert fails
        // with a duplicate-key error. The collection has two unique
        // indexes: `_id_`, and one on the key fields (`pk`, plus the sort
        // key field on a table with a sort key). MongoDB retries such an
        // upsert itself only when the filter is an equality on the fields
        // of the index that raised the error. This filter names `pk` and,
        // on a table with a sort key, the sort key field, so the server
        // would retry a collision on the key-field index. Every
        // duplicate-key error measured on MongoDB 7.0 names `_id_`, which
        // the filter does not name, so the server does not retry it and
        // this loop does. The error means another put's item is already in
        // the collection, so the next attempt finds that item, replaces it
        // and returns it as the old image; if a delete removed that item
        // first, the next attempt inserts. Attempts share the transient
        // retry budget and back off between them, as the transaction path
        // below does.
        if condition.is_none()
            && stream.is_none()
            && self.gsi_cache_get_fresh(&key_info.table_id) == Some(false)
        {
            let new_doc = StoredDoc(item_to_document(
                &item,
                &key_info.key_schema,
                &key_info.attribute_definitions,
            )?);
            let opts = FindOneAndReplaceOptions::builder()
                .upsert(true)
                .return_document(ReturnDocument::Before)
                .build();
            for attempt in 0..TRANSIENT_RETRY_ATTEMPTS {
                match coll
                    .find_one_and_replace(key_filter.clone(), &new_doc)
                    .with_options(opts.clone())
                    .await
                {
                    Ok(old_doc) => {
                        let old_item = old_doc.as_ref().map(document_to_item).transpose()?;
                        self.recheck_indexes_after_write(
                            key_info,
                            &item,
                            PriorImage::Known(old_item.as_ref()),
                        )
                        .await;
                        return Ok(if return_old { old_item } else { None });
                    }
                    Err(e) if is_duplicate_key(&e) => {
                        backoff_sleep(attempt).await;
                    }
                    Err(e) => return Err(StorageError::Internal(e.to_string())),
                }
            }
            return Err(create_race_exhausted(TRANSIENT_RETRY_ATTEMPTS));
        }

        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let tx_options = self.write_transaction_options();
        let mut lost_create_races = 0;
        let contention_started = contention_clock_start();

        let mut last_cause = String::new();
        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            if contention_deadline_passed(attempt, contention_started, self.contention_deadline) {
                return Err(crate::write_conflict::contention_deadline_exhausted(
                    "PutItem",
                    self.contention_deadline,
                    &last_cause,
                ));
            }
            let new_doc =
                item_to_document(&item, &key_info.key_schema, &key_info.attribute_definitions)?;
            // Capture before the transaction's first database operation. If
            // UpdateTable invalidates the cache while this transaction is in
            // flight, the guarded publish below must not overwrite the newer
            // generation with a stale `false` observation.
            let cache_generation = self.gsi_cache_generation(&key_info.table_id);
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            // Set when the unconditional upsert below hit a duplicate key on
            // `_id`.
            let mut lost_create_race = false;
            let attempt_res: Result<Option<Item>, TxErr> = async {
                let old_item: Option<Item>;

                if let Some(cond) = condition {
                    let existing_doc = coll
                        .find_one(key_filter.clone())
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;

                    if let Some(ref existing) = existing_doc {
                        let existing_item = document_to_item(existing)?;
                        let passed = expression::evaluate_condition(cond, &existing_item, maps)
                            .map_err(|e| TxErr::Fatal(StorageError::Validation(e.to_string())))?;
                        if !passed {
                            return Err(TxErr::Fatal(StorageError::ConditionFailed(Some(
                                existing_item,
                            ))));
                        }
                        let opts = FindOneAndReplaceOptions::builder()
                            .return_document(ReturnDocument::Before)
                            .build();
                        let old_doc = coll
                            .find_one_and_replace(key_filter.clone(), StoredDoc(new_doc))
                            .with_options(opts)
                            .session(&mut session)
                            .await
                            .map_err(TxErr::from)?;
                        old_item = old_doc.as_ref().map(document_to_item).transpose()?;
                    } else {
                        let empty = std::collections::BTreeMap::new();
                        let passed = expression::evaluate_condition(cond, &empty, maps)
                            .map_err(|e| TxErr::Fatal(StorageError::Validation(e.to_string())))?;
                        if !passed {
                            return Err(TxErr::Fatal(StorageError::ConditionFailed(None)));
                        }
                        // Conditional insert: a concurrent inserter
                        // manifests either as E11000 (unique-index
                        // race) or as WriteConflict (snapshot-isolation
                        // race). Both are the runtime signature of a
                        // failed condition. Map dup-key to CCF with
                        // the winner's image; let WriteConflict fall
                        // through TxErr::Transient and retry — the
                        // retry will re-read and see the winner.
                        if let Err(e) = coll
                            .insert_one(StoredDoc(new_doc))
                            .session(&mut session)
                            .await
                        {
                            if is_duplicate_key(&e) {
                                let _ = session.abort_transaction().await;
                                let winner = coll
                                    .find_one(key_filter.clone())
                                    .await
                                    .map_err(|e2| {
                                        TxErr::Fatal(StorageError::Internal(e2.to_string()))
                                    })?
                                    .map(|d| document_to_item(&d))
                                    .transpose()?;
                                return Err(TxErr::Fatal(StorageError::ConditionFailed(winner)));
                            }
                            return Err(TxErr::from(e));
                        }
                        old_item = None;
                    }
                } else {
                    let opts = FindOneAndReplaceOptions::builder()
                        .upsert(true)
                        .return_document(ReturnDocument::Before)
                        .build();
                    // A put that loses the create race to another put does
                    // not reach the duplicate-key arm here. Inside a
                    // snapshot transaction MongoDB 7.0 reports that
                    // collision as WriteConflict (code 112,
                    // `WiredTigerIdIndex::_insert: index: _id_`) with the
                    // TransientTransactionError label, whether the other
                    // put is still open or committed after this
                    // transaction's snapshot, and `TxErr::from` retries it.
                    // The arm is a defence: a duplicate-key error here means
                    // a document in this transaction's snapshot holds the
                    // item's `_id` without matching the key filter. It runs
                    // the transaction again with the backoff of a write
                    // conflict and counts the attempt against
                    // `TRANSIENT_RETRY_ATTEMPTS`, and the put gives up with
                    // the create race error once that many attempts have met
                    // such a document.
                    let old_doc = match coll
                        .find_one_and_replace(key_filter.clone(), StoredDoc(new_doc))
                        .with_options(opts)
                        .session(&mut session)
                        .await
                    {
                        Ok(old_doc) => old_doc,
                        Err(e) if is_duplicate_key(&e) => {
                            lost_create_race = true;
                            return Err(TxErr::Transient(e.to_string()));
                        }
                        Err(e) => return Err(TxErr::from(e)),
                    };
                    old_item = old_doc.as_ref().map(document_to_item).transpose()?;
                }

                self.sync_indexes_in_session(
                    key_info,
                    old_item.as_ref(),
                    Some(&item),
                    cache_generation,
                    &mut session,
                )
                .await?;

                if let Some(capture) = stream {
                    self.write_stream_inline_in_session(
                        key_info,
                        capture,
                        old_item.as_ref(),
                        Some(&item),
                        &mut session,
                    )
                    .await?;
                }

                Ok(if return_old { old_item } else { None })
            }
            .await;

            match attempt_res {
                Ok(return_val) => match self.commit_write_transaction(&mut session, None).await? {
                    CommitOutcome::Committed => return Ok(return_val),
                    CommitOutcome::RerunBody(cause) => {
                        last_cause = crate::write_conflict::retrying("PutItem", attempt, cause);
                        backoff_sleep(attempt).await;
                        continue;
                    }
                },
                Err(TxErr::Transient(cause)) => {
                    last_cause = crate::write_conflict::retrying("PutItem", attempt, cause);
                    let _ = session.abort_transaction().await;
                    if lost_create_race {
                        lost_create_races += 1;
                        // A duplicate key on `_id` counts against the create
                        // race budget: a put that has met a document holding
                        // the item's `_id` this many times is not waiting out
                        // contention on an item, so it gives up here with the
                        // create race error rather than spending the
                        // contention budget.
                        if lost_create_races >= TRANSIENT_RETRY_ATTEMPTS {
                            return Err(create_race_exhausted(lost_create_races));
                        }
                    }
                    backoff_sleep(attempt).await;
                    continue;
                }
                Err(TxErr::Fatal(e)) => {
                    let _ = session.abort_transaction().await;
                    return Err(e);
                }
            }
        }

        // Retry ceiling exhausted: see `write_conflict::retry_budget_exhausted`.
        Err(crate::write_conflict::retry_budget_exhausted(
            "PutItem",
            CONTENTION_RETRY_ATTEMPTS,
            &last_cause,
        ))
    }

    async fn get_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> Result<Option<Item>, StorageError> {
        let coll_name = data_collection_name(&key_info.table_id);
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;
        let doc = coll
            .find_one(filter)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        doc.as_ref().map(document_to_item).transpose()
    }

    async fn delete_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<Option<Item>, StorageError> {
        // Pushdown fast path: conditional delete on a no-stream / no-GSI
        // table with a pushable condition. Collapses read-then-check-then-
        // write inside a session to a single `find_one_and_delete` with
        // the merged filter. See `crates/storage-mongodb/src/pushdown.rs`.
        if let Some(cond) = condition
            && stream.is_none()
            && self.gsi_cache_get_fresh(&key_info.table_id) == Some(false)
            && matches!(is_pushable(cond, maps), Pushable::Yes)
        {
            return self
                .delete_item_pushdown(key_info, key, return_old, cond, maps)
                .await;
        }

        let coll_name = data_collection_name(&key_info.table_id);
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let key_filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;

        // Sessionless fast path for unconditional DeleteItem on a plain
        // table (no cond, no stream, no GSI). Same rationale as
        // put_item_impl — DDB never surfaces contention on unconditional
        // single-item deletes. RFC-0003 §4.1.
        if condition.is_none()
            && stream.is_none()
            && self.gsi_cache_get_fresh(&key_info.table_id) == Some(false)
        {
            let old_doc = coll
                .find_one_and_delete(key_filter)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let deleted_item = old_doc.as_ref().map(document_to_item).transpose()?;
            if deleted_item.is_some() {
                self.recheck_indexes_after_write(
                    key_info,
                    key,
                    PriorImage::Known(deleted_item.as_ref()),
                )
                .await;
            }
            return Ok(if return_old { deleted_item } else { None });
        }

        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let tx_options = self.write_transaction_options();
        let contention_started = contention_clock_start();

        let mut last_cause = String::new();
        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            if contention_deadline_passed(attempt, contention_started, self.contention_deadline) {
                return Err(crate::write_conflict::contention_deadline_exhausted(
                    "DeleteItem",
                    self.contention_deadline,
                    &last_cause,
                ));
            }
            // Capture before the transaction's first database operation so a
            // concurrent catalog mutation cannot be hidden by the snapshot.
            let cache_generation = self.gsi_cache_generation(&key_info.table_id);
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let attempt_res: Result<Option<Item>, TxErr> = async {
                let deleted_item: Option<Item>;

                if let Some(cond) = condition {
                    let existing_doc = coll
                        .find_one(key_filter.clone())
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;

                    if let Some(ref existing) = existing_doc {
                        let existing_item = document_to_item(existing)?;
                        let passed = expression::evaluate_condition(cond, &existing_item, maps)
                            .map_err(|e| TxErr::Fatal(StorageError::Validation(e.to_string())))?;
                        if !passed {
                            return Err(TxErr::Fatal(StorageError::ConditionFailed(Some(
                                existing_item,
                            ))));
                        }
                        coll.delete_one(key_filter.clone())
                            .session(&mut session)
                            .await
                            .map_err(TxErr::from)?;
                        deleted_item = Some(existing_item);
                    } else {
                        let empty = std::collections::BTreeMap::new();
                        let passed = expression::evaluate_condition(cond, &empty, maps)
                            .map_err(|e| TxErr::Fatal(StorageError::Validation(e.to_string())))?;
                        if !passed {
                            return Err(TxErr::Fatal(StorageError::ConditionFailed(None)));
                        }
                        deleted_item = None;
                    }
                } else {
                    let old_doc = coll
                        .find_one_and_delete(key_filter.clone())
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;
                    deleted_item = old_doc.as_ref().map(document_to_item).transpose()?;
                }

                if deleted_item.is_some() {
                    self.sync_indexes_in_session(
                        key_info,
                        deleted_item.as_ref(),
                        None,
                        cache_generation,
                        &mut session,
                    )
                    .await?;
                }

                if let Some(capture) = stream {
                    self.write_stream_inline_in_session(
                        key_info,
                        capture,
                        deleted_item.as_ref(),
                        None,
                        &mut session,
                    )
                    .await?;
                }

                Ok(if return_old { deleted_item } else { None })
            }
            .await;

            match attempt_res {
                Ok(return_val) => match self.commit_write_transaction(&mut session, None).await? {
                    CommitOutcome::Committed => return Ok(return_val),
                    CommitOutcome::RerunBody(cause) => {
                        last_cause = crate::write_conflict::retrying("DeleteItem", attempt, cause);
                        backoff_sleep(attempt).await;
                        continue;
                    }
                },
                Err(TxErr::Transient(cause)) => {
                    last_cause = crate::write_conflict::retrying("DeleteItem", attempt, cause);
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                    continue;
                }
                Err(TxErr::Fatal(e)) => {
                    let _ = session.abort_transaction().await;
                    return Err(e);
                }
            }
        }

        Err(crate::write_conflict::retry_budget_exhausted(
            "DeleteItem",
            CONTENTION_RETRY_ATTEMPTS,
            &last_cause,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_item_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> Result<(Option<Item>, Option<Item>), StorageError> {
        // Pushdown fast path (A5): conditional update on a no-stream /
        // no-GSI table with a pushable condition. Skips the session/
        // transaction overhead. See `crates/storage-mongodb/src/pushdown.rs`.
        if let Some(cond) = condition
            && stream.is_none()
            && self.gsi_cache_get_fresh(&key_info.table_id) == Some(false)
            && matches!(is_pushable(cond, maps), Pushable::Yes)
        {
            match self
                .update_item_pushdown(key_info, key, actions, return_old, return_new, cond, maps)
                .await
            {
                Ok(pair) => return Ok(pair),
                Err(StorageError::Internal(msg)) if msg.contains("raced by concurrent writer") => {
                    // Fall through to session-scoped path which
                    // has a proper retry loop.
                }
                Err(other) => return Err(other),
            }
        }

        let coll_name = data_collection_name(&key_info.table_id);
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let key_filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;

        // Fast path: use native MongoDB atomic operators when possible.
        // This avoids transactions and retries for simple unconditional
        // updates. Gated on the table having no GSIs — the fast path
        // does not read the pre-image, so it has no way to compute the
        // GSI-key delta and would leave stale index entries when an
        // indexed attribute is $set to a new value or $unset (RFC-0003
        // §2.2). The GSI cache lets us avoid a catalog query in the
        // common (no-GSI) case; when the cache is stale-or-unknown
        // we fall through to the slow path which is authoritative. Key
        // attribute names that are not plain path names (a dot, a leading
        // `$`, U+0000 or U+0001) also take the slow path, because the
        // upsert writes the key attributes as `item_data.<name>` (see
        // `update_create`).
        if condition.is_none()
            && !return_old
            && stream.is_none()
            && self.gsi_cache_get_fresh(&key_info.table_id) == Some(false)
            && update_create::key_names_are_plain_paths(&key_info.key_schema)
            && let Some(mongo_update) = Self::try_build_native_update(actions, maps)
        {
            // REMOVE and DELETE on a key that holds no document change
            // nothing (issue #478), so the native update runs without
            // upsert: a missing document is the whole answer, and the
            // service returns no Attributes for it under any ReturnValues.
            if let NativeUpdate::Doc(d) = &mongo_update
                && expression::removes_only(actions)
            {
                let opts = mongodb::options::FindOneAndUpdateOptions::builder()
                    .upsert(false)
                    .return_document(ReturnDocument::After)
                    .build();
                let result = coll
                    .find_one_and_update(key_filter.clone(), d.clone())
                    .with_options(opts)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                if result.is_some() {
                    self.recheck_indexes_after_write(
                        key_info,
                        key,
                        PriorImage::Changed(native_changed_names(actions, maps)),
                    )
                    .await;
                }
                let new_item = if return_new {
                    result.as_ref().map(document_to_item).transpose()?
                } else {
                    None
                };
                return Ok((None, new_item));
            }

            let (fast_filter, took_fast) = match mongo_update {
                NativeUpdate::Doc(d) => {
                    // The upsert's insert branch must write the document
                    // `item_to_document` would write (issue #436); see
                    // `update_create::upsert_native_update`.
                    let result = self
                        .upsert_native_update(&coll, &key_filter, d, key, key_info)
                        .await?;
                    (Some(result), true)
                }
                NativeUpdate::Pipeline {
                    type_guard,
                    pipeline,
                } => {
                    // Compose the key filter with the type guard. If
                    // the doc exists but fails the guard, findAndModify
                    // returns None and we fall through to the slow
                    // path, which raises ValidationException for a
                    // value that is not a number and adds a number
                    // outside the native digit limits.
                    // Upsert is disabled here because a missing-doc
                    // "no match" is indistinguishable from a
                    // type-mismatch "no match"; the slow path handles
                    // both correctly.
                    let combined_filter = if let Some(guard) = type_guard {
                        doc! { "$and": [key_filter.clone(), guard] }
                    } else {
                        key_filter.clone()
                    };
                    let opts = mongodb::options::FindOneAndUpdateOptions::builder()
                        .upsert(false)
                        .return_document(ReturnDocument::After)
                        .build();
                    let result = coll
                        .find_one_and_update(combined_filter, pipeline)
                        .with_options(opts)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    if result.is_none() {
                        // Either the doc doesn't exist yet (need to
                        // upsert with proper type handling) or the
                        // guard rejected it. Fall through.
                        (None, false)
                    } else {
                        (Some(result), true)
                    }
                }
            };

            if took_fast {
                let result_doc = fast_filter.and_then(|d| d);
                self.recheck_indexes_after_write(
                    key_info,
                    key,
                    PriorImage::Changed(native_changed_names(actions, maps)),
                )
                .await;
                let new_item = if return_new {
                    result_doc.as_ref().map(document_to_item).transpose()?
                } else {
                    None
                };
                return Ok((None, new_item));
            }
        }

        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let tx_options = self.write_transaction_options();
        let contention_started = contention_clock_start();

        let mut last_cause = String::new();
        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            if contention_deadline_passed(attempt, contention_started, self.contention_deadline) {
                return Err(crate::write_conflict::contention_deadline_exhausted(
                    "UpdateItem",
                    self.contention_deadline,
                    &last_cause,
                ));
            }
            // Capture before the transaction's first database operation. A
            // later UpdateTable must invalidate this observation rather than
            // allowing a stale no-index result to be published.
            let cache_generation = self.gsi_cache_generation(&key_info.table_id);
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            // Sentinel returned by the attempt body to signal "the
            // OCC version guard didn't match; retry from a fresh
            // read." Distinct from TxErr::Transient because it isn't
            // a mongo-side conflict — the whole snapshot succeeded,
            // we just lost the CAS race.
            struct StaleVersion;
            #[allow(clippy::large_enum_variant)]
            enum AttemptOk {
                Committed(Option<Item>, Option<Item>),
                Stale,
                /// The key holds no document and the update only removes:
                /// nothing to write, nothing to return (issue #478).
                NoWrite,
            }

            let attempt_res: Result<AttemptOk, TxErr> = async {
                let existing_doc = coll
                    .find_one(key_filter.clone())
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;

                let current_version = existing_doc
                    .as_ref()
                    .and_then(|d| d.get_i64("_v").ok())
                    .unwrap_or(0);

                let existing_item = if let Some(doc) = existing_doc.as_ref() {
                    document_to_item(doc)?
                } else {
                    key.clone()
                };

                if let Some(cond) = condition {
                    let eval_item = if existing_doc.is_some() {
                        &existing_item
                    } else {
                        &std::collections::BTreeMap::new()
                    };
                    let passed = expression::evaluate_condition(cond, eval_item, maps)
                        .map_err(|e| TxErr::Fatal(StorageError::Validation(e.to_string())))?;
                    if !passed {
                        return Err(TxErr::Fatal(StorageError::ConditionFailed(
                            if existing_doc.is_some() {
                                Some(existing_item.clone())
                            } else {
                                None
                            },
                        )));
                    }
                }

                let pre_image = existing_doc.as_ref().map(|_| existing_item.clone());
                let old_item_for_stream = if return_old || stream.is_some() {
                    pre_image.clone()
                } else {
                    None
                };

                let mut new_item = existing_item;
                expression::apply_update_validated(
                    actions,
                    &mut new_item,
                    maps,
                    &key_info.vector_indexes,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| TxErr::Fatal(StorageError::Validation(e.to_string())))?;

                // Secondary-index keys on the written item. Operands whose
                // type the statement fixes were checked by the engine ahead of
                // the condition; a value written from an attribute reference or
                // from if_not_exists is only known now and carries the
                // service's computed-value wording, and a key the
                // statement leaves empty carries the update-expression wording.
                self.validate_index_keys_after_update(key_info, &new_item)
                    .await
                    .map_err(TxErr::Fatal)?;

                // The actions were applied above so that their validation
                // errors surface the same way as on an existing document;
                // with no document to change, the write is skipped.
                if existing_doc.is_none() && expression::removes_only(actions) {
                    return Ok(AttemptOk::NoWrite);
                }

                let mut new_doc = item_to_document(
                    &new_item,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )?;
                let new_version = current_version + 1;
                new_doc.insert("_v", new_version);

                if existing_doc.is_some() {
                    let mut versioned_filter = key_filter.clone();
                    if current_version == 0 {
                        versioned_filter.insert("_v", doc! { "$not": { "$gt": 0_i64 } });
                    } else {
                        versioned_filter.insert("_v", current_version);
                    }
                    let result = coll
                        .replace_one(versioned_filter, StoredDoc(new_doc))
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;

                    if result.matched_count == 0 {
                        // OCC CAS lost: someone else bumped _v after
                        // our find_one. Not a mongo conflict — the
                        // snapshot txn succeeded, we just have a
                        // stale read. Signal retry.
                        let _ = StaleVersion;
                        return Ok(AttemptOk::Stale);
                    }
                } else {
                    let opts = mongodb::options::ReplaceOptions::builder()
                        .upsert(true)
                        .build();
                    coll.replace_one(key_filter.clone(), StoredDoc(new_doc))
                        .with_options(opts)
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;
                }

                self.sync_indexes_in_session(
                    key_info,
                    pre_image.as_ref(),
                    Some(&new_item),
                    cache_generation,
                    &mut session,
                )
                .await?;

                if let Some(capture) = stream {
                    self.write_stream_inline_in_session(
                        key_info,
                        capture,
                        old_item_for_stream.as_ref(),
                        Some(&new_item),
                        &mut session,
                    )
                    .await?;
                }

                let old_item_result = if return_old {
                    old_item_for_stream
                } else {
                    None
                };
                let new_item_result = if return_new { Some(new_item) } else { None };
                Ok(AttemptOk::Committed(old_item_result, new_item_result))
            }
            .await;

            match attempt_res {
                Ok(AttemptOk::Committed(old, new)) => {
                    match self
                        .commit_write_transaction(&mut session, Some(&key_info.table_name))
                        .await?
                    {
                        CommitOutcome::Committed => return Ok((old, new)),
                        CommitOutcome::RerunBody(cause) => {
                            last_cause =
                                crate::write_conflict::retrying("UpdateItem", attempt, cause);
                            backoff_sleep(attempt).await;
                            continue;
                        }
                    }
                }
                Ok(AttemptOk::Stale) => {
                    last_cause = crate::write_conflict::retrying(
                        "UpdateItem",
                        attempt,
                        "the item's version changed between the read and the versioned replace"
                            .to_owned(),
                    );
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                    continue;
                }
                Ok(AttemptOk::NoWrite) => {
                    let _ = session.abort_transaction().await;
                    return Ok((None, None));
                }
                Err(TxErr::Transient(cause)) => {
                    last_cause = crate::write_conflict::retrying("UpdateItem", attempt, cause);
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                    continue;
                }
                Err(TxErr::Fatal(e)) => {
                    let _ = session.abort_transaction().await;
                    return Err(e);
                }
            }
        }

        // Retry ceiling exhausted: see `write_conflict::retry_budget_exhausted`.
        // The same answer as PutItem and DeleteItem, which lose their budget to
        // the same contention on the same item.
        Err(crate::write_conflict::retry_budget_exhausted(
            "UpdateItem",
            CONTENTION_RETRY_ATTEMPTS,
            &last_cause,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn query_impl(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
    ) -> Result<(Vec<Item>, Option<Item>), StorageError> {
        use futures::TryStreamExt;

        // Determine collection and effective key schema for the query target
        let (coll_name, effective_key_schema) = if let Some(idx_name) = index_name {
            let idx_info = self
                .index_info_by_table_id_impl(&key_info.table_id, idx_name)
                .await?;
            (
                data_collection_name(&idx_info.index_id),
                idx_info.key_schema.clone(),
            )
        } else {
            (
                data_collection_name(&key_info.table_id),
                key_info.key_schema.clone(),
            )
        };
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        // Build the query filter — handle multi-part HASH keys
        let pk_text = if key_condition.extra_pk_conditions.is_empty() {
            let pk_value = resolve_key_expr(&key_condition.pk_value, maps)?;
            pk_to_text(&pk_value)
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .into_owned()
        } else {
            let mut parts = Vec::with_capacity(1 + key_condition.extra_pk_conditions.len());
            let first_val = resolve_key_expr(&key_condition.pk_value, maps)?;
            parts.push(
                pk_to_text(&first_val)
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                    .into_owned(),
            );
            for (_, value) in &key_condition.extra_pk_conditions {
                let val = resolve_key_expr(value, maps)?;
                parts.push(
                    pk_to_text(&val)
                        .map_err(|e| StorageError::Internal(e.to_string()))?
                        .into_owned(),
                );
            }
            encode_netstring_composite(&parts)
        };

        let mut filter = doc! { "pk": &pk_text };

        extenddb_storage::util::refuse_conditions_beyond_first_range(
            key_condition,
            &effective_key_schema,
            &maps.names,
            "MongoDB",
        )?;

        // Determine sort key field using effective key schema
        let sk_field = sk_field_name(&effective_key_schema, &key_info.attribute_definitions);

        // Apply sort key condition
        if let Some(ref sk_cond) = key_condition.sk_condition
            && let Some(sk_f) = sk_field
        {
            let sk_filter = build_sk_filter(sk_cond, sk_f, maps)?;
            for (k, v) in sk_filter {
                filter.insert(k, v);
            }
        }

        // Apply exclusive_start_key pagination.
        //
        // For a base-table query the cursor is a single sort-key comparison:
        // base-table items are uniquely keyed by (pk, sk), so `sk > cursor`
        // is unambiguous.
        //
        // For an index query the cursor is a compound tuple over
        // (index_sk?, base_pk, base_sk?). Index-key values are non-unique —
        // duplicates fall through to the base-key tie-breaker. Express as
        // a lexicographic `$or` of the shape
        //     (a > A) OR (a == A AND b > B) OR (a == A AND b == B AND c > C)
        // (with `<` when reverse). RFC-0003 §2.6.
        let is_index = index_name.is_some();
        if let Some(start_key) = exclusive_start_key {
            let cmp_gt = if forward { "$gt" } else { "$lt" };
            if is_index {
                let idx_sk_pair =
                    match sk_info(&effective_key_schema, &key_info.attribute_definitions) {
                        Some((sk_name, sk_type)) => start_key
                            .get(sk_name)
                            .map(|v| sk_to_bson(v, sk_type))
                            .transpose()?
                            .map(|b| (sk_field.expect("sk_field present when sk_info is Some"), b)),
                        None => None,
                    };
                let base_pk_bson: Option<bson::Bson> = {
                    // Build the base_pk text the same way the write path
                    // does — composite_pk_to_text on the base key schema.
                    // If the start_key is malformed we skip pagination
                    // (result is a query that may return duplicates).
                    let text = composite_pk_to_text(start_key, &key_info.base_key_schema).ok();
                    text.map(bson::Bson::String)
                };
                let base_sk_pair =
                    match sk_info(&key_info.base_key_schema, &key_info.attribute_definitions) {
                        Some((sk_name, sk_type)) => start_key
                            .get(sk_name)
                            .map(|v| sk_to_bson(v, sk_type))
                            .transpose()?
                            .map(|b| (format!("base_sk_{}", sk_suffix(sk_type)), b)),
                        None => None,
                    };

                let mut or_clauses: Vec<Document> = Vec::new();
                if let Some((sk_f, sk_bson)) = idx_sk_pair.clone() {
                    or_clauses.push(doc! { sk_f: { cmp_gt: sk_bson } });
                }
                if let Some(bp) = base_pk_bson.clone() {
                    let mut clause = Document::new();
                    if let Some((sk_f, sk_bson)) = idx_sk_pair.clone() {
                        clause.insert(sk_f, sk_bson);
                    }
                    clause.insert("base_pk", doc! { cmp_gt: bp });
                    or_clauses.push(clause);
                }
                if let (Some(bp), Some((base_sk_f, base_sk_bson))) =
                    (base_pk_bson, base_sk_pair.clone())
                {
                    let mut clause = Document::new();
                    if let Some((sk_f, sk_bson)) = idx_sk_pair {
                        clause.insert(sk_f, sk_bson);
                    }
                    clause.insert("base_pk", bp);
                    clause.insert(base_sk_f, doc! { cmp_gt: base_sk_bson });
                    or_clauses.push(clause);
                }

                if !or_clauses.is_empty() {
                    // Merge with any existing $or (unlikely — sk_condition
                    // uses ranged operators, not $or) by wrapping in $and.
                    if filter.contains_key("$or") {
                        let existing = filter.remove("$or").unwrap();
                        filter.insert(
                            "$and",
                            bson::bson!([{ "$or": existing }, { "$or": or_clauses }]),
                        );
                    } else {
                        filter.insert("$or", or_clauses);
                    }
                }
            } else if let (Some(sk_f), Some((sk_name, sk_type))) = (
                sk_field,
                sk_info(&effective_key_schema, &key_info.attribute_definitions),
            ) && let Some(sk_val) = start_key.get(sk_name)
            {
                let sk_bson = sk_to_bson(sk_val, sk_type)?;
                // Merge the resume bound into any existing sort-key
                // predicate rather than replacing it. Naive
                // `filter.insert(sk_f, {$gt: cursor})` drops the
                // caller's original range/prefix/eq bound and returns
                // items outside it on page 2+ (RFC-0003 §7.2).
                let cursor_bound = doc! { cmp_gt: sk_bson };
                match filter.remove(sk_f) {
                    None => {
                        filter.insert(sk_f, cursor_bound);
                    }
                    Some(bson::Bson::Document(mut existing)) => {
                        // Existing predicate already uses operators
                        // ($gte/$lte/$lt/...); merge ours into the
                        // same operator map. If the caller and the
                        // cursor share an operator (both $gt on a
                        // forward page whose caller filtered $gt),
                        // overwriting with the cursor is correct —
                        // the cursor's bound is always strictly
                        // beyond the caller's for that direction.
                        for (k, v) in cursor_bound {
                            existing.insert(k, v);
                        }
                        filter.insert(sk_f, existing);
                    }
                    Some(scalar) => {
                        // Caller's predicate was an equality
                        // (`sk = X`). Combine with the resume bound
                        // under $and — a scalar sk_f binding can't
                        // hold a $gt sibling.
                        let clauses = bson::bson!([
                            { sk_f: scalar },
                            { sk_f: cursor_bound },
                        ]);
                        if let Some(existing_and) = filter.remove("$and") {
                            let mut combined = match existing_and {
                                bson::Bson::Array(a) => a,
                                other => vec![other],
                            };
                            if let bson::Bson::Array(new) = clauses {
                                combined.extend(new);
                            }
                            filter.insert("$and", combined);
                        } else {
                            filter.insert("$and", clauses);
                        }
                    }
                }
            }
        }

        // Build sort direction. For indexes the sort tuple is
        // (index_sk?, base_pk, base_sk?) so pagination lands deterministic
        // within a group of items sharing index keys.
        let sort_direction = if forward { 1 } else { -1 };
        let sort_doc = if is_index {
            let mut sd = Document::new();
            if let Some(sk_f) = sk_field {
                sd.insert(sk_f, sort_direction);
            }
            sd.insert("base_pk", sort_direction);
            if let Some((_, sk_type)) =
                sk_info(&key_info.base_key_schema, &key_info.attribute_definitions)
            {
                sd.insert(format!("base_sk_{}", sk_suffix(sk_type)), sort_direction);
            }
            sd
        } else if let Some(sk_f) = sk_field {
            doc! { sk_f: sort_direction }
        } else {
            doc! { "pk": sort_direction }
        };

        // Apply limit (fetch one extra for pagination)
        let fetch_limit = limit.map(|l| l + 1);

        let collation_opt = if sk_field == Some("sk_s") {
            Some(
                mongodb::options::Collation::builder()
                    .locale("simple".to_string())
                    .build(),
            )
        } else {
            None
        };

        let opts = mongodb::options::FindOptions::builder()
            .sort(sort_doc)
            .limit(fetch_limit)
            .collation(collation_opt)
            .build();

        let cursor = coll
            .find(filter)
            .with_options(opts)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let docs: Vec<StoredDoc> = cursor
            .try_collect()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut items: Vec<Item> = docs
            .iter()
            .map(document_to_item)
            .collect::<Result<Vec<_>, _>>()?;

        // Binary begins_with used to require a post-fetch pass because
        // BSON Binary comparison is length-first and $gte/$lt-on-Binary
        // dropped matches whenever the prefix was shorter than the stored
        // value. Since D-M5 stores binary sort keys as hex strings, the
        // $gte/$lt filter emitted by build_sk_filter is now authoritative
        // and no post-fetch filtering is needed. RFC-0003 §1.4.

        // Handle pagination. For an index query, LEK carries both the
        // index-key components and the base-key components so the next
        // page's ExclusiveStartKey can resolve the compound cursor.
        // RFC-0003 §7.2.
        let last_evaluated_key = if let Some(l) = limit {
            #[allow(clippy::cast_sign_loss)]
            let l_usize = l as usize;
            if items.len() > l_usize {
                items.truncate(l_usize);
                items.last().map(|item| {
                    if is_index {
                        let mut key = extract_key(item, &effective_key_schema);
                        let base_key = extract_key(item, &key_info.base_key_schema);
                        for (k, v) in base_key {
                            key.entry(k).or_insert(v);
                        }
                        key
                    } else {
                        extract_key(item, &key_info.key_schema)
                    }
                })
            } else {
                None
            }
        } else {
            None
        };

        Ok((items, last_evaluated_key))
    }

    async fn scan_impl(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
    ) -> Result<(Vec<Item>, Option<Item>), StorageError> {
        use futures::TryStreamExt;

        // The effective key schema for the collection under scan: index
        // schema for index scans (where the collection's _id encodes index
        // keys), base schema for base-table scans.
        let (coll_name, effective_key_schema) = if let Some(idx_name) = index_name {
            let idx_info = self
                .index_info_by_table_id_impl(&key_info.table_id, idx_name)
                .await?;
            (
                data_collection_name(&idx_info.index_id),
                idx_info.key_schema.clone(),
            )
        } else {
            (
                data_collection_name(&key_info.table_id),
                key_info.key_schema.clone(),
            )
        };
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let is_index = index_name.is_some();
        let mut filter = Document::new();

        // Apply exclusive_start_key for pagination. Base tables use _id
        // ordering (netstring-encoded); index scans use a compound cursor
        // over (pk, sk?, base_pk, base_sk?) so items with duplicate index
        // keys don't confuse pagination. RFC-0003 §7.2, §2.6.
        if let Some(start_key) = exclusive_start_key {
            if is_index {
                let idx_pk_bson: Option<bson::Bson> =
                    composite_pk_to_text(start_key, &effective_key_schema)
                        .ok()
                        .map(bson::Bson::String);
                let idx_sk_pair =
                    match sk_info(&effective_key_schema, &key_info.attribute_definitions) {
                        Some((sk_name, sk_type)) => start_key
                            .get(sk_name)
                            .map(|v| sk_to_bson(v, sk_type))
                            .transpose()?
                            .map(|b| (format!("sk_{}", sk_suffix(sk_type)), b)),
                        None => None,
                    };
                let base_pk_bson: Option<bson::Bson> =
                    composite_pk_to_text(start_key, &key_info.base_key_schema)
                        .ok()
                        .map(bson::Bson::String);
                let base_sk_pair =
                    match sk_info(&key_info.base_key_schema, &key_info.attribute_definitions) {
                        Some((sk_name, sk_type)) => start_key
                            .get(sk_name)
                            .map(|v| sk_to_bson(v, sk_type))
                            .transpose()?
                            .map(|b| (format!("base_sk_{}", sk_suffix(sk_type)), b)),
                        None => None,
                    };

                let mut or_clauses: Vec<Document> = Vec::new();
                if let Some(ip) = idx_pk_bson.clone() {
                    or_clauses.push(doc! { "pk": { "$gt": ip } });
                }
                if let (Some(ip), Some((sk_f, sk_bson))) =
                    (idx_pk_bson.clone(), idx_sk_pair.clone())
                {
                    or_clauses.push(doc! {
                        "pk": ip,
                        sk_f: { "$gt": sk_bson },
                    });
                }
                if let (Some(ip), Some(bp)) = (idx_pk_bson.clone(), base_pk_bson.clone()) {
                    let mut clause = doc! { "pk": ip };
                    if let Some((sk_f, sk_bson)) = idx_sk_pair.clone() {
                        clause.insert(sk_f, sk_bson);
                    }
                    clause.insert("base_pk", doc! { "$gt": bp });
                    or_clauses.push(clause);
                }
                if let (Some(ip), Some(bp), Some((base_sk_f, base_sk_bson))) =
                    (idx_pk_bson, base_pk_bson, base_sk_pair)
                {
                    let mut clause = doc! { "pk": ip };
                    if let Some((sk_f, sk_bson)) = idx_sk_pair {
                        clause.insert(sk_f, sk_bson);
                    }
                    clause.insert("base_pk", bp);
                    clause.insert(base_sk_f, doc! { "$gt": base_sk_bson });
                    or_clauses.push(clause);
                }

                if !or_clauses.is_empty() {
                    filter.insert("$or", or_clauses);
                }
            } else {
                // Base-table scan: unique (pk, sk) means _id > cursor.
                let start_pk = composite_pk_to_text(start_key, &effective_key_schema)?;
                if let Some((sk_name, _)) =
                    sk_info(&effective_key_schema, &key_info.attribute_definitions)
                {
                    if let Some(sk_val) = start_key.get(sk_name) {
                        let sk_text = match sk_val {
                            AttributeValue::S(s) => s.clone(),
                            AttributeValue::N(n) => n.clone(),
                            AttributeValue::B(b) => {
                                use base64::Engine;
                                base64::engine::general_purpose::STANDARD.encode(b)
                            }
                            _ => return Err(StorageError::Internal("invalid sk type".to_string())),
                        };
                        let start_id = composite_id(&start_pk, &sk_text);
                        filter.insert("_id", doc! { "$gt": start_id });
                    }
                } else {
                    filter.insert("_id", doc! { "$gt": &start_pk });
                }
            }
        }

        // Sort key. Index scans sort by (pk, sk?, base_pk, base_sk?) so
        // pagination is well-defined across items sharing index keys.
        // Base-table scans sort by _id (unique).
        let sort_doc = if is_index {
            let mut sd = doc! { "pk": 1 };
            if let Some((_, sk_type)) =
                sk_info(&effective_key_schema, &key_info.attribute_definitions)
            {
                sd.insert(format!("sk_{}", sk_suffix(sk_type)), 1);
            }
            sd.insert("base_pk", 1);
            if let Some((_, sk_type)) =
                sk_info(&key_info.base_key_schema, &key_info.attribute_definitions)
            {
                sd.insert(format!("base_sk_{}", sk_suffix(sk_type)), 1);
            }
            sd
        } else {
            doc! { "_id": 1 }
        };

        // Lazy cursor iteration. The segment filter (CRC32 hash of pk
        // mod total_segments) is applied per-item after fetching, so
        // any hard server-side limit interacts badly with skew: with
        // a modest hot-key concentration, a whole `(limit+1) *
        // total_segments` window can land in one segment and leave
        // the others empty, terminating the scan early with the
        // remaining items silently dropped. RFC-0003 §7.3.
        //
        // Instead, stream the cursor and stop when either
        //   (a) we have `limit + 1` in-segment items (so we know we
        //       need a LEK for the next page), or
        //   (b) the cursor is exhausted.
        // The batch size is a network hint, not a bound: it sizes each
        // trip to what the caller asked for, so a chunked read pulls one
        // batch of `limit + 1` documents instead of the driver's default
        // (101, then up to 16 MB per getMore), and a skewed segment scan
        // keeps pulling further batches until it has its items.
        let target = limit.map(|l| {
            #[allow(clippy::cast_sign_loss)]
            let l = l as usize;
            l + 1
        });
        let mut opts = mongodb::options::FindOptions::builder()
            .sort(sort_doc)
            .build();
        opts.batch_size = target.map(|t| u32::try_from(t).unwrap_or(u32::MAX));

        let mut cursor = coll
            .find(filter)
            .with_options(opts)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut items: Vec<Item> = Vec::new();

        while let Some(doc) = cursor
            .try_next()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?
        {
            let item = document_to_item(&doc)?;

            if let (Some(seg), Some(total)) = (segment, total_segments) {
                let pk_text = composite_pk_to_text(&item, &key_info.key_schema)?;
                if scan_segment(pk_text.as_bytes(), total) != seg {
                    continue;
                }
            }

            items.push(item);

            if let Some(t) = target
                && items.len() >= t
            {
                break;
            }
        }

        // Handle pagination. For index scans, LEK includes both the
        // index-key and base-key components. RFC-0003 §7.2.
        let last_evaluated_key = if let Some(l) = limit {
            #[allow(clippy::cast_sign_loss)]
            let l_usize = l as usize;
            if items.len() > l_usize {
                items.truncate(l_usize);
                items.last().map(|item| {
                    if is_index {
                        let mut key = extract_key(item, &effective_key_schema);
                        let base_key = extract_key(item, &key_info.base_key_schema);
                        for (k, v) in base_key {
                            key.entry(k).or_insert(v);
                        }
                        key
                    } else {
                        extract_key(item, &key_info.key_schema)
                    }
                })
            } else {
                None
            }
        } else {
            None
        };

        Ok((items, last_evaluated_key))
    }

    // ── Native MongoDB Update (fast path) ─────────────────────────────

    /// Try to express the update as a native MongoDB atomic update.
    ///
    /// Returns:
    /// - `Some(NativeUpdate::Doc(...))` for a plain operator update
    ///   (`$set`/`$unset`/`$inc`), served by
    ///   `find_one_and_update(filter, doc)`.
    /// - `Some(NativeUpdate::Pipeline(...))` for a numeric `ADD` of a delta
    ///   that `native_add_delta` accepts, which
    ///   requires an aggregation-pipeline update (`$set` with computed
    ///   expressions) to convert the string-stored `.N` value to a
    ///   `Decimal128`, add the delta, and convert back — all
    ///   server-side.
    /// - `None` on anything else: set-typed `ADD`, a numeric `ADD` of a
    ///   delta that `native_add_delta` refuses, `DELETE`, `list_append`,
    ///   `if_not_exists`, arithmetic, multi-component paths. Those fall
    ///   through to the session-scoped read-modify-write path.
    ///
    /// The pipeline form is what makes RFC-0003 §4.4 achievable
    /// without a numeric shadow field: 50+ concurrent
    /// `UpdateItem ADD counter :one` calls all apply cumulatively
    /// because mongo serializes doc-scoped write locks around the
    /// pipeline's read + compute + write, no OCC retry needed.
    fn try_build_native_update(
        actions: &[UpdateAction],
        maps: &ExpressionMaps,
    ) -> Option<NativeUpdate> {
        let mut set_doc = Document::new();
        let mut unset_doc = Document::new();
        let mut num_adds: Vec<(String, NativeAddDelta)> = Vec::new();

        for action in actions {
            match action {
                UpdateAction::Add { path, value } => {
                    if path.len() != 1 {
                        return None;
                    }
                    let attr_name = native_attribute_name(path, maps)?;
                    let val = match value {
                        Expr::Placeholder(name) => maps.resolve_value(name).ok()?,
                        _ => return None,
                    };
                    match val {
                        AttributeValue::N(n) => {
                            // Only a delta `native_add_delta` accepts takes
                            // this path, and the filter below admits only
                            // the stored values that keep the sum exact and
                            // in range.
                            num_adds.push((attr_name, native_add_delta(n)?));
                        }
                        AttributeValue::SS(_) | AttributeValue::NS(_) | AttributeValue::BS(_) => {
                            // Set ADD — $addToSet would work in theory
                            // but our .SS/.NS/.BS storage keeps the
                            // values inside item_data.<attr>.SS as an
                            // array. Not urgent enough to expand yet.
                            return None;
                        }
                        _ => return None,
                    }
                }
                UpdateAction::Delete { .. } => return None,
                UpdateAction::Set { path, value } => {
                    if path.len() != 1 {
                        return None;
                    }
                    let attr_name = native_attribute_name(path, maps)?;
                    let val = match value {
                        Expr::Placeholder(name) => maps.resolve_value(name).ok()?,
                        _ => return None, // complex expressions (if_not_exists, list_append, arithmetic)
                    };
                    let field = format!("item_data.{attr_name}");
                    // The value lands inside item_data. A nested field name
                    // holding U+0000 or U+0001 is stored escaped in a marked
                    // document and as it is in another, and this path does
                    // not read the document, so such a value takes the slow
                    // path; any other value is stored the same in both.
                    let val_json = serde_json::to_value(val).ok()?;
                    if names_need_escape(&val_json) {
                        return None;
                    }
                    let val_bson = bson::to_bson(&val_json).ok()?;
                    set_doc.insert(field, val_bson);
                }
                UpdateAction::Remove { path } => {
                    if path.len() != 1 {
                        return None;
                    }
                    let attr_name = native_attribute_name(path, maps)?;
                    let field = format!("item_data.{attr_name}");
                    unset_doc.insert(field, 1);
                }
            }
        }

        if set_doc.is_empty() && unset_doc.is_empty() && num_adds.is_empty() {
            return None;
        }

        if !num_adds.is_empty() {
            // Aggregation-pipeline stage. `$set` accepts computed
            // expressions here (unlike an operator update's `$set`).
            // Each numeric ADD is `<field> = toString(toDecimal(field
            // or 0) + delta)`; `$unset` is expressed as `<field> =
            // "$$REMOVE"`; SET actions are literal assignments. `_v`
            // is bumped in the same stage. `$literal` makes each SET value a
            // constant: a `$` string or member name is not read as an
            // expression, and a document value replaces the attribute instead
            // of merging into the embedded document it replaces.
            let mut stage: Document = Document::new();
            for (k, v) in &set_doc {
                stage.insert(k, doc! { "$literal": v.clone() });
            }
            for k in unset_doc.keys() {
                stage.insert(k, "$$REMOVE");
            }
            // Guard: the fast path never reads the pre-image, so it cannot
            // see an attribute that is not a number (ADD to a string), or a
            // stored number the sum would round or take out of range.
            // Require every ADD target to be absent or to hold a number
            // written without an exponent, within the digit limits that
            // keep the sum with its delta exact (`NativeAddDelta::stored`).
            // Otherwise the filter matches nothing and the caller falls back
            // to the slow path, which reads the pre-image and applies the
            // update with the update evaluator: the sum, a type mismatch, or
            // the number check's ValidationException.
            let mut guard_clauses: Vec<Document> = Vec::with_capacity(num_adds.len());
            for (attr, delta) in &num_adds {
                let field = format!("item_data.{attr}.N");
                let field_ref = format!("${field}");
                let attr_path = format!("item_data.{attr}");
                stage.insert(
                    &field,
                    doc! {
                        "$toString": {
                            "$add": [
                                { "$toDecimal": { "$ifNull": [ &field_ref, "0" ] } },
                                { "$toDecimal": bson::Bson::Decimal128(delta.value) },
                            ]
                        }
                    },
                );
                guard_clauses.push(doc! {
                    "$or": [
                        { &attr_path: { "$exists": false } },
                        { &field: { "$regex": delta.stored.as_str() } },
                    ]
                });
            }
            stage.insert(
                "_v",
                doc! { "$add": [ { "$ifNull": [ "$_v", 0_i64 ] }, 1_i64 ] },
            );
            let type_guard = if guard_clauses.is_empty() {
                None
            } else if guard_clauses.len() == 1 {
                Some(guard_clauses.into_iter().next().unwrap())
            } else {
                Some(doc! { "$and": guard_clauses })
            };
            return Some(NativeUpdate::Pipeline {
                type_guard,
                pipeline: vec![doc! { "$set": stage }],
            });
        }

        let mut update = Document::new();
        if !set_doc.is_empty() {
            update.insert("$set", set_doc);
        }
        if !unset_doc.is_empty() {
            update.insert("$unset", unset_doc);
        }

        // Bump `_v` on every native fast-path write. Without this a
        // fast-path commit leaves `_v` at its previous value, and a
        // slow-path update running concurrently against that same
        // stale value can pass its versioned-filter guard and
        // overwrite the fast-path write (lost update, RFC-0003 §4.4).
        let mut inc_doc = Document::new();
        inc_doc.insert("_v", 1_i64);
        update.insert("$inc", inc_doc);

        Some(NativeUpdate::Doc(update))
    }

    // ── GSI Sync ──────────────────────────────────────────────────────

    /// Fetch (index_name, key_schema) for every index on the table.
    /// Used by up-front input validation so PutItem / UpdateItem
    /// rejects wrong-type or empty index-key attributes with a
    /// top-level ValidationException before doing any write work
    /// (D-M10, matches postgres put_item.rs).
    async fn fetch_index_key_schemas(
        &self,
        key_info: &TableKeyInfo,
    ) -> Result<IndexKeySchemas, StorageError> {
        use futures::TryStreamExt;

        if let Some(false) = self.gsi_cache_get_fresh(&key_info.table_id) {
            return Ok(IndexKeySchemas::default());
        }

        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        let mut cursor = indexes_coll
            .find(index_recheck::index_rows_filter(&key_info.table_id))
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut rows = Vec::new();
        while let Some(idx_doc) = cursor
            .try_next()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?
        {
            rows.extend(index_recheck::IndexRow::parse(&idx_doc));
        }
        if rows.is_empty() {
            return Ok(IndexKeySchemas::default());
        }
        // Typed from the index rows, as index maintenance types the entries,
        // so the checks refuse what maintenance could not index.
        let attribute_definitions = self
            .index_definitions(key_info, &rows, None)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(IndexKeySchemas {
            pairs: rows
                .into_iter()
                .map(|r| (r.index_name, r.key_schema))
                .collect(),
            attribute_definitions,
        })
    }

    /// Reject an item whose secondary-index key attributes have the
    /// wrong scalar type or are empty. Called by put/update before
    /// the transaction is opened — matches postgres semantics of
    /// surfacing this as a top-level ValidationException rather than
    /// letting sync_indexes silently drop the malformed index doc
    /// (`data/mod.rs::index_document` skips typed sk fields on type
    /// mismatch, leaving the row un-locatable for subsequent
    /// deletes). RFC-0003 §2.3.
    async fn validate_index_keys_for_item(
        &self,
        key_info: &TableKeyInfo,
        item: &Item,
    ) -> Result<(), StorageError> {
        let idx_pairs = self.fetch_index_key_schemas(key_info).await?;
        if idx_pairs.pairs.is_empty() {
            return Ok(());
        }
        let refs: Vec<extenddb_core::validation::IndexKeyRef<'_>> = idx_pairs
            .pairs
            .iter()
            .map(|(name, ks)| extenddb_core::validation::IndexKeyRef {
                index_name: name.as_str(),
                key_schema: ks.as_slice(),
            })
            .collect();
        extenddb_core::validation::validate_index_keys(
            item,
            &refs,
            &idx_pairs.attribute_definitions,
        )
        .map_err(|e| StorageError::Validation(e.to_string()))
    }

    /// Secondary-index key checks on the item an UpdateExpression produced:
    /// a computed value of the wrong type, reported with the service's
    /// post-apply wording, and a key left empty, reported with the
    /// update-expression wording.
    async fn validate_index_keys_after_update(
        &self,
        key_info: &TableKeyInfo,
        item: &Item,
    ) -> Result<(), StorageError> {
        let idx_pairs = self.fetch_index_key_schemas(key_info).await?;
        if idx_pairs.pairs.is_empty() {
            return Ok(());
        }
        let refs: Vec<extenddb_core::validation::IndexKeyRef<'_>> = idx_pairs
            .pairs
            .iter()
            .map(|(name, ks)| extenddb_core::validation::IndexKeyRef {
                index_name: name.as_str(),
                key_schema: ks.as_slice(),
            })
            .collect();
        extenddb_core::validation::validate_index_key_types_after_update(
            item,
            &refs,
            &idx_pairs.attribute_definitions,
        )
        .map_err(|e| StorageError::Validation(e.to_string()))?;
        extenddb_core::validation::validate_index_key_not_empty(
            item,
            &refs,
            extenddb_core::validation::SecondaryIndexEmptyContext::UpdateExpression,
        )
        .map_err(|e| StorageError::Validation(e.to_string()))
    }

    async fn sync_indexes_in_session(
        &self,
        key_info: &TableKeyInfo,
        old_item: Option<&Item>,
        new_item: Option<&Item>,
        cache_generation: crate::GsiObservation,
        session: &mut mongodb::ClientSession,
    ) -> Result<(), StorageError> {
        // The catalog is read inside the transaction even when the cache says
        // the table has no indexes: the cache is per process, and another
        // instance may have added an index since it was filled. The entries
        // are typed from the index rows, not from `key_info`, which can come
        // from a cache that predates an index (`index_recheck::IndexRow`).
        let indexes_coll = self.catalog_db.collection::<Document>("indexes");
        let mut cursor = indexes_coll
            .find(index_recheck::index_rows_filter(&key_info.table_id))
            .session(&mut *session)
            .await
            .map_err(crate::write_conflict::transaction_error)?;
        let mut rows = Vec::new();
        while let Some(idx_doc) = cursor
            .next(session)
            .await
            .transpose()
            .map_err(crate::write_conflict::transaction_error)?
        {
            rows.extend(index_recheck::IndexRow::parse(&idx_doc));
        }
        drop(cursor);
        let found_any = !rows.is_empty();
        let definitions = if found_any {
            self.index_definitions(key_info, &rows, Some(&mut *session))
                .await
                .map_err(crate::write_conflict::transaction_error)?
        } else {
            Vec::new()
        };

        for row in &rows {
            let idx_coll = self
                .data_db
                .collection::<StoredDoc>(&data_collection_name(&row.index_id));

            // An item whose index key is not of its declared type, or is
            // empty, has no entry: there is none to delete for the old item,
            // and none is written for the new one. Such a new item reaches
            // here only from an instance whose index checks ran before it
            // knew of the index, and is accepted as DynamoDB accepts it in
            // the first moments after UpdateTable adds the index. A key the
            // index cannot hold (a number sort key of more than 34
            // significant digits) refuses the write. An old item with such a
            // key, which an instance stored before it knew of the index, has
            // no entry: the entries of its base key are deleted, so the item
            // can still be deleted or rewritten.
            if let Some(old) = old_item
                && index_recheck::indexable(old, &row.key_schema, &definitions)
            {
                let projected_old =
                    project_item(old, &row.key_schema, &key_info.key_schema, &row.projection);
                let old_filter = match index_entry_filter(
                    &projected_old,
                    &row.key_schema,
                    &key_info.key_schema,
                    &definitions,
                ) {
                    Err(StorageError::Validation(_)) => {
                        index_recheck::base_key_filter(old, key_info)?
                    }
                    other => other?,
                };
                // Propagate the error rather than swallowing it — RFC-0003
                // §2.2 requires deleting the old entry when a write changes
                // or removes a GSI key attribute, and RFC-0003 §9.1 forbids
                // silent side-effect drops. A transient error here would
                // leave the stale index row live under the old GSI-key
                // value even though the base item no longer has it, and
                // subsequent queries would return the stale projection
                // forever.
                idx_coll
                    .delete_one(old_filter)
                    .session(&mut *session)
                    .await
                    .map_err(crate::write_conflict::transaction_error)?;
            }

            if let Some(new) = new_item
                && index_recheck::indexable(new, &row.key_schema, &definitions)
            {
                let projected =
                    project_item(new, &row.key_schema, &key_info.key_schema, &row.projection);
                let entry = index_document(
                    &projected,
                    &row.key_schema,
                    &key_info.key_schema,
                    &definitions,
                )?;
                let filter = index_entry_filter(
                    &projected,
                    &row.key_schema,
                    &key_info.key_schema,
                    &definitions,
                )?;
                let opts = mongodb::options::ReplaceOptions::builder()
                    .upsert(true)
                    .build();
                idx_coll
                    .replace_one(filter, StoredDoc(entry))
                    .with_options(opts)
                    .session(&mut *session)
                    .await
                    .map_err(crate::write_conflict::transaction_error)?;
            }
        }

        self.gsi_cache_set_if_generation(&key_info.table_id, cache_generation, found_any);
        Ok(())
    }

    async fn write_stream_inline_in_session(
        &self,
        key_info: &TableKeyInfo,
        capture: &StreamCapture,
        old_item: Option<&Item>,
        new_item: Option<&Item>,
        session: &mut mongodb::ClientSession,
    ) -> Result<(), StorageError> {
        let source_item = new_item.or(old_item);
        let Some(source) = source_item else {
            return Ok(());
        };

        let Some(event) = StreamEventName::of_write(old_item, new_item) else {
            return Ok(());
        };

        let keys: std::collections::BTreeMap<String, AttributeValue> = key_info
            .key_schema
            .iter()
            .filter_map(|ks| {
                source
                    .get(&ks.attribute_name)
                    .map(|v| (ks.attribute_name.clone(), v.clone()))
            })
            .collect();

        let size = source_item.map_or(0, |i| i64::try_from(item_size_bytes(i)).unwrap_or(i64::MAX));

        let pk_name = &key_info.key_schema[0].attribute_name;
        let pk_str = source
            .get(pk_name)
            .map(|v| match v {
                AttributeValue::S(s) => s.clone(),
                AttributeValue::N(n) => n.clone(),
                AttributeValue::B(b) => {
                    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, b)
                }
                _ => String::new(),
            })
            .unwrap_or_default();

        // Both shard resolution and sequence-number assignment run inside
        // the same session as the data write. This is what makes stream
        // ordering safe under contention — see
        // stream_engine::next_sequence_number_in_session for the full
        // rationale.
        let Some(shard_id) = self
            .assign_shard_in_session(
                &key_info.account_id,
                &key_info.table_name,
                &pk_str,
                &mut *session,
            )
            .await?
        else {
            return Ok(());
        };
        let seq = self
            .next_sequence_number_in_session(&shard_id, &mut *session)
            .await?;

        // The shard's stream decides the view type, not the capture, which can
        // come from key info cached before the stream was replaced.
        let view_type =
            extenddb_storage::stream_lineage::shard_view_type(&shard_id, capture.view_type);
        let (old_image, new_image) =
            extenddb_storage::stream_lineage::images_for(view_type, old_item, new_item);

        // One wall-clock read feeds both the record's ApproximateCreationDateTime
        // and the created_at field, so the two never disagree.
        let created_at = mongodb::bson::DateTime::now();
        let record = StreamRecord {
            event_id: uuid::Uuid::new_v4().to_string(),
            event_name: event,
            event_version: "1.1".to_owned(),
            event_source: "aws:dynamodb".to_owned(),
            aws_region: capture.region.to_string(),
            dynamodb: StreamRecordData {
                approximate_creation_date_time: created_at.timestamp_millis().div_euclid(1_000),
                keys,
                new_image,
                old_image,
                sequence_number: seq,
                size_bytes: size,
                stream_view_type: view_type,
            },
            user_identity: capture.user_identity.clone(),
        };

        let record_json =
            serde_json::to_value(&record).map_err(|e| StorageError::Internal(e.to_string()))?;
        // The record's key and image maps carry attribute names as object
        // keys, which become BSON field names; convert through the same
        // helper as item_data, and mark the record when it escaped them.
        let (record_bson, escaped) = json_to_item_data(record_json)?;

        // key_info already carries table_id — no need to re-read the catalog
        // just to resolve it, and re-reading inside the session against the
        // tables collection would join to the counter/records write set
        // needlessly.
        let table_id = &key_info.table_id;

        let mut record_doc = doc! {
            "sequence_number": &record.dynamodb.sequence_number,
            "shard_id": &shard_id,
            "table_id": table_id,
            "event_name": crate::stream_engine::event_name_ddb_str(record.event_name),
            "record_data": record_bson,
            "created_at": created_at,
        };
        if escaped {
            record_doc.insert(NAMES_ESCAPED, true);
        }
        let records_coll = self.data_db.collection::<StoredDoc>("stream_records");
        records_coll
            .insert_one(StoredDoc(record_doc))
            .session(&mut *session)
            .await
            .map_err(crate::write_conflict::transaction_error)?;

        Ok(())
    }

    // ── Transactions ──────────────────────────────────────────────────

    async fn transact_get_items_impl(
        &self,
        ops: &[(TableKeyInfo, Item)],
    ) -> Result<Vec<Option<Item>>, StorageError> {
        use extenddb_core::types::CancellationReason;
        use extenddb_core::validation;

        // Validate key types before starting transaction
        let mut reasons: Vec<CancellationReason> = Vec::with_capacity(ops.len());
        let mut any_failed = false;
        for (key_info, key) in ops {
            match validation::validate_key_only(
                key,
                &key_info.key_schema,
                &key_info.attribute_definitions,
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

        // Use a MongoDB session with the configured transaction read concern.
        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let tx_options = self.read_transaction_options();

        session
            .start_transaction()
            .with_options(tx_options)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut results = Vec::with_capacity(ops.len());
        for (key_info, key) in ops {
            let coll_name = data_collection_name(&key_info.table_id);
            let coll = self.data_db.collection::<StoredDoc>(&coll_name);
            let filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;
            let doc = coll
                .find_one(filter)
                .session(&mut session)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let item = doc.as_ref().map(document_to_item).transpose()?;
            results.push(item);
        }

        session
            .commit_transaction()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        Ok(results)
    }

    async fn transact_write_items_impl(
        &self,
        ops: &[OwnedTransactWriteOp],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> Result<extenddb_storage::TransactWriteImages, StorageError> {
        use extenddb_core::types::CancellationReason;

        // Start a MongoDB multi-document transaction
        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let tx_options = self.write_transaction_options();

        // Outcome of one attempt at running the whole idempotency check
        // + op fan-out + commit. `Retry` means MongoDB aborted the txn
        // as a transient conflict; the caller should re-run from the top.
        enum AttemptOutcome {
            /// Carries the `(old, new)` image of each member.
            Committed(extenddb_storage::TransactWriteImages),
            CanceledReasons(Vec<CancellationReason>),
            /// Carries the error text of the conflict that ended the attempt.
            Retry(String),
        }

        // Rehydrate the `IdempotencyKey` per attempt from owned strings.
        // The input struct holds `&str`s, so it cannot be moved across
        // loop iterations. This keeps the retry loop lifetime-clean
        // without asking upstream to change the trait signature.
        let idem_owned = idempotency.map(|k| {
            (
                k.account_id.to_owned(),
                k.token.to_owned(),
                k.fingerprint.to_owned(),
            )
        });

        let contention_started = contention_clock_start();

        let mut last_cause = String::new();
        // The attempts the loop ran: every one, unless the deadline ended it.
        let mut attempts_run = CONTENTION_RETRY_ATTEMPTS;
        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            // A transaction that reaches the deadline stops retrying and
            // falls through to the give-up after the loop, which answers
            // `TransactionCanceledException` with a `TransactionConflict`
            // reason per item: the error the service answers for a
            // transaction that loses to contention. Only the single-item
            // writes answer the deadline with HTTP 503.
            if contention_deadline_passed(attempt, contention_started, self.contention_deadline) {
                attempts_run = attempt;
                break;
            }
            let idempotency = idem_owned.as_ref().map(|(a, t, f)| IdempotencyKey {
                account_id: a.as_str(),
                token: t.as_str(),
                fingerprint: f.as_str(),
            });
            // Capture every operation's cache generation before starting the
            // transaction. The first operation inside the transaction may
            // establish a snapshot that hides an intervening UpdateTable;
            // the guarded cache publication must compare against the
            // pre-transaction generation instead.
            let cache_generations: Vec<crate::GsiObservation> = ops
                .iter()
                .map(|op| self.gsi_cache_generation(op.table_id()))
                .collect();
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let outcome: Result<AttemptOutcome, StorageError> = async {
                // Check idempotency token, scoped to the caller's account
                // so that identical tokens from different accounts never
                // collide.
                if let Some(key) = idempotency {
                    let idem_coll = self.data_db.collection::<Document>("idempotency_tokens");
                    let existing = match idem_coll
                        .find_one(doc! { "account_id": key.account_id, "token": key.token })
                        .session(&mut session)
                        .await
                    {
                        Ok(v) => v,
                        Err(e) if is_transient_write_conflict(&e) => {
                            return Ok(AttemptOutcome::Retry(e.to_string()));
                        }
                        Err(e) => return Err(StorageError::Internal(e.to_string())),
                    };

                    // A document older than the 10-minute window is a token
                    // the TTL monitor, which runs about once a minute, has
                    // not removed yet. It reads as absent, and the write
                    // below replaces it.
                    let window_start = token_window_start();
                    let existing = existing.filter(|doc| token_is_live(doc, window_start));

                    if let Some(existing_doc) = existing {
                        let stored_fp = existing_doc.get_str("fingerprint").unwrap_or_default();
                        return Err(if stored_fp == key.fingerprint {
                            StorageError::IdempotentReplay {
                                created_at: token_created_at(&existing_doc),
                            }
                        } else {
                            StorageError::IdempotentMismatch
                        });
                    }

                    // Store the token, in place of a document older than the
                    // window. A unique index on (account_id, token)
                    // catches the case where a concurrent request under
                    // snapshot isolation didn't see our pre-check but raced
                    // us to the insert. On E11000, resolve the winner by
                    // re-reading outside the session — same replay/mismatch
                    // logic as the pre-check path.
                    let insert_res = idem_coll
                        .replace_one(
                            doc! {
                                "account_id": key.account_id,
                                "token": key.token,
                                "created_at": { "$lte": window_start },
                            },
                            doc! {
                                "account_id": key.account_id,
                                "token": key.token,
                                "fingerprint": key.fingerprint,
                                "created_at": mongodb::bson::DateTime::now(),
                            },
                        )
                        .upsert(true)
                        .session(&mut session)
                        .await;
                    if let Err(e) = insert_res {
                        if is_duplicate_key(&e) {
                            let winner = idem_coll
                                .find_one(doc! {
                                    "account_id": key.account_id,
                                    "token": key.token,
                                })
                                .await
                                .map_err(|e| StorageError::Internal(e.to_string()))?;
                            // Same 10-min age filter as the pre-check —
                            // don't let a barely-expired row masquerade
                            // as a live token. D-m4.
                            let winner = winner.filter(|d| token_is_live(d, token_window_start()));
                            // If the winner aged out between our insert
                            // and this follow-up read, the row will be
                            // TTL'd shortly and the request is not a
                            // real dup — retry so the next attempt
                            // inserts fresh.
                            if winner.is_none() {
                                return Ok(AttemptOutcome::Retry(
                                    "the idempotency token expired during the attempt".to_owned(),
                                ));
                            }
                            return Err(
                                match winner.as_ref().and_then(|d| d.get_str("fingerprint").ok()) {
                                    Some(fp) if fp == key.fingerprint => {
                                        StorageError::IdempotentReplay {
                                            created_at: winner.as_ref().and_then(token_created_at),
                                        }
                                    }
                                    _ => StorageError::IdempotentMismatch,
                                },
                            );
                        }
                        if is_transient_write_conflict(&e) {
                            return Ok(AttemptOutcome::Retry(e.to_string()));
                        }
                        return Err(StorageError::Internal(e.to_string()));
                    }
                }

                let mut reasons: Vec<CancellationReason> = Vec::with_capacity(ops.len());
                let mut images = Vec::with_capacity(ops.len());
                let mut any_failed = false;

                for (op, cache_generation) in ops.iter().zip(cache_generations.iter().copied()) {
                    match self
                        .execute_transact_write_op_in_session(op, cache_generation, &mut session)
                        .await
                    {
                        Ok(pair) => {
                            images.push(pair);
                            reasons.push(CancellationReason::none());
                        }
                        Err(TransactOpError::Cancel(r)) => {
                            any_failed = true;
                            reasons.push(r);
                        }
                        Err(TransactOpError::Transient(cause)) => {
                            return Ok(AttemptOutcome::Retry(cause));
                        }
                        Err(TransactOpError::Storage(e)) => return Err(e),
                    }
                }

                if any_failed {
                    return Ok(AttemptOutcome::CanceledReasons(reasons));
                }
                Ok(AttemptOutcome::Committed(images))
            }
            .await;

            match outcome {
                Ok(AttemptOutcome::Committed(images)) => {
                    match self.commit_write_transaction(&mut session, None).await? {
                        CommitOutcome::Committed => return Ok(images),
                        CommitOutcome::RerunBody(cause) => {
                            last_cause = crate::write_conflict::retrying(
                                "TransactWriteItems",
                                attempt,
                                cause,
                            );
                            backoff_sleep(attempt).await;
                            continue;
                        }
                    }
                }
                Ok(AttemptOutcome::CanceledReasons(reasons)) => {
                    let _ = session.abort_transaction().await;
                    // Key faults left the members as internal reasons; the
                    // shared resolver applies the service's cross-member
                    // precedence and decides between a cancellation and a
                    // top-level ValidationException.
                    return Err(match CancellationReason::resolve_key_faults(reasons) {
                        Ok(reasons) => StorageError::TransactionCanceled(reasons),
                        Err(message) => StorageError::Validation(message),
                    });
                }
                Ok(AttemptOutcome::Retry(cause)) => {
                    last_cause =
                        crate::write_conflict::retrying("TransactWriteItems", attempt, cause);
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                    continue;
                }
                Err(e) => {
                    let _ = session.abort_transaction().await;
                    return Err(e);
                }
            }
        }

        // Exhausted retries under sustained contention. Surface as a
        // canceled transaction with a synthetic per-op TransactionConflict
        // reason so wire consumers see the DDB-canonical error string
        // instead of a bare HTTP 500. The engine maps StorageError::
        // TransactionCanceled to TransactionCanceledException; the
        // reason codes are echoed back in the message.
        tracing::warn!(
            attempts = attempts_run,
            error = %last_cause,
            "TransactWriteItems: could not commit; answering TransactionCanceled"
        );
        let reasons = ops
            .iter()
            .map(|_| CancellationReason {
                code: "TransactionConflict".to_owned(),
                message: Some("Transaction is ongoing for the item".to_owned()),
                item: None,
            })
            .collect();
        Err(StorageError::TransactionCanceled(reasons))
    }

    async fn execute_transact_write_op_in_session(
        &self,
        op: &OwnedTransactWriteOp,
        cache_generation: crate::GsiObservation,
        session: &mut mongodb::ClientSession,
    ) -> Result<(Option<Item>, Option<Item>), TransactOpError> {
        use extenddb_core::types::CancellationReason;
        use extenddb_core::validation;

        match op {
            OwnedTransactWriteOp::Put {
                key_info,
                item,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => {
                validation::validate_item_keys(
                    item,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| {
                    TransactOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
                })?;

                // Secondary-index key faults, both ahead of the condition on a
                // Put member. They leave as internal reasons; the caller applies
                // the service's cross-member precedence and decides between a
                // cancellation and a top-level ValidationException.
                let idx_pairs = self
                    .fetch_index_key_schemas(key_info)
                    .await
                    .map_err(TransactOpError::Storage)?;
                if !idx_pairs.pairs.is_empty() {
                    let idx_refs: Vec<extenddb_core::validation::IndexKeyRef<'_>> = idx_pairs
                        .pairs
                        .iter()
                        .map(|(n, ks)| extenddb_core::validation::IndexKeyRef {
                            index_name: n.as_str(),
                            key_schema: ks.as_slice(),
                        })
                        .collect();
                    extenddb_core::validation::validate_index_key_types(
                        item,
                        &idx_refs,
                        &idx_pairs.attribute_definitions,
                    )
                    .map_err(|e| {
                        TransactOpError::Cancel(CancellationReason::key_type_mismatch(
                            e.to_string(),
                        ))
                    })?;
                    extenddb_core::validation::validate_index_key_not_empty(
                        item,
                        &idx_refs,
                        extenddb_core::validation::SecondaryIndexEmptyContext::Item,
                    )
                    .map_err(|e| {
                        TransactOpError::Cancel(CancellationReason::index_key_empty_abort(
                            e.to_string(),
                        ))
                    })?;
                }

                let coll_name = data_collection_name(&key_info.table_id);
                let coll = self.data_db.collection::<StoredDoc>(&coll_name);
                let key_filter =
                    pk_filter(item, &key_info.key_schema, &key_info.attribute_definitions)
                        .map_err(TransactOpError::Storage)?;

                // Always fetch the pre-image. Needed to (a) evaluate any
                // condition against it, (b) let sync_indexes_in_session delete
                // stale index entries when this write changes or removes a
                // GSI key attribute, and (c) supply OldImage to any attached
                // stream capture.
                let existing_doc = coll
                    .find_one(key_filter.clone())
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                let existing_item = if let Some(doc) = existing_doc.as_ref() {
                    Some(document_to_item(doc).map_err(TransactOpError::Storage)?)
                } else {
                    None
                };

                if let Some(cond) = condition {
                    let for_eval = existing_item.clone().unwrap_or_default();
                    let passed =
                        expression::evaluate_condition(cond, &for_eval, maps).map_err(|e| {
                            TransactOpError::Cancel(CancellationReason::validation_error(
                                e.to_string(),
                            ))
                        })?;
                    if !passed {
                        return Err(TransactOpError::Cancel(
                            CancellationReason::condition_check_failed_with_item(ccf_return_item(
                                *return_values_on_ccf,
                                existing_item.as_ref(),
                            )),
                        ));
                    }
                }

                let new_doc =
                    item_to_document(item, &key_info.key_schema, &key_info.attribute_definitions)
                        .map_err(TransactOpError::Storage)?;

                let opts = mongodb::options::ReplaceOptions::builder()
                    .upsert(true)
                    .build();
                coll.replace_one(key_filter, StoredDoc(new_doc))
                    .with_options(opts)
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                // Propagate to secondary indexes and the stream within the
                // same transaction session — otherwise a transactional write
                // to a streams-enabled or GSI-bearing table would commit
                // the base row while silently dropping its dependent side
                // effects.
                self.sync_indexes_in_session(
                    key_info,
                    existing_item.as_ref(),
                    Some(item),
                    cache_generation,
                    &mut *session,
                )
                .await
                .map_err(TransactOpError::from)?;
                if let Some(capture) = stream {
                    self.write_stream_inline_in_session(
                        key_info,
                        capture,
                        existing_item.as_ref(),
                        Some(item),
                        &mut *session,
                    )
                    .await
                    .map_err(TransactOpError::from)?;
                }

                Ok((existing_item, Some(item.clone())))
            }
            OwnedTransactWriteOp::Delete {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => {
                validation::validate_key_only(
                    key,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| {
                    TransactOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
                })?;

                let coll_name = data_collection_name(&key_info.table_id);
                let coll = self.data_db.collection::<StoredDoc>(&coll_name);
                let key_filter =
                    pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)
                        .map_err(TransactOpError::Storage)?;

                // Always fetch the pre-image. Needed for condition evaluation,
                // stale-index deletion in sync_indexes_in_session, and OldImage
                // capture for any attached stream.
                let existing_doc = coll
                    .find_one(key_filter.clone())
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                let existing_item = if let Some(doc) = existing_doc.as_ref() {
                    Some(document_to_item(doc).map_err(TransactOpError::Storage)?)
                } else {
                    None
                };

                if let Some(cond) = condition {
                    let for_eval = existing_item.clone().unwrap_or_default();
                    let passed =
                        expression::evaluate_condition(cond, &for_eval, maps).map_err(|e| {
                            TransactOpError::Cancel(CancellationReason::validation_error(
                                e.to_string(),
                            ))
                        })?;
                    if !passed {
                        return Err(TransactOpError::Cancel(
                            CancellationReason::condition_check_failed_with_item(ccf_return_item(
                                *return_values_on_ccf,
                                existing_item.as_ref(),
                            )),
                        ));
                    }
                }

                coll.delete_one(key_filter)
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                // Propagate to secondary indexes and the stream within the
                // same transaction session.
                self.sync_indexes_in_session(
                    key_info,
                    existing_item.as_ref(),
                    None,
                    cache_generation,
                    &mut *session,
                )
                .await
                .map_err(TransactOpError::from)?;
                if let Some(capture) = stream {
                    // DDB semantics: a delete on a non-existent key is a
                    // no-op, and no stream record is emitted. Guard on
                    // existing_item.is_some() to match.
                    if existing_item.is_some() {
                        self.write_stream_inline_in_session(
                            key_info,
                            capture,
                            existing_item.as_ref(),
                            None,
                            &mut *session,
                        )
                        .await
                        .map_err(TransactOpError::from)?;
                    }
                }

                Ok((existing_item, None))
            }
            OwnedTransactWriteOp::Update {
                key_info,
                key,
                actions,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => {
                validation::validate_key_only(
                    key,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| {
                    TransactOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
                })?;

                // An operand whose type the statement fixes (a placeholder,
                // list_append, arithmetic) is checked against the type of a
                // secondary-index key on the statement, ahead of the condition
                // and ahead of applying any action.
                let idx_pairs = self
                    .fetch_index_key_schemas(key_info)
                    .await
                    .map_err(TransactOpError::Storage)?;
                let idx_refs: Vec<extenddb_core::validation::IndexKeyRef<'_>> = idx_pairs
                    .pairs
                    .iter()
                    .map(|(n, ks)| extenddb_core::validation::IndexKeyRef {
                        index_name: n.as_str(),
                        key_schema: ks.as_slice(),
                    })
                    .collect();
                extenddb_core::validation::validate_index_key_literal_operands(
                    actions,
                    &idx_refs,
                    &idx_pairs.attribute_definitions,
                    maps,
                )
                .map_err(|e| {
                    TransactOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
                })?;

                let coll_name = data_collection_name(&key_info.table_id);
                let coll = self.data_db.collection::<StoredDoc>(&coll_name);
                let key_filter =
                    pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)
                        .map_err(TransactOpError::Storage)?;

                let existing_doc = coll
                    .find_one(key_filter.clone())
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                let existing_item = if let Some(doc) = existing_doc.as_ref() {
                    Some(document_to_item(doc).map_err(TransactOpError::Storage)?)
                } else {
                    None
                };
                let is_creating = existing_item.is_none();

                let mut item = existing_item.clone().unwrap_or_else(|| key.clone());

                if let Some(cond) = condition {
                    let empty = std::collections::BTreeMap::new();
                    let condition_item = if existing_item.is_some() {
                        &item
                    } else {
                        &empty
                    };
                    let passed = expression::evaluate_condition(cond, condition_item, maps)
                        .map_err(|e| {
                            TransactOpError::Cancel(CancellationReason::validation_error(
                                e.to_string(),
                            ))
                        })?;
                    if !passed {
                        return Err(TransactOpError::Cancel(
                            CancellationReason::condition_check_failed_with_item(ccf_return_item(
                                *return_values_on_ccf,
                                existing_item.as_ref(),
                            )),
                        ));
                    }
                }

                expression::apply_update_validated(
                    actions,
                    &mut item,
                    maps,
                    &key_info.vector_indexes,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| {
                    TransactOpError::Cancel(CancellationReason::validation_error(e.to_string()))
                })?;

                // Secondary-index keys on the written item: a value computed
                // from the existing item (an attribute reference, the fallback
                // of if_not_exists) of the wrong type, reported with the
                // service's computed-value wording, and a key left empty.
                if !idx_refs.is_empty() {
                    extenddb_core::validation::validate_index_key_types_after_update(
                        &item,
                        &idx_refs,
                        &idx_pairs.attribute_definitions,
                    )
                    .map_err(|e| {
                        TransactOpError::Cancel(CancellationReason::key_type_mismatch(
                            e.to_string(),
                        ))
                    })?;
                    extenddb_core::validation::validate_index_key_not_empty(
                        &item,
                        &idx_refs,
                        extenddb_core::validation::SecondaryIndexEmptyContext::UpdateExpression,
                    )
                    .map_err(|e| {
                        TransactOpError::Cancel(CancellationReason::index_key_empty_abort(
                            e.to_string(),
                        ))
                    })?;
                }

                // REMOVE and DELETE on a key that holds no document change
                // nothing: the service writes no item and emits no stream
                // record (issue #510). The actions ran above so that their
                // validation errors surface the same way as on an existing
                // document, and the condition was evaluated above, so a
                // failing condition still cancels the transaction.
                if is_creating && expression::removes_only(actions) {
                    return Ok((None, None));
                }

                let new_doc =
                    item_to_document(&item, &key_info.key_schema, &key_info.attribute_definitions)
                        .map_err(TransactOpError::Storage)?;

                let opts = mongodb::options::ReplaceOptions::builder()
                    .upsert(true)
                    .build();
                coll.replace_one(key_filter, StoredDoc(new_doc))
                    .with_options(opts)
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                // Propagate to secondary indexes and the stream within the
                // same transaction session. When the update creates the
                // item (previously did not exist), pass None as the old
                // image so the stream layer produces an INSERT record, not
                // a MODIFY with a synthesized key-only OldImage.
                self.sync_indexes_in_session(
                    key_info,
                    existing_item.as_ref(),
                    Some(&item),
                    cache_generation,
                    &mut *session,
                )
                .await
                .map_err(TransactOpError::from)?;
                if let Some(capture) = stream {
                    let old_for_stream = if is_creating {
                        None
                    } else {
                        existing_item.as_ref()
                    };
                    self.write_stream_inline_in_session(
                        key_info,
                        capture,
                        old_for_stream,
                        Some(&item),
                        &mut *session,
                    )
                    .await
                    .map_err(TransactOpError::from)?;
                }

                Ok((existing_item, Some(item)))
            }
            OwnedTransactWriteOp::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
            } => {
                validation::validate_key_only(
                    key,
                    &key_info.key_schema,
                    &key_info.attribute_definitions,
                )
                .map_err(|e| {
                    TransactOpError::Cancel(CancellationReason::key_type_mismatch(e.to_string()))
                })?;

                let coll_name = data_collection_name(&key_info.table_id);
                let coll = self.data_db.collection::<StoredDoc>(&coll_name);
                let key_filter =
                    pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)
                        .map_err(TransactOpError::Storage)?;

                let existing_doc = coll
                    .find_one(key_filter)
                    .session(&mut *session)
                    .await
                    .map_err(TransactOpError::from)?;

                let existing_item = if let Some(doc) = existing_doc.as_ref() {
                    Some(document_to_item(doc).map_err(TransactOpError::Storage)?)
                } else {
                    None
                };

                let for_eval = existing_item.clone().unwrap_or_default();
                let passed =
                    expression::evaluate_condition(condition, &for_eval, maps).map_err(|e| {
                        TransactOpError::Cancel(CancellationReason::validation_error(e.to_string()))
                    })?;
                if !passed {
                    return Err(TransactOpError::Cancel(
                        CancellationReason::condition_check_failed_with_item(ccf_return_item(
                            *return_values_on_ccf,
                            existing_item.as_ref(),
                        )),
                    ));
                }

                Ok((None, None))
            }
        }
    }

    // ── Pushdown fast path (A5) ──────────────────────────────────────
    //
    // Callers must pre-check the guard conditions:
    //   - condition is Some(cond)
    //   - stream.is_none()
    //   - gsi_cache_get_fresh(table_id) == Some(false)
    //   - is_pushable(cond, maps) == Pushable::Yes
    //
    // Under those guards, the write's atomicity is provided by MongoDB's
    // single-document find_one_and_* operators: no session, no stream
    // record, and no index maintenance unless the catalog check after the
    // write finds an index another instance added, in which case it repairs
    // the item's entries in a transaction of its own (`index_recheck`).
    // The compiled filter merges with the
    // key filter so the operator matches only when both apply. On null
    // return, we follow up with a `find_one` against the key alone to
    // distinguish "key doesn't exist" from "condition failed".

    async fn delete_item_pushdown(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: &Expr,
        maps: &ExpressionMaps,
    ) -> Result<Option<Item>, StorageError> {
        let coll_name = data_collection_name(&key_info.table_id);
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let key_filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;
        let cond_filter = condition_to_filter(condition, maps)?;

        // Merge key filter and condition filter under an $and so the
        // delete only fires when both match.
        let merged = doc! { "$and": [key_filter.clone(), cond_filter] };

        let old_doc = coll
            .find_one_and_delete(merged)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        if let Some(doc) = old_doc {
            let old_item = document_to_item(&doc)?;
            self.recheck_indexes_after_write(key_info, key, PriorImage::Known(Some(&old_item)))
                .await;
            return Ok(if return_old { Some(old_item) } else { None });
        }

        // Null return: either the key doesn't exist or the condition
        // failed. Disambiguate with a follow-up find_one on the key.
        let existing = coll
            .find_one(key_filter)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        match existing {
            Some(doc) => {
                let existing_item = document_to_item(&doc)?;
                Err(StorageError::ConditionFailed(Some(existing_item)))
            }
            None => {
                // Key genuinely doesn't exist. Evaluate the condition
                // against an empty item to match DDB semantics — some
                // conditions (attribute_not_exists) evaluate to true
                // even when the item is missing, in which case the
                // delete is a no-op success rather than a condition
                // failure.
                let empty = std::collections::BTreeMap::new();
                let passed = expression::evaluate_condition(condition, &empty, maps)
                    .map_err(|e| StorageError::Validation(e.to_string()))?;
                if passed {
                    Ok(None)
                } else {
                    Err(StorageError::ConditionFailed(None))
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn update_item_pushdown(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: &Expr,
        maps: &ExpressionMaps,
    ) -> Result<(Option<Item>, Option<Item>), StorageError> {
        let coll_name = data_collection_name(&key_info.table_id);
        let coll = self.data_db.collection::<StoredDoc>(&coll_name);

        let key_filter = pk_filter(key, &key_info.key_schema, &key_info.attribute_definitions)?;
        let cond_filter = condition_to_filter(condition, maps)?;
        let merged = doc! { "$and": [key_filter.clone(), cond_filter] };

        // Load the item first so we can apply the update in Rust and
        // then replace it. This is a two-round-trip pushdown rather than
        // a single-RT one because DDB update expressions have richer
        // semantics than MongoDB's atomic update operators can express
        // in general (e.g. list_append, if_not_exists, arithmetic on
        // decimal strings). The win over the session-scoped fallback is
        // that we skip the session start/commit round trips.
        let existing_doc = coll
            .find_one(merged.clone())
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let Some(existing) = existing_doc else {
            // No document matched the key+condition filter. Disambiguate.
            let by_key = coll
                .find_one(key_filter.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            return match by_key {
                Some(doc) => {
                    let existing_item = document_to_item(&doc)?;
                    // The first read misses an item that another writer
                    // created between the two reads. Answer
                    // ConditionalCheckFailed only when the condition fails
                    // on the item found here; otherwise the session-scoped
                    // path applies the update to that item. When the
                    // pushdown filter rejects an item that the condition
                    // evaluator accepts, the session-scoped path decides.
                    let passed = expression::evaluate_condition(condition, &existing_item, maps)
                        .map_err(|e| StorageError::Validation(e.to_string()))?;
                    if passed {
                        return Err(StorageError::Internal(
                            "pushdown update raced by concurrent writer; retry via session-scoped path"
                                .to_owned(),
                        ));
                    }
                    Err(StorageError::ConditionFailed(Some(existing_item)))
                }
                None => {
                    // Key didn't exist. Evaluate condition against
                    // empty item (for attribute_not_exists-style
                    // guards that permit upsert).
                    let empty = std::collections::BTreeMap::new();
                    let passed = expression::evaluate_condition(condition, &empty, maps)
                        .map_err(|e| StorageError::Validation(e.to_string()))?;
                    if !passed {
                        return Err(StorageError::ConditionFailed(None));
                    }
                    // Condition allows the upsert. Build the new item
                    // from `key` + apply update actions.
                    let mut new_item = key.clone();
                    expression::apply_update_validated(
                        actions,
                        &mut new_item,
                        maps,
                        &key_info.vector_indexes,
                        &key_info.attribute_definitions,
                    )
                    .map_err(|e| StorageError::Validation(e.to_string()))?;
                    // REMOVE and DELETE on a missing key write nothing
                    // (issue #478); the actions ran above for their
                    // validation errors only.
                    if expression::removes_only(actions) {
                        return Ok((None, None));
                    }
                    let new_doc = item_to_document(
                        &new_item,
                        &key_info.key_schema,
                        &key_info.attribute_definitions,
                    )?;
                    // Insert rather than upsert: another writer may have
                    // created the item since the reads above, and an upsert
                    // would replace that item. A duplicate key means it did,
                    // so the session-scoped path reads the item and
                    // evaluates the condition against it.
                    if let Err(e) = coll.insert_one(StoredDoc(new_doc)).await {
                        if is_duplicate_key(&e) {
                            return Err(StorageError::Internal(
                                "pushdown update raced by concurrent writer; retry via session-scoped path"
                                    .to_owned(),
                            ));
                        }
                        return Err(StorageError::Internal(e.to_string()));
                    }
                    self.recheck_indexes_after_write(key_info, key, PriorImage::Known(None))
                        .await;
                    Ok((None, if return_new { Some(new_item) } else { None }))
                }
            };
        };

        let existing_item = document_to_item(&existing)?;
        let mut new_item = existing_item.clone();
        expression::apply_update_validated(
            actions,
            &mut new_item,
            maps,
            &key_info.vector_indexes,
            &key_info.attribute_definitions,
        )
        .map_err(|e| StorageError::Validation(e.to_string()))?;

        let new_doc = item_to_document(
            &new_item,
            &key_info.key_schema,
            &key_info.attribute_definitions,
        )?;

        // Bump the OCC version. The session-scoped path uses a versioned
        // filter to catch concurrent modifications; the pushdown path
        // does the same by merging the current version into the replace
        // filter. If a concurrent writer bumps _v between our find_one
        // and our replace_one, the replace matches nothing and we fall
        // back to a retry.
        let current_version = existing.get_i64("_v").unwrap_or(0);
        let mut new_doc_versioned = new_doc;
        new_doc_versioned.insert("_v", current_version + 1);

        let mut versioned_filter = key_filter.clone();
        if current_version == 0 {
            versioned_filter.insert("_v", doc! { "$not": { "$gt": 0_i64 } });
        } else {
            versioned_filter.insert("_v", current_version);
        }

        let result = coll
            .replace_one(versioned_filter, StoredDoc(new_doc_versioned))
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        if result.matched_count == 0 {
            // Concurrent update raced us. Fall back to the session-scoped
            // path which has a retry loop. This is rare — return an
            // Internal error the trait implementer can catch and retry.
            return Err(StorageError::Internal(
                "pushdown update raced by concurrent writer; retry via session-scoped path"
                    .to_owned(),
            ));
        }

        self.recheck_indexes_after_write(key_info, key, PriorImage::Known(Some(&existing_item)))
            .await;
        let old_out = if return_old {
            Some(existing_item)
        } else {
            None
        };
        let new_out = if return_new { Some(new_item) } else { None };
        Ok((old_out, new_out))
    }

    // ── GSI Backfill ──────────────────────────────────────────────
    //
    // Called by the gsi_backfill_worker in ttl_worker.rs. Reads one
    // batch of base-table items past the given cursor and upserts
    // matching index rows. Returns the new cursor and whether more
    // items remain to scan. The worker persists the cursor between
    // batches so a mid-backfill server restart resumes from where it
    // left off — see the CREATING → ACTIVE state machine in
    // update_table_impl / spawn_workers.

    pub(crate) async fn backfill_gsi_batch(
        &self,
        context: &GsiBackfillContext<'_>,
        cursor: Option<&bson::Bson>,
        batch_size: i64,
    ) -> Result<GsiBackfillProgress, StorageError> {
        let internal_error = |e: mongodb::error::Error| StorageError::Internal(e.to_string());
        let base_coll_name = data_collection_name(&context.key_info.table_id);
        let base_coll = self.data_db.collection::<Document>(&base_coll_name);
        let idx_coll_name = data_collection_name(context.index_id);
        let idx_coll = self.data_db.collection::<Document>(&idx_coll_name);

        let mut filter = Document::new();
        if let Some(c) = cursor {
            filter.insert("_id", doc! { "$gt": c.clone() });
        }

        let opts = mongodb::options::FindOptions::builder()
            .sort(doc! { "_id": 1 })
            .limit(batch_size)
            // The batch is read outside the per-item write transactions, but
            // must not include a document that can later be rolled back after
            // its index write is majority-committed during a primary stepdown.
            .read_concern(mongodb::options::ReadConcern::majority())
            .build();

        // The read is intentionally outside the write transactions. The
        // cursor batch is only a bounded work list; each live item gets its
        // own short transaction below, so a backfill cannot hold write locks
        // across hundreds of base documents.
        let mut base_cursor = self
            .data_db
            .collection::<bson::RawDocumentBuf>(&base_coll_name)
            .find(filter)
            .with_options(opts)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // The batch is held encoded, and each document is decoded only while
        // it is converted, so what the batch holds is its encoded size. A
        // restore batch also ends at `restore_backfill::BATCH_BYTES` of it.
        let restore = context.mode == GsiBackfillMode::Restore;
        let (mut docs, mut bytes, mut cut_short) = (Vec::new(), 0usize, false);
        while base_cursor.advance().await.map_err(internal_error)? {
            bytes += base_cursor.current().as_bytes().len();
            docs.push(base_cursor.current().to_raw_document_buf());
            restore_backfill::pace(restore, docs.len()).await;
            if restore && bytes >= restore_backfill::BATCH_BYTES {
                cut_short = true;
                break;
            }
        }

        let scanned = docs.len();
        let last_id = docs
            .last()
            .and_then(|d| d.get("_id").ok().flatten())
            .and_then(|id| bson::Bson::try_from(id.to_raw_bson()).ok());

        restore_backfill::test_hold(context.index_id, restore_backfill::HoldPoint::Read).await;

        // The test gate is outside any transaction. It lets an API test commit
        // a DeleteItem after this batch has been read but before the per-item
        // claim transaction begins, without consuming transaction lifetime.
        if context.mode == GsiBackfillMode::Live {
            self.wait_for_gsi_backfill_test_gate(&context.key_info.table_name)
                .await?;
        }

        let mut skipped_items = 0usize;
        let mut restore_rows = restore_backfill::RestoreRows::new(self, context.index_id);
        for (n, raw) in docs.iter().enumerate() {
            restore_backfill::pace(restore, n).await;
            // A stored document that does not decode fails the batch, as a
            // read of it fails; one that decodes but is not an item is
            // skipped below.
            let doc = raw
                .to_document()
                .map_err(|e| StorageError::Internal(format!("GSI backfill: base document: {e}")))?;
            let item = match document_to_item(&doc) {
                Ok(item) => item,
                Err(error) => {
                    skipped_items += 1;
                    tracing::debug!(
                        index_id = %context.index_id,
                        error = %error,
                        "GSI backfill: skipping malformed source item"
                    );
                    continue;
                }
            };
            if !item_has_index_keys(&item, context.idx_key_schema) {
                continue;
            }

            let index_refs = [extenddb_core::validation::IndexKeyRef {
                index_name: context.index_id,
                key_schema: context.idx_key_schema,
            }];
            if let Err(error) = extenddb_core::validation::validate_index_keys(
                &item,
                &index_refs,
                &context.key_info.attribute_definitions,
            ) {
                skipped_items += 1;
                tracing::debug!(
                    index_id = %context.index_id,
                    error = %error,
                    "GSI backfill: skipping source item with invalid index keys"
                );
                continue;
            }

            // A restore's rows are written in bulk (`restore_backfill`); a
            // live backfill writes each in its own claim transaction.
            let written = if context.mode == GsiBackfillMode::Restore {
                match restore_backfill::restore_index_row(context, &item) {
                    Ok(row) => restore_rows.push(row),
                    Err(error) => Err(error),
                }
            } else {
                self.backfill_gsi_item(&base_coll, &idx_coll, context, &doc, &item)
                    .await
            };
            match written {
                Ok(()) => {}
                Err(StorageError::Validation(error)) => {
                    skipped_items += 1;
                    tracing::debug!(
                        index_id = %context.index_id,
                        error = %error,
                        "GSI backfill: skipping source item that cannot be indexed"
                    );
                }
                Err(error) => return Err(error),
            }
        }

        restore_rows.flush().await?;

        if skipped_items > 0 {
            tracing::warn!(
                index_id = %context.index_id,
                skipped_items,
                "GSI backfill: skipped malformed or non-conforming source items"
            );
        }

        let progress = GsiBackfillProgress {
            scanned,
            last_id,
            done: !cut_short && (scanned as i64) < batch_size,
        };

        // `done` means the base collection has been read to its end: the
        // read returned fewer documents than the batch size and was not cut
        // at the restore byte bound. Upstream flips the index to ACTIVE then.
        Ok(progress)
    }

    /// Backfill one item of a live backfill: claim the exact base snapshot
    /// and write its index row in one short transaction. A restore backfill
    /// writes its batch in bulk instead (`restore_backfill`).
    async fn backfill_gsi_item<W: GsiIndexWriter>(
        &self,
        base_coll: &mongodb::Collection<Document>,
        idx_coll: &W,
        context: &GsiBackfillContext<'_>,
        doc: &Document,
        item: &Item,
    ) -> Result<(), StorageError> {
        let base_id = doc
            .get("_id")
            .cloned()
            .ok_or_else(|| StorageError::Internal("base document missing _id".to_owned()))?;
        let item_data = doc
            .get("item_data")
            .cloned()
            .ok_or_else(|| StorageError::Internal("base document missing item_data".to_owned()))?;

        let projected = project_item(
            item,
            context.idx_key_schema,
            &context.key_info.key_schema,
            context.projection,
        );
        let idx_doc = index_document(
            &projected,
            context.idx_key_schema,
            &context.key_info.key_schema,
            &context.key_info.attribute_definitions,
        )?;
        let index_filter = index_entry_filter(
            &projected,
            context.idx_key_schema,
            &context.key_info.key_schema,
            &context.key_info.attribute_definitions,
        )?;
        let replace_opts = mongodb::options::ReplaceOptions::builder()
            .upsert(true)
            .build();

        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let tx_options = mongodb::options::TransactionOptions::builder()
            .read_concern(mongodb::options::ReadConcern::snapshot())
            .write_concern(
                mongodb::options::WriteConcern::builder()
                    .w(mongodb::options::Acknowledgment::Majority)
                    .build(),
            )
            .build();

        // No contention deadline here. This loop runs inside the background
        // GSI backfill job in `ttl_worker.rs`, not inside a request: no
        // caller is waiting for a reply, and giving up on the clock would
        // leave the index CREATING with its cursor where it stopped.
        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let guard_token = uuid::Uuid::new_v4().to_string();
            let attempt_result: Result<bool, TxErr> = async {
                let guard_result = base_coll
                    .update_one(
                        doc! { "_id": &base_id, "item_data": item_data.clone() },
                        doc! { "$set": { "_backfill_guard": &guard_token } },
                    )
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                if guard_result.matched_count == 0 {
                    return Ok(false);
                }

                idx_coll
                    .replace_in_session(
                        index_filter.clone(),
                        idx_doc.clone(),
                        replace_opts.clone(),
                        &mut session,
                    )
                    .await
                    .map_err(TxErr::from)?;

                let cleanup = base_coll
                    .update_one(
                        doc! { "_id": &base_id, "_backfill_guard": &guard_token },
                        doc! { "$unset": { "_backfill_guard": "" } },
                    )
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                if cleanup.matched_count != 1 {
                    return Err(TxErr::Fatal(StorageError::Internal(
                        "GSI backfill guard cleanup matched no base document".to_owned(),
                    )));
                }

                Ok(true)
            }
            .await;

            match attempt_result {
                Ok(true) => match self.commit_write_transaction(&mut session, None).await? {
                    CommitOutcome::Committed => return Ok(()),
                    CommitOutcome::RerunBody(_) => backoff_sleep(attempt).await,
                },
                Ok(false) => {
                    let _ = session.abort_transaction().await;
                    return Ok(());
                }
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

        Err(StorageError::TransactionConflict(
            "GSI backfill: too many concurrent write conflicts, giving up".to_owned(),
        ))
    }

    /// Pause once when the test gate is armed, after a backfill batch has been
    /// read but before it claims or writes any base/index rows. The gate is
    /// controlled through the authenticated management settings API and is
    /// inert unless a test explicitly sets it to `armed`.
    pub(crate) async fn wait_for_gsi_backfill_test_gate(
        &self,
        table_name: &str,
    ) -> Result<(), StorageError> {
        #[cfg(not(feature = "test-hooks"))]
        {
            let _ = table_name;
            Ok(())
        }

        #[cfg(feature = "test-hooks")]
        {
            use std::time::{Duration, Instant};

            let settings = self.catalog_db.collection::<Document>("settings");
            let key = format!(
                "{}:{table_name}",
                extenddb_core::settings_keys::GSI_BACKFILL_TEST_GATE
            );
            let armed = settings
                .find_one(doc! { "_id": &key, "value": "armed" })
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            if armed.is_none() {
                return Ok(());
            }

            let claimed = settings
                .update_one(
                    doc! { "_id": &key, "value": "armed" },
                    doc! { "$set": { "value": "paused" } },
                )
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            if claimed.matched_count == 0 {
                return Ok(());
            }

            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let state = settings
                    .find_one(doc! { "_id": &key })
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?
                    .and_then(|d| d.get_str("value").ok().map(str::to_owned));
                if state.as_deref() == Some("release") {
                    settings
                        .update_one(
                            doc! { "_id": key, "value": "release" },
                            doc! { "$set": { "value": "idle" } },
                        )
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    let _ = settings
                        .update_one(
                            doc! { "_id": &key, "value": "paused" },
                            doc! { "$set": { "value": "idle" } },
                        )
                        .await;
                    return Err(StorageError::Internal(
                        "timed out waiting for GSI backfill test gate release".to_owned(),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    /// Commit a write transaction, retrying the commit itself when its
    /// outcome is unknown.
    ///
    /// `Committed` means the commit applied; `RerunBody` means the
    /// transaction aborted without committing and the caller's loop may
    /// re-run its body. On UnknownTransactionCommitResult this loop
    /// retries `commitTransaction`, which is idempotent, and never the
    /// body. The driver already retries the commit once internally; this
    /// bounded loop sits on top. If the retries are exhausted while the
    /// outcome is still unknown, the returned error says so: the
    /// transaction was not re-run, so the write applied at most once.
    ///
    /// `gate_table` names the table for the unknown-commit test gate and
    /// is only passed by UpdateItem, the operation the gate is specified
    /// for. It is ignored in builds without the `test-hooks` feature.
    pub(crate) async fn commit_write_transaction(
        &self,
        session: &mut mongodb::ClientSession,
        gate_table: Option<&str>,
    ) -> Result<CommitOutcome, StorageError> {
        #[cfg(not(feature = "test-hooks"))]
        let _ = gate_table;
        for attempt in 0..TRANSIENT_RETRY_ATTEMPTS {
            let commit_res = session.commit_transaction().await;
            #[cfg(feature = "test-hooks")]
            let commit_res = self
                .inject_unknown_commit_result(commit_res, gate_table)
                .await;
            match commit_res {
                Ok(()) => return Ok(CommitOutcome::Committed),
                Err(e) => match classify_commit_error(&e) {
                    CommitErrorClass::RetryCommit => backoff_sleep(attempt).await,
                    CommitErrorClass::RerunBody => {
                        return Ok(CommitOutcome::RerunBody(e.to_string()));
                    }
                    CommitErrorClass::Fatal => {
                        return Err(StorageError::Internal(e.to_string()));
                    }
                },
            }
        }
        Err(StorageError::Internal(
            "commitTransaction outcome is unknown after retries; the transaction was not re-run"
                .to_owned(),
        ))
    }

    /// Consume the unknown-commit test gate for `table_name` if it is armed.
    ///
    /// Returns true at most once per arming: the claim is an atomic
    /// armed-to-idle update, so concurrent commits cannot both win. The gate
    /// is controlled through the authenticated management settings API and is
    /// inert unless a test explicitly sets it to `armed`.
    #[cfg(feature = "test-hooks")]
    async fn take_unknown_commit_test_gate(&self, table_name: &str) -> bool {
        let settings = self.catalog_db.collection::<Document>("settings");
        let key = format!(
            "{}:{table_name}",
            extenddb_core::settings_keys::UNKNOWN_COMMIT_TEST_GATE
        );
        let armed = settings
            .find_one(doc! { "_id": &key, "value": "armed" })
            .await
            .ok()
            .flatten();
        if armed.is_none() {
            return false;
        }
        settings
            .update_one(
                doc! { "_id": &key, "value": "armed" },
                doc! { "$set": { "value": "idle" } },
            )
            .await
            .map(|r| r.modified_count == 1)
            .unwrap_or(false)
    }

    /// Test hook: after a successful commit, report the outcome as unknown.
    ///
    /// When the unknown-commit gate is armed for `gate_table`, a successful
    /// `commitTransaction` is replaced by a synthetic error carrying the
    /// UnknownTransactionCommitResult label, the shape the driver produces
    /// when the commit was sent but its reply was lost. The commit itself has
    /// applied, so whatever the caller does next must not apply the
    /// transaction body again.
    #[cfg(feature = "test-hooks")]
    async fn inject_unknown_commit_result(
        &self,
        commit_res: mongodb::error::Result<()>,
        gate_table: Option<&str>,
    ) -> mongodb::error::Result<()> {
        let Some(table_name) = gate_table else {
            return commit_res;
        };
        match commit_res {
            Ok(()) => {
                if self.take_unknown_commit_test_gate(table_name).await {
                    Err(synthetic_error_with_labels(
                        "test hook: commit applied but its outcome was reported unknown",
                        &[mongodb::error::UNKNOWN_TRANSACTION_COMMIT_RESULT],
                    ))
                } else {
                    Ok(())
                }
            }
            err => err,
        }
    }
}

/// Progress from one `backfill_gsi_batch` invocation.
pub(crate) struct GsiBackfillProgress {
    /// Number of base-collection documents read in this batch (before
    /// filtering out those missing index-key attributes).
    pub scanned: usize,
    /// The `_id` of the last document scanned; the next batch resumes
    /// with `_id > last_id`. `None` when the batch was empty.
    pub last_id: Option<bson::Bson>,
    /// Whether the base collection has been fully scanned.
    pub done: bool,
}

// ── Contention / retry helpers ──────────────────────────────────────────

/// Maximum number of attempts of the backup and restore transactions, the
/// in-place retry of `commitTransaction`, and the create-race give-up of an
/// unconditional `PutItem` and of `UpdateItem`'s native upsert. The create
/// race was measured with this backoff: a put blocked by a document that
/// another writer removes 100 ms later commits well inside 50 attempts. With a
/// cap of 5 the storage tests fail.
pub(crate) const TRANSIENT_RETRY_ATTEMPTS: u32 = 50;

/// Maximum number of times a contention retry loop re-runs a transaction that
/// `MongoDB` aborted as a transient conflict.
///
/// `MongoDB` aborts the loser of a same-document conflict at once instead of
/// queueing it, so a hot key is settled by retries with backoff: of N
/// writers on one key, one commits per round and the rest start over. The
/// backoff is random, so a writer can lose many rounds in a row, and the
/// chance of losing every attempt falls off exponentially with the budget.
/// Measured with 32 clients putting one key of a table with a GSI (2,016
/// puts per run, `MongoDB` 7.0 on one 16-core host): 50 attempts left 15 to
/// 25 percent of the puts without a commit; 400 left none in four runs at a
/// load average of 15 and one put in 2,016 at a load average of 30, and 20
/// of 1,984 with 64 clients. `backoff_sleep` draws each sleep uniformly from
/// 0 to 12.8 ms once the base is capped, so 1,000 attempts sleep about 6.4 s
/// in total on average and 12.8 s at worst, plus the attempts' own round
/// trips, before the write gives up. Against a transaction another session
/// holds open, where an attempt waits out `MongoDB`'s lock timeout, a put that
/// loses all 1,000 attempts returned in 9.5 to 12.7 s over six runs on a
/// shared host, under the SDKs' request timeouts.
///
/// This budget sizes the contention retry loops only: the put, delete,
/// update, transact and GSI backfill loops and the transaction of the key
/// repair pass, which re-run their transaction body after a conflict. The
/// other retry loops read [`TRANSIENT_RETRY_ATTEMPTS`], because the
/// measurements that set this one say nothing about them.
const CONTENTION_RETRY_ATTEMPTS: u32 = 1000;

/// Wall-clock deadline for the contention retry loop of one request.
///
/// The attempt budget bounds the number of attempts, not the time a caller
/// waits: under many writers on one key the attempts queue behind each other,
/// and the budget alone let a request outlive every SDK's default read
/// timeout. The deadline is read before an attempt starts, so a request
/// answers within the deadline plus the attempt already running. That attempt
/// has no bound of its own: it waits for a connection from the pool
/// (`pool_size`, 50 by default) and for the commit's own retries, which can
/// take a couple of seconds.
///
/// 10 s sits above the time a put spends losing all 1,000 attempts against a
/// document another transaction holds and below botocore's 60 s default read
/// timeout, so a caller gets an answer to retry rather than a socket timeout.
/// Which bound a write reaches first depends on the host's load. The caller
/// gets the same error class on either bound: HTTP 503 for the single-item
/// writes (see `write_conflict::retry_budget_exhausted` and
/// `write_conflict::contention_deadline_exhausted`) and
/// `TransactionCanceledException` for `TransactWriteItems`.
///
/// It governs the put, delete, update and transact loops. A loop measures the
/// deadline from the start of its request (see `contention_clock_start`): the
/// write requests of one `BatchWriteItem` share one deadline, and the handler
/// returns a request that reaches it in `UnprocessedItems` when another
/// request of the batch applied, and answers 503 when none did. The
/// statements of one `BatchExecuteStatement` share one deadline too. The TTL
/// worker's conditional delete runs the delete loop outside any request, so an
/// expired item that stays contended holds the sweep until the deadline or the
/// attempt budget ends that loop, where 50 attempts ended it before the budget
/// was raised; the worker then logs the failure and moves to the next item.
/// The GSI backfill loop shares the attempt budget and takes no deadline: it
/// runs in the background worker in `ttl_worker.rs`, where no caller is
/// waiting for a reply and giving up leaves the index CREATING.
///
/// The longer retry costs CPU on the `MongoDB` server: the losers of a hot key
/// retry with a backoff capped at 12.8 ms for up to the deadline, so the
/// server stays busy committing and aborting transactions on that key for as
/// long as the contention lasts. The measurements behind the value (how long
/// the 1,000 attempts take, the 256-writer runs with and without the deadline,
/// and the CPU cost) are in the write conflict handling section of
/// `docs/rfcs/0000-mongodb-backend.md`.
///
/// The engine carries the deadline in
/// [`MongoEngine::contention_deadline`](crate::MongoEngine) so that a test can
/// set it: a deadline shorter than the attempt budget's run time reaches the
/// deadline first, a longer one reaches the attempt budget first, and neither
/// test has to race 1,000 attempts against a wall clock. Every production
/// construction uses this value.
pub(crate) const CONTENTION_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// Return type of `try_build_native_update`. Distinguishes an
/// operator-document update (`{$set, $unset, $inc}`) from an
/// aggregation-pipeline update (needed for numeric ADD, which
/// converts a string-stored `.N` value to Decimal128, applies the
/// delta, and converts back).
///
/// `Pipeline` carries an optional `type_guard` filter: for numeric
/// ADD the target attribute must be absent or hold a number within
/// the native digit limits (`NativeAddDelta::stored`), so a string is
/// not clobbered with a number and the sum stays exact. When the
/// guard rejects the match, `find_one_and_update` returns `None`, and
/// the caller falls back to the slow (session-scoped) path, which
/// reads the pre-image and either applies the update with the update
/// evaluator or surfaces a `ValidationException`.
enum NativeUpdate {
    Doc(Document),
    Pipeline {
        type_guard: Option<Document>,
        pipeline: Vec<Document>,
    },
}

/// Error signal used inside per-attempt transaction bodies. Lets the
/// body use `?` for control flow while distinguishing "retry this
/// whole transaction" from "return this error to the caller."
pub(crate) enum TxErr {
    /// MongoDB aborted the transaction as a transient conflict. Carries the
    /// driver's error text, which the exhaustion message reports.
    Transient(String),
    Fatal(StorageError),
}

impl From<mongodb::error::Error> for TxErr {
    fn from(e: mongodb::error::Error) -> Self {
        if is_transient_write_conflict(&e) {
            TxErr::Transient(e.to_string())
        } else {
            TxErr::Fatal(StorageError::Internal(e.to_string()))
        }
    }
}

impl From<StorageError> for TxErr {
    /// A `Transient` error from a helper that ran inside the transaction
    /// (`write_conflict::transaction_error`) re-runs the body like a
    /// conflict on the data collection; everything else ends the operation.
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::Transient(cause) => TxErr::Transient(cause),
            e => TxErr::Fatal(e),
        }
    }
}

/// Detect the family of errors MongoDB uses to signal "your write lost
/// to another concurrent writer under snapshot isolation; retry."
///
/// The transient-transaction label is set on any error that a
/// `withTransaction` client would automatically retry. In addition to
/// abstract labels the raw `WriteConflict` (code 112) still shows up
/// when a same-document collision surfaces on the write itself rather
/// than at commit — check that too. RFC-0003 §4.1 / §4.3.
///
/// This is the body-level classifier: it answers "may the whole
/// transaction body be re-run?" and therefore must never match the
/// UnknownTransactionCommitResult label, under which the commit may
/// already have applied. Commit errors are classified by
/// `classify_commit_error` instead.
pub(crate) fn is_transient_write_conflict(e: &mongodb::error::Error) -> bool {
    if e.contains_label(mongodb::error::TRANSIENT_TRANSACTION_ERROR) {
        return true;
    }
    matches!(*e.kind, mongodb::error::ErrorKind::Command(ref c) if c.code == 112)
        || matches!(
            *e.kind,
            mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(
                mongodb::error::WriteError { code: 112, .. }
            ))
        )
}

/// How a failed `commitTransaction` must be handled.
///
/// MongoDB's contract for transaction commit errors:
/// UnknownTransactionCommitResult means the commit may already have
/// applied, and the only safe action is to retry commitTransaction
/// itself, which is idempotent. TransientTransactionError means nothing
/// committed and the whole transaction body may be re-run. Re-running
/// the body after an applied commit applies a non-idempotent write such
/// as ADD a second time while the client sees a single success.
enum CommitErrorClass {
    /// Retry `commitTransaction` itself. Never re-run the body.
    RetryCommit,
    /// Nothing committed. The transaction body may be re-run.
    RerunBody,
    /// Neither label: surface the error to the caller.
    Fatal,
}

/// Classify an error returned by `commitTransaction`.
///
/// The unknown label takes precedence: when both labels are present the
/// commit may have applied, so the body must not be re-run.
fn classify_commit_error(e: &mongodb::error::Error) -> CommitErrorClass {
    if e.contains_label(mongodb::error::UNKNOWN_TRANSACTION_COMMIT_RESULT) {
        CommitErrorClass::RetryCommit
    } else if e.contains_label(mongodb::error::TRANSIENT_TRANSACTION_ERROR) {
        CommitErrorClass::RerunBody
    } else {
        CommitErrorClass::Fatal
    }
}

/// Result of `commit_write_transaction` for the caller's retry loop.
pub(crate) enum CommitOutcome {
    /// The transaction committed. Return the attempt's success value.
    Committed,
    /// The transaction aborted without committing. The caller may re-run
    /// its body in the next loop iteration. Carries the driver's error text.
    RerunBody(String),
}

/// The `created_at` of a token document, read as `TableKeyInfo::creation_date_time`
/// is read (`table_engine.rs`): epoch milliseconds, as seconds.
fn token_created_at(doc: &Document) -> Option<f64> {
    let created_at = doc.get_datetime("created_at").ok()?;
    Some(crate::backup_catalog::datetime_epoch_secs(*created_at))
}

/// How long a `TransactWriteItems` token stays in use, in milliseconds. The
/// service replays a retry at 570 s and runs one at 610 s as a new request
/// (measured in us-east-1 on 2026-12-19).
const TOKEN_WINDOW_MS: i64 = 600_000;

/// The start of the window: a token document whose `created_at` is at or
/// before it is older than the window.
fn token_window_start() -> mongodb::bson::DateTime {
    let now = mongodb::bson::DateTime::now().timestamp_millis();
    mongodb::bson::DateTime::from_millis(now.saturating_sub(TOKEN_WINDOW_MS))
}

/// Whether a token document was written after `window_start`.
fn token_is_live(doc: &Document, window_start: mongodb::bson::DateTime) -> bool {
    doc.get_datetime("created_at")
        .is_ok_and(|created_at| *created_at > window_start)
}

/// Detect a duplicate-key error (E11000, code 11000).
///
/// The driver reports it in two forms: `insert_one` returns it as a write
/// error, and `findAndModify` (`find_one_and_replace` with upsert) returns
/// it as a command error. At conditional-insert sites a duplicate is the
/// manifestation of a conditional-put race, so it must be surfaced as
/// `ConditionalCheckFailedException` rather than a 500. At unconditional
/// upsert sites it means another put created the item first, and the put
/// is retried so that it replaces that item.
pub(crate) fn is_duplicate_key(e: &mongodb::error::Error) -> bool {
    matches!(*e.kind, mongodb::error::ErrorKind::Command(ref c) if c.code == 11000)
        || matches!(
            *e.kind,
            mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(
                mongodb::error::WriteError { code: 11000, .. }
            ))
        )
}

/// The error when every attempt of an unconditional `PutItem` lost the create
/// race: on the sessionless path, each attempt found no item, and its insert
/// hit an item another writer created, which was deleted again before the
/// next attempt read it; on the transaction path, `TRANSIENT_RETRY_ATTEMPTS`
/// attempts met a document that holds the item's `_id` without matching the
/// key filter.
/// `attempt` is the number of attempts made. The message is the internal
/// error (HTTP 500) the `PostgreSQL` backend returns when its own retries of
/// this race run out.
fn create_race_exhausted(attempt: u32) -> StorageError {
    StorageError::Internal(format!(
        "PutItem could not create the item after {attempt} attempts: each insert lost the \
         create race to a concurrent writer"
    ))
}

/// Whether the contention retry loop of a request that entered it at
/// `started` must stop before running attempt number `attempt`, given the
/// `deadline` the engine carries.
///
/// The first attempt of a request always runs, so a request never answers
/// 503 without having tried the write once.
fn contention_deadline_passed(
    attempt: u32,
    started: std::time::Instant,
    deadline: std::time::Duration,
) -> bool {
    attempt > 0 && started.elapsed() >= deadline
}

/// The instant a contention retry loop measures the engine's deadline from.
///
/// A caller that makes several storage calls for one API request runs them
/// inside [`extenddb_storage::request_clock::scope`], as `BatchWriteItem` and
/// `BatchExecuteStatement` do, and then every loop of that request measures
/// from the start the scope carries, so the request's writes share one
/// deadline. Outside a scope, which is where a single-item request and the TTL
/// worker call from, a loop measures from the start of its own call.
fn contention_clock_start() -> std::time::Instant {
    extenddb_storage::request_clock::started().unwrap_or_else(std::time::Instant::now)
}

/// Build a `mongodb::error::Error` carrying the given error labels.
///
/// The driver's `Error::new` is crate private, but `Error::new` copies the
/// labels of a write concern error into the top-level label set, and
/// `WriteConcernError` deserializes its labels from the `errorLabels` field.
/// Deserializing a synthetic write concern error is therefore the one public
/// route to a labeled error, which the test hook and the classifier unit
/// tests both need.
#[cfg(any(test, feature = "test-hooks"))]
pub(crate) fn synthetic_error_with_labels(message: &str, labels: &[&str]) -> mongodb::error::Error {
    let wc: mongodb::error::WriteConcernError = bson::from_document(doc! {
        "code": 64,
        "codeName": "WriteConcernTimeout",
        "errmsg": message,
        "errorLabels": labels.iter().map(|l| (*l).to_owned()).collect::<Vec<_>>(),
    })
    .expect("static WriteConcernError document deserializes");
    mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteConcernError(wc)).into()
}

/// Exponential-backoff sleep with random jitter. Used inside the OCC
/// / WriteConflict retry loops so competing writers don't lock-step
/// re-retry into the same conflict window.
pub(crate) async fn backoff_sleep(attempt: u32) {
    let base_us = 50u64.saturating_mul(1u64 << attempt.min(8));
    let jitter = rand::random_range(0..=base_us);
    tokio::time::sleep(std::time::Duration::from_micros(jitter)).await;
}

// ── Transaction helper types ──────────────────────────────────────────

enum TransactOpError {
    Cancel(extenddb_core::types::CancellationReason),
    Storage(StorageError),
    /// MongoDB aborted the transaction as a transient conflict —
    /// the whole transact_write_items txn should be retried from
    /// the top. Carries the driver's error text.
    Transient(String),
}

impl From<mongodb::error::Error> for TransactOpError {
    fn from(e: mongodb::error::Error) -> Self {
        if is_transient_write_conflict(&e) {
            TransactOpError::Transient(e.to_string())
        } else {
            TransactOpError::Storage(StorageError::Internal(e.to_string()))
        }
    }
}

impl From<StorageError> for TransactOpError {
    /// Same rule as `TxErr`: a `Transient` error raised by a helper inside
    /// the transaction re-runs the whole transaction.
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::Transient(cause) => TransactOpError::Transient(cause),
            e => TransactOpError::Storage(e),
        }
    }
}

/// Choose the `Item` value to include in a `CancellationReason` when a
/// condition check fails inside `TransactWriteItems`.
///
/// Per DynamoDB's contract, the pre-existing item is returned only when the
/// caller requested `ReturnValuesOnConditionCheckFailure = ALL_OLD` AND the
/// item existed at the time of the check. In all other cases the field is
/// omitted (returned as `None`).
fn ccf_return_item(
    rv: ReturnValuesOnConditionCheckFailure,
    existing: Option<&Item>,
) -> Option<Item> {
    match rv {
        ReturnValuesOnConditionCheckFailure::AllOld => existing.cloned(),
        ReturnValuesOnConditionCheckFailure::None => None,
    }
}

/// Owned version of `TransactWriteOp` to allow moving into async blocks.
enum OwnedTransactWriteOp {
    Put {
        key_info: TableKeyInfo,
        item: Item,
        condition: Option<Expr>,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
        stream: Option<StreamCapture>,
    },
    Delete {
        key_info: TableKeyInfo,
        key: Item,
        condition: Option<Expr>,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
        stream: Option<StreamCapture>,
    },
    Update {
        key_info: TableKeyInfo,
        key: Item,
        actions: Vec<UpdateAction>,
        condition: Option<Expr>,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
        stream: Option<StreamCapture>,
    },
    ConditionCheck {
        key_info: TableKeyInfo,
        key: Item,
        condition: Expr,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
    },
}

impl OwnedTransactWriteOp {
    fn table_id(&self) -> &str {
        match self {
            Self::Put { key_info, .. }
            | Self::Delete { key_info, .. }
            | Self::Update { key_info, .. }
            | Self::ConditionCheck { key_info, .. } => &key_info.table_id,
        }
    }
}

fn clone_transact_write_op(op: &TransactWriteOp<'_>) -> OwnedTransactWriteOp {
    match op {
        TransactWriteOp::Put {
            key_info,
            item,
            condition,
            maps,
            return_values_on_ccf,
            stream,
        } => OwnedTransactWriteOp::Put {
            key_info: (*key_info).clone(),
            item: (*item).clone(),
            condition: condition.cloned(),
            maps: (*maps).clone(),
            return_values_on_ccf: *return_values_on_ccf,
            stream: stream.clone(),
        },
        TransactWriteOp::Delete {
            key_info,
            key,
            condition,
            maps,
            return_values_on_ccf,
            stream,
        } => OwnedTransactWriteOp::Delete {
            key_info: (*key_info).clone(),
            key: (*key).clone(),
            condition: condition.cloned(),
            maps: (*maps).clone(),
            return_values_on_ccf: *return_values_on_ccf,
            stream: stream.clone(),
        },
        TransactWriteOp::Update {
            key_info,
            key,
            actions,
            condition,
            maps,
            return_values_on_ccf,
            stream,
        } => OwnedTransactWriteOp::Update {
            key_info: (*key_info).clone(),
            key: (*key).clone(),
            actions: actions.to_vec(),
            condition: condition.cloned(),
            maps: (*maps).clone(),
            return_values_on_ccf: *return_values_on_ccf,
            stream: stream.clone(),
        },
        TransactWriteOp::ConditionCheck {
            key_info,
            key,
            condition,
            maps,
            return_values_on_ccf,
        } => OwnedTransactWriteOp::ConditionCheck {
            key_info: (*key_info).clone(),
            key: (*key).clone(),
            condition: (*condition).clone(),
            maps: (*maps).clone(),
            return_values_on_ccf: *return_values_on_ccf,
        },
    }
}

/// Resolve a key expression (Placeholder) to an `AttributeValue`.
fn resolve_key_expr(expr: &Expr, maps: &ExpressionMaps) -> Result<AttributeValue, StorageError> {
    match expr {
        Expr::Placeholder(name) => maps
            .resolve_value(name)
            .cloned()
            .map_err(|e| StorageError::Validation(e.to_string())),
        _ => Err(StorageError::Internal(
            "expected placeholder in key condition".to_owned(),
        )),
    }
}

/// Build a `MongoDB` filter for a sort key condition.
fn build_sk_filter(
    sk_cond: &SortKeyCondition,
    sk_field: &str,
    maps: &ExpressionMaps,
) -> Result<Document, StorageError> {
    match sk_cond {
        SortKeyCondition::Compare { op, value, .. } => {
            let av = resolve_key_expr(value, maps)?;
            let sk_type = infer_sk_type_from_field(sk_field);
            let bson_val = sk_to_bson(&av, sk_type)?;

            let filter = match op {
                extenddb_core::expression::CompareOp::Eq => doc! { sk_field: bson_val },
                extenddb_core::expression::CompareOp::Lt => doc! { sk_field: { "$lt": bson_val } },
                extenddb_core::expression::CompareOp::Le => doc! { sk_field: { "$lte": bson_val } },
                extenddb_core::expression::CompareOp::Gt => doc! { sk_field: { "$gt": bson_val } },
                extenddb_core::expression::CompareOp::Ge => doc! { sk_field: { "$gte": bson_val } },
                extenddb_core::expression::CompareOp::Ne => doc! { sk_field: { "$ne": bson_val } },
            };
            Ok(filter)
        }
        SortKeyCondition::Between { low, high, .. } => {
            let sk_type = infer_sk_type_from_field(sk_field);
            let low_av = resolve_key_expr(low, maps)?;
            let high_av = resolve_key_expr(high, maps)?;
            if sk_between_low_gt_high(&low_av, &high_av) {
                return Err(StorageError::Validation(
                    "Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be greater than or equal to lower bound".to_owned(),
                ));
            }
            let low_bson = sk_to_bson(&low_av, sk_type)?;
            let high_bson = sk_to_bson(&high_av, sk_type)?;
            Ok(doc! { sk_field: { "$gte": low_bson, "$lte": high_bson } })
        }
        SortKeyCondition::BeginsWith { prefix, .. } => {
            let prefix_av = resolve_key_expr(prefix, maps)?;
            match prefix_av {
                AttributeValue::S(ref p) => {
                    // `sk BEGINS_WITH P` matches every X where P is a
                    // prefix of X. Emit that as `sk >= P AND sk < P'`,
                    // where P' is the least string strictly greater
                    // than any P-starting string.
                    //
                    // `next_string_prefix` finds P' by incrementing
                    // the last non-`char::MAX` code point. If P is
                    // entirely `char::MAX`, no such P' exists — return
                    // just the lower-bound filter and let mongo match
                    // every string ≥ P (which is what DDB does).
                    match next_string_prefix(p) {
                        Some(upper) => Ok(doc! {
                            sk_field: { "$gte": p.as_str(), "$lt": upper }
                        }),
                        None => Ok(doc! { sk_field: { "$gte": p.as_str() } }),
                    }
                }
                AttributeValue::B(ref b) => {
                    // Binary sort keys are stored as lowercase hex strings
                    // (D-M5), so `sk BEGINS_WITH B` is a string-prefix range
                    // over the hex encoding, exactly like the S case above:
                    // `sk_b >= hex(B) AND sk_b < next_string_prefix(hex(B))`.
                    //
                    // The exclusive upper bound must be the next prefix in
                    // hex-STRING space (increment the last hex character), not
                    // hex(increment_bytes(B)). Incrementing the raw bytes then
                    // re-encoding widens the range and admits unrelated keys —
                    // e.g. begins_with(0x2F,0xFF) -> ["2fff", hex(0x30,0x00) =
                    // "3000"), which wrongly matches the stored key 0x30
                    // ("30"). next_string_prefix("2fff") = "2ffg" excludes it.
                    // When the prefix is empty, there is no upper bound and we
                    // match every key >= "" (all of them), matching DDB.
                    let lo = binary_sk_to_hex(b);
                    match next_string_prefix(&lo) {
                        Some(upper) => Ok(doc! { sk_field: { "$gte": lo, "$lt": upper } }),
                        None => Ok(doc! { sk_field: { "$gte": lo } }),
                    }
                }
                _ => Err(StorageError::Validation(
                    "begins_with requires string or binary sort key".to_string(),
                )),
            }
        }
    }
}

/// Convert an `AttributeValue` sort key to the appropriate BSON type.
/// Return true when a sort-key BETWEEN's low bound is strictly greater than its high bound.
///
/// DynamoDB rejects this at the wire layer with a ValidationException; the storage
/// backend must reject it too, since the engine layer only validates BETWEEN for
/// filter/condition expressions, not for KeyConditionExpression's sort-key path.
///
/// The comparison is done in the source AttributeValue domain so it happens before
/// any Decimal128/f64 conversion that could mask ordering. Strings are compared
/// lexicographically (matching DynamoDB) and binary bytewise.
///
/// Numbers are compared via `f64`. f64→nearest rounding is monotonic, so this can
/// never make a valid `low <= high` range look inverted (no false ValidationException):
/// if `low <= high` then `low as f64 <= high as f64`. The only imprecision is the
/// reverse — a genuinely inverted range whose bounds differ only beyond f64's ~15–17
/// significant digits (DynamoDB numbers carry up to 38) rounds to equal and slips
/// past this guard. In that pathological case the `$gte low > $lte high` query simply
/// returns an empty result instead of the ValidationException DynamoDB would raise.
/// This bounded divergence is documented in `docs/differences-from-dynamodb.md`.
fn sk_between_low_gt_high(low: &AttributeValue, high: &AttributeValue) -> bool {
    match (low, high) {
        (AttributeValue::S(l), AttributeValue::S(h)) => l > h,
        (AttributeValue::N(l), AttributeValue::N(h)) => {
            match (l.parse::<f64>(), h.parse::<f64>()) {
                (Ok(lf), Ok(hf)) => lf > hf,
                _ => false, // downstream sk_to_bson will surface the parse error
            }
        }
        (AttributeValue::B(l), AttributeValue::B(h)) => l > h,
        _ => false, // type mismatch — downstream sk_to_bson will surface it
    }
}

fn sk_to_bson(
    av: &AttributeValue,
    sk_type: ScalarAttributeType,
) -> Result<bson::Bson, StorageError> {
    match (sk_type, av) {
        (ScalarAttributeType::S, AttributeValue::S(s)) => Ok(bson::Bson::String(s.clone())),
        (ScalarAttributeType::N, AttributeValue::N(n)) => n
            .parse::<bson::Decimal128>()
            .map(bson::Bson::Decimal128)
            .map_err(|_| {
                StorageError::Validation(format!(
                    "Numeric sort key value '{n}' exceeds supported precision (Decimal128, 34 significant digits)"
                ))
            }),
        // Binary sort keys are stored as hex-encoded strings; see
        // `binary_sk_to_hex` and the D-M5 rationale. Query/BETWEEN
        // filters must project to the same encoding.
        (ScalarAttributeType::B, AttributeValue::B(b)) => {
            Ok(bson::Bson::String(binary_sk_to_hex(b)))
        }
        _ => Err(StorageError::Internal("sort key type mismatch".to_string())),
    }
}

/// Infer the `ScalarAttributeType` from the sort key field name.
fn infer_sk_type_from_field(field: &str) -> ScalarAttributeType {
    if field.ends_with("_n") {
        ScalarAttributeType::N
    } else if field.ends_with("_b") {
        ScalarAttributeType::B
    } else {
        ScalarAttributeType::S
    }
}

/// Compute the least string strictly greater than every string
/// beginning with `s`, used as the exclusive upper bound for
/// `sk BEGINS_WITH s`.
///
/// Strategy: find the rightmost char in `s` that isn't `char::MAX`,
/// increment it, and truncate everything to its right. If every char
/// is `char::MAX` (an unlikely-but-real edge case), no upper bound
/// exists — return `None` so the caller can drop the `$lt` clause.
///
/// The previous implementation appended `char::MAX` to `s` and used
/// `$lt`, which excluded any stored string equal to `s + char::MAX`
/// (or extending past it) — those still begin with `s` and DDB
/// matches them. D-m12.
fn next_string_prefix(s: &str) -> Option<String> {
    let chars: Vec<char> = s.chars().collect();
    // Walk from the right, find the first char we can bump.
    for i in (0..chars.len()).rev() {
        if chars[i] < char::MAX {
            let mut out = String::with_capacity(s.len());
            for c in &chars[..i] {
                out.push(*c);
            }
            // char::from_u32 handles the surrogate gap by skipping
            // to the next valid scalar. u32 → char via char::from_u32
            // returns None on the surrogate range D800..=DFFF, so
            // walk past it.
            let mut next = u32::from(chars[i]) + 1;
            let bumped = loop {
                if let Some(c) = char::from_u32(next) {
                    break c;
                }
                next += 1;
            };
            out.push(bumped);
            return Some(out);
        }
    }
    None
}

/// The key schema of every index of a table, by index name, and the
/// attribute definitions to check their keys against.
#[derive(Default)]
struct IndexKeySchemas {
    pairs: Vec<(String, Vec<KeySchemaElement>)>,
    attribute_definitions: Vec<extenddb_core::types::AttributeDefinition>,
}

fn item_has_index_keys(item: &Item, idx_key_schema: &[KeySchemaElement]) -> bool {
    idx_key_schema
        .iter()
        .all(|ks| item.contains_key(&ks.attribute_name))
}

fn project_item(
    item: &Item,
    idx_key_schema: &[KeySchemaElement],
    base_key_schema: &[KeySchemaElement],
    projection: &Projection,
) -> Item {
    match projection.projection_type {
        ProjectionType::All => item.clone(),
        ProjectionType::KeysOnly => {
            let mut projected = Item::new();
            for ks in idx_key_schema.iter().chain(base_key_schema.iter()) {
                if let Some(v) = item.get(&ks.attribute_name) {
                    projected.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            projected
        }
        ProjectionType::Include => {
            let mut projected = Item::new();
            // Always include key attributes
            for ks in idx_key_schema.iter().chain(base_key_schema.iter()) {
                if let Some(v) = item.get(&ks.attribute_name) {
                    projected.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            // Include non-key attributes from projection
            if let Some(ref attrs) = projection.non_key_attributes {
                for attr in attrs {
                    if let Some(v) = item.get(attr) {
                        projected.insert(attr.clone(), v.clone());
                    }
                }
            }
            projected
        }
    }
}

#[path = "data_engine_key_repair.rs"]
pub(crate) mod key_repair;

#[path = "data_engine_restore_backfill.rs"]
mod restore_backfill;

#[path = "data_engine_update_create.rs"]
mod update_create;

#[path = "data_engine_index_recheck.rs"]
pub(crate) mod index_recheck;

#[path = "data_engine_index_reconcile.rs"]
pub(crate) mod index_reconcile;

#[cfg(test)]
#[path = "data_engine_live_tests.rs"]
mod live_tests;

#[cfg(test)]
#[path = "data_engine_index_recheck_tests.rs"]
mod index_recheck_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a labelless server command error with the given code.
    fn command_error(code: i32) -> mongodb::error::Error {
        let command_error: mongodb::error::CommandError = bson::from_document(doc! {
            "code": code,
            "codeName": "SyntheticTestError",
            "errmsg": "synthetic command error",
        })
        .expect("static CommandError document deserializes");
        mongodb::error::ErrorKind::Command(command_error).into()
    }

    #[test]
    fn unknown_commit_label_retries_the_commit_not_the_body() {
        let e = synthetic_error_with_labels(
            "unknown commit outcome",
            &[mongodb::error::UNKNOWN_TRANSACTION_COMMIT_RESULT],
        );
        assert!(matches!(
            classify_commit_error(&e),
            CommitErrorClass::RetryCommit
        ));
        assert!(
            !is_transient_write_conflict(&e),
            "the body-level classifier must not match the unknown commit label"
        );
    }

    #[test]
    fn transient_label_reruns_the_body() {
        let e = synthetic_error_with_labels(
            "transaction aborted",
            &[mongodb::error::TRANSIENT_TRANSACTION_ERROR],
        );
        assert!(matches!(
            classify_commit_error(&e),
            CommitErrorClass::RerunBody
        ));
        assert!(is_transient_write_conflict(&e));
    }

    /// The text of the error that ended an attempt reaches the loop that
    /// reports the exhausted budget, whichever way the error arrives.
    #[test]
    fn a_retried_attempt_keeps_the_driver_text() {
        let e = synthetic_error_with_labels(
            "snapshot unavailable",
            &[mongodb::error::TRANSIENT_TRANSACTION_ERROR],
        );
        let text = e.to_string();
        assert!(text.contains("snapshot unavailable"), "{text}");
        match TxErr::from(e.clone()) {
            TxErr::Transient(cause) => assert_eq!(cause, text),
            TxErr::Fatal(other) => panic!("want Transient, got {other:?}"),
        }
        match TransactOpError::from(e) {
            TransactOpError::Transient(cause) => assert_eq!(cause, text),
            _ => panic!("want Transient"),
        }
        let helper = StorageError::Transient("counter conflict".to_owned());
        match TxErr::from(helper.clone()) {
            TxErr::Transient(cause) => assert_eq!(cause, "counter conflict"),
            TxErr::Fatal(other) => panic!("want Transient, got {other:?}"),
        }
        match TransactOpError::from(helper) {
            TransactOpError::Transient(cause) => assert_eq!(cause, "counter conflict"),
            _ => panic!("want Transient"),
        }
    }

    #[test]
    fn unknown_label_takes_precedence_when_both_labels_are_present() {
        let e = synthetic_error_with_labels(
            "both labels",
            &[
                mongodb::error::TRANSIENT_TRANSACTION_ERROR,
                mongodb::error::UNKNOWN_TRANSACTION_COMMIT_RESULT,
            ],
        );
        // The commit-site decision is what protects against a double
        // apply, so the unknown label must win there. The body-level
        // classifier still matches the transient label; only commit
        // sites see the unknown label, and they never consult it.
        assert!(matches!(
            classify_commit_error(&e),
            CommitErrorClass::RetryCommit
        ));
        assert!(is_transient_write_conflict(&e));
    }

    #[test]
    fn write_conflict_code_reruns_the_body_but_never_the_commit() {
        let e = command_error(112);
        assert!(is_transient_write_conflict(&e));
        assert!(matches!(classify_commit_error(&e), CommitErrorClass::Fatal));
    }

    #[test]
    fn unrelated_command_error_is_fatal() {
        let e = command_error(11600);
        assert!(matches!(classify_commit_error(&e), CommitErrorClass::Fatal));
        assert!(!is_transient_write_conflict(&e));
    }

    /// The first attempt of a request runs whatever the clock reads, and no
    /// attempt starts once the deadline has passed.
    #[test]
    fn the_contention_deadline_stops_the_loop_after_the_first_attempt() {
        let spent = std::time::Instant::now()
            .checked_sub(CONTENTION_DEADLINE + std::time::Duration::from_secs(1))
            .expect("the process clock reaches one deadline back");
        assert!(!contention_deadline_passed(0, spent, CONTENTION_DEADLINE));
        assert!(contention_deadline_passed(1, spent, CONTENTION_DEADLINE));
        assert!(contention_deadline_passed(
            CONTENTION_RETRY_ATTEMPTS - 1,
            spent,
            CONTENTION_DEADLINE
        ));
        let fresh = std::time::Instant::now();
        assert!(!contention_deadline_passed(1, fresh, CONTENTION_DEADLINE));
        assert!(!contention_deadline_passed(
            CONTENTION_RETRY_ATTEMPTS - 1,
            fresh,
            CONTENTION_DEADLINE
        ));
        // A deadline a test sets decides the answer, so the same elapsed
        // time stops a short-deadline loop and lets a long-deadline loop
        // keep its attempts.
        assert!(contention_deadline_passed(
            1,
            spent,
            std::time::Duration::from_secs(1)
        ));
        assert!(!contention_deadline_passed(
            1,
            spent,
            CONTENTION_DEADLINE * 60
        ));
    }

    /// A loop measures the deadline from the start its request clock scope
    /// carries, so the writes of one batch share one deadline, and from its
    /// own start outside a scope.
    #[tokio::test]
    async fn the_contention_clock_starts_with_the_request_scope() {
        let before = std::time::Instant::now();
        let outside = contention_clock_start();
        assert!(outside >= before, "outside a scope the clock starts now");
        let batch_started = before
            .checked_sub(std::time::Duration::from_secs(30))
            .expect("the process clock reaches 30 seconds back");
        let inside = extenddb_storage::request_clock::scope(batch_started, async {
            (contention_clock_start(), contention_clock_start())
        })
        .await;
        assert_eq!(inside, (batch_started, batch_started));
    }

    /// Build a write error with the given code, the form `insert_one`
    /// returns.
    fn write_error(code: i32) -> mongodb::error::Error {
        let write_error: mongodb::error::WriteError = bson::from_document(doc! {
            "code": code,
            "codeName": "SyntheticTestError",
            "errmsg": "synthetic write error",
        })
        .expect("static WriteError document deserializes");
        mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(write_error))
            .into()
    }

    #[test]
    fn duplicate_key_is_recognized_as_a_command_error_and_as_a_write_error() {
        // findAndModify, which an upserting find_one_and_replace sends,
        // reports E11000 as a command error.
        assert!(is_duplicate_key(&command_error(11000)));
        // insert_one reports it as a write error.
        assert!(is_duplicate_key(&write_error(11000)));
        assert!(!is_duplicate_key(&command_error(112)));
        assert!(!is_duplicate_key(&write_error(112)));
        assert!(!is_transient_write_conflict(&command_error(11000)));
    }

    #[test]
    fn configured_read_concern_reaches_read_and_write_transaction_options() {
        let config: crate::config::MongoStorageConfig = toml::from_str(
            r#"connection_string = "mongodb://localhost:27017"
transaction_read_concern = "majority""#,
        )
        .expect("configured read concern must deserialize");
        let configured =
            crate::config::parse_transaction_read_concern(&config.transaction_read_concern)
                .expect("configured read concern must parse");

        let read_options = transaction_options(configured.clone(), TransactionKind::ReadOnly);
        assert_eq!(
            read_options.read_concern,
            Some(mongodb::options::ReadConcern::majority())
        );
        assert_eq!(read_options.write_concern, None);

        let write_options = transaction_options(configured, TransactionKind::Write);
        assert_eq!(
            write_options.read_concern,
            Some(mongodb::options::ReadConcern::majority())
        );
        assert_eq!(
            write_options.write_concern,
            Some(
                mongodb::options::WriteConcern::builder()
                    .w(mongodb::options::Acknowledgment::Majority)
                    .build()
            )
        );
    }

    #[test]
    fn between_low_gt_high_string() {
        assert!(sk_between_low_gt_high(
            &AttributeValue::S("z".into()),
            &AttributeValue::S("a".into())
        ));
        assert!(!sk_between_low_gt_high(
            &AttributeValue::S("a".into()),
            &AttributeValue::S("z".into())
        ));
        assert!(!sk_between_low_gt_high(
            &AttributeValue::S("m".into()),
            &AttributeValue::S("m".into())
        ));
    }

    #[test]
    fn between_low_gt_high_number() {
        assert!(sk_between_low_gt_high(
            &AttributeValue::N("100".into()),
            &AttributeValue::N("50".into())
        ));
        assert!(!sk_between_low_gt_high(
            &AttributeValue::N("50".into()),
            &AttributeValue::N("100".into())
        ));
        assert!(!sk_between_low_gt_high(
            &AttributeValue::N("42".into()),
            &AttributeValue::N("42".into())
        ));
    }

    #[test]
    fn ccf_return_item_all_old_with_existing() {
        let mut item = Item::new();
        item.insert("a".to_string(), AttributeValue::S("1".to_string()));
        let returned = ccf_return_item(ReturnValuesOnConditionCheckFailure::AllOld, Some(&item));
        assert_eq!(returned, Some(item));
    }

    #[test]
    fn ccf_return_item_all_old_without_existing() {
        let returned = ccf_return_item(ReturnValuesOnConditionCheckFailure::AllOld, None);
        assert_eq!(returned, None);
    }

    #[test]
    fn ccf_return_item_none_never_returns() {
        let mut item = Item::new();
        item.insert("a".to_string(), AttributeValue::S("1".to_string()));
        let returned = ccf_return_item(ReturnValuesOnConditionCheckFailure::None, Some(&item));
        assert_eq!(returned, None);
    }

    #[test]
    fn next_string_prefix_ascii() {
        // Basic ASCII: "abc" -> "abd" as the exclusive upper bound.
        assert_eq!(next_string_prefix("abc").as_deref(), Some("abd"));

        // Trailing char::MAX skips back to a bumpable char.
        // E.g. "abZ\u{10FFFF}" -> "ab["
        let s: String = ['a', 'b', 'Z', char::MAX].iter().collect();
        let expected: String = ['a', 'b', '['].iter().collect();
        assert_eq!(next_string_prefix(&s).as_deref(), Some(expected.as_str()));

        // All-char::MAX -> None (no bound; caller drops $lt clause).
        let s: String = std::iter::repeat_n(char::MAX, 3).collect();
        assert!(next_string_prefix(&s).is_none());

        // Empty string is also unbounded (no chars to bump).
        assert!(next_string_prefix("").is_none());
    }

    #[test]
    fn between_low_gt_high_binary() {
        assert!(sk_between_low_gt_high(
            &AttributeValue::B(vec![0xff]),
            &AttributeValue::B(vec![0x00])
        ));
        assert!(!sk_between_low_gt_high(
            &AttributeValue::B(vec![0x00]),
            &AttributeValue::B(vec![0xff])
        ));
    }

    fn binary_begins_with_bounds(prefix: Vec<u8>) -> (String, Option<String>) {
        let mut values = std::collections::HashMap::new();
        values.insert(":p".to_string(), AttributeValue::B(prefix));
        let maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
        let cond = SortKeyCondition::BeginsWith {
            path: vec![PathElement::Attribute("sk".to_string())],
            prefix: Expr::Placeholder(":p".to_string()),
        };
        let doc = build_sk_filter(&cond, "sk_b", &maps).unwrap();
        let inner = doc.get_document("sk_b").unwrap();
        let lo = inner.get_str("$gte").unwrap().to_string();
        let hi = inner.get_str("$lt").ok().map(str::to_string);
        (lo, hi)
    }

    #[test]
    fn binary_begins_with_uses_hex_space_prefix() {
        // Upper bound is the next prefix in hex-STRING space, not
        // hex(increment_bytes(prefix)).

        // begins_with(0x2F,0xFF): lo="2fff", hi must be "2ffg" (not "3000").
        // The old code produced "3000", which wrongly admitted stored key
        // 0x30 ("30") since "2fff" <= "30" < "3000". With "2ffg", "30" is
        // excluded because "30" > "2ffg".
        let (lo, hi) = binary_begins_with_bounds(vec![0x2f, 0xff]);
        assert_eq!(lo, "2fff");
        assert_eq!(hi.as_deref(), Some("2ffg"));
        assert!("30" >= hi.as_deref().unwrap(), "0x30 must be excluded");

        // begins_with(0xFF): lo="ff", hi must be "fg". The old code produced
        // "00" (0xFF+1 wrapped then prepended 0x01 -> "01ff"? either way an
        // empty/incorrect range), dropping every match.
        let (lo, hi) = binary_begins_with_bounds(vec![0xff]);
        assert_eq!(lo, "ff");
        assert_eq!(hi.as_deref(), Some("fg"));
        assert!("ffab" < hi.as_deref().unwrap(), "0xFFAB must be included");
    }

    #[test]
    fn native_update_rejects_dotted_literal_attribute_names() {
        let mut names = std::collections::HashMap::new();
        names.insert("name".to_owned(), "a.b".to_owned());
        let maps = ExpressionMaps::new(names, std::collections::HashMap::new());
        let path = vec![PathElement::Attribute("#name".to_owned())];

        assert_eq!(native_attribute_name(&path, &maps), None);
    }

    #[test]
    fn native_update_rejects_dollar_prefixed_literal_attribute_names() {
        let mut names = std::collections::HashMap::new();
        names.insert("name".to_owned(), "$foo".to_owned());
        let maps = ExpressionMaps::new(names, std::collections::HashMap::new());
        let path = vec![PathElement::Attribute("#name".to_owned())];

        assert_eq!(native_attribute_name(&path, &maps), None);
    }

    #[test]
    fn native_update_rejects_control_character_literal_attribute_names() {
        // A marked document stores the escaped form of U+0000 and U+0001
        // in field names, so a native update path built from the raw name
        // would target a different field there; these names must use the
        // Rust/session path.
        for name in ["a\u{0}b", "a\u{1}b"] {
            let mut names = std::collections::HashMap::new();
            names.insert("name".to_owned(), name.to_owned());
            let maps = ExpressionMaps::new(names, std::collections::HashMap::new());
            let path = vec![PathElement::Attribute("#name".to_owned())];

            assert_eq!(native_attribute_name(&path, &maps), None, "{name:?}");
        }
    }

    #[test]
    fn native_update_leaves_a_value_with_control_character_field_names() {
        // A marked document stores such a nested name escaped and another
        // document stores it as it is, and the native path reads neither, so
        // the update takes the session path. A plain nested name stays native.
        for (key, native) in [("k\u{0}", false), ("k\u{1}", false), ("k\u{2}", true)] {
            let inner =
                std::collections::BTreeMap::from([(key.to_owned(), AttributeValue::S("v".into()))]);
            let values =
                std::collections::HashMap::from([("m".to_owned(), AttributeValue::M(inner))]);
            let maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
            let tokens = expression::tokenize("SET a = :m").unwrap();
            let actions = expression::parse_update(&tokens).unwrap();
            assert_eq!(
                MongoEngine::try_build_native_update(&actions, &maps).is_some(),
                native,
                "{key:?}"
            );
        }
    }

    #[test]
    fn native_update_keeps_simple_attribute_names_on_fast_path() {
        let maps = ExpressionMaps::new(
            std::collections::HashMap::new(),
            std::collections::HashMap::new(),
        );
        let path = vec![PathElement::Attribute("name".to_owned())];

        assert_eq!(native_attribute_name(&path, &maps), Some("name".to_owned()));
    }

    #[test]
    fn native_update_pipeline_sets_each_value_as_a_literal() {
        let names = std::collections::HashMap::from([
            ("s".to_owned(), "s".to_owned()),
            ("p".to_owned(), "p".to_owned()),
            ("n".to_owned(), "n".to_owned()),
        ]);
        let values = std::collections::HashMap::from([
            ("dollar".to_owned(), AttributeValue::S("$item_data".into())),
            ("plain".to_owned(), AttributeValue::S("x".into())),
            ("one".to_owned(), AttributeValue::N("1".into())),
        ]);
        let maps = ExpressionMaps::new(names, values);
        let tokens = expression::tokenize("SET #s = :dollar, #p = :plain ADD #n :one").unwrap();
        let actions = expression::parse_update(&tokens).unwrap();

        let Some(NativeUpdate::Pipeline { pipeline, .. }) =
            MongoEngine::try_build_native_update(&actions, &maps)
        else {
            panic!("a SET with a numeric ADD builds a pipeline update");
        };
        let stage = pipeline[0].get_document("$set").unwrap();
        // Every SET value is wrapped, not only the ones whose text reads as a
        // field path: a plain string under a `$literal` stays a string, and
        // without the wrapper a later read of a non-string attribute fails.
        let want = doc! { "$literal": { "S": "$item_data" } };
        assert_eq!(stage.get("item_data.s"), Some(&bson::Bson::Document(want)));
        let want_plain = doc! { "$literal": { "S": "x" } };
        assert_eq!(
            stage.get("item_data.p"),
            Some(&bson::Bson::Document(want_plain))
        );
    }

    /// `ADD n :v` with `:v` set to `delta`, built for the native path.
    fn native_add(delta: &str) -> Option<NativeUpdate> {
        let values = std::collections::HashMap::from([(
            "v".to_owned(),
            AttributeValue::N(delta.to_owned()),
        )]);
        let maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
        let tokens = expression::tokenize("ADD n :v").unwrap();
        let actions = expression::parse_update(&tokens).unwrap();
        MongoEngine::try_build_native_update(&actions, &maps)
    }

    /// A delta takes the native path when its normalized text is an integer
    /// of at most 33 digits, or has at most 20 digits before the decimal
    /// point and 13 after it. With the filter on the stored value (see the
    /// next test), the `Decimal128` sum is then exact and in range. A longer
    /// number, a number out of range and a value that is not a number go to
    /// the session path, where the update evaluator checks the operands and
    /// the sum (see `native_add_delta` for what `GetItem` returned without
    /// these limits).
    #[test]
    fn native_add_takes_only_a_delta_that_can_keep_the_sum_exact() {
        let integer = "9".repeat(33);
        let widest = format!("{}.{}", "9".repeat(20), "9".repeat(13));
        for delta in [
            "1",
            "-1",
            "0",
            "1E3",
            "+7",
            "0.5",
            "-0.25",
            "2.50",
            "1E-13",
            "1E20",
            integer.as_str(),
            widest.as_str(),
        ] {
            assert!(
                matches!(native_add(delta), Some(NativeUpdate::Pipeline { .. })),
                "{delta}"
            );
        }
        let long_integer = "1".repeat(34);
        let long_whole = format!("{}.5", "1".repeat(21));
        for delta in [
            "5E125",
            "1E33",
            long_integer.as_str(),
            long_whole.as_str(),
            "1E-14",
            "0.12345678901234",
            "1E126",
            "abc",
            "",
        ] {
            assert!(native_add(delta).is_none(), "{delta}");
        }
    }

    /// The filter of the native pipeline for `delta`.
    fn native_add_guard(delta: &str) -> bson::Bson {
        let Some(NativeUpdate::Pipeline { type_guard, .. }) = native_add(delta) else {
            panic!("{delta} builds a pipeline update");
        };
        let guard = type_guard.expect("an ADD target has a guard");
        guard.get_array("$or").unwrap()[1].clone()
    }

    /// The pipeline adds the delta's normalized text. Its filter matches only
    /// an absent attribute or a stored number written without an exponent,
    /// within the limits that keep the sum with this delta exact: up to 33
    /// integer digits when both operands are integers, and up to 20 digits
    /// before the decimal point and 13 after it when either has a fraction.
    #[test]
    fn native_add_adds_the_normalized_delta_and_guards_the_stored_number() {
        let Some(NativeUpdate::Pipeline { pipeline, .. }) = native_add("1E3") else {
            panic!("a delta within the limits builds a pipeline update");
        };
        let stage = pipeline[0].get_document("$set").unwrap();
        let add = stage
            .get_document("item_data.n.N")
            .and_then(|d| d.get_document("$toString"))
            .and_then(|d| d.get_array("$add"))
            .unwrap();
        let want: bson::Decimal128 = "1000".parse().unwrap();
        assert_eq!(
            add[1],
            bson::Bson::Document(doc! { "$toDecimal": bson::Bson::Decimal128(want) })
        );
        let integers = r"[0-9]{1,33}";
        let decimals = r"[0-9]{1,20}(\.[0-9]{1,13})?";
        let long_integer = "1".repeat(21);
        for (delta, stored) in [
            ("1E3", format!(r"\A-?({integers}|{decimals})\z")),
            (long_integer.as_str(), format!(r"\A-?{integers}\z")),
            ("0.5", format!(r"\A-?{decimals}\z")),
        ] {
            assert_eq!(
                native_add_guard(delta),
                bson::Bson::Document(doc! { "item_data.n.N": { "$regex": stored } }),
                "{delta}"
            );
        }
    }
}
