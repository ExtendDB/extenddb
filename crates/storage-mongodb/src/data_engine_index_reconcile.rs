// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The reconcile pass of an index that UpdateTable added.
//!
//! A write that an instance routes through a sessionless path from a cached
//! "no indexes" checks the catalog after it lands (`index_recheck`). If the
//! process stops between the write and that check, nothing else would bring
//! the item's entries up to date: the backfill may have passed the item, and
//! the next write of the item may be years away.
//!
//! The pass closes that gap. UpdateTable marks the index row
//! `reconcile_pending`. The backfill worker of each instance notes when it
//! first sees such a row, and once [`RECONCILE_DELAY`] has passed since then
//! and the index is ACTIVE, one instance compares the index with the base
//! table and repairs the differences, then clears the mark. A "no indexes" entry in
//! any instance's cache was observed before the row existed, so it has
//! expired [`crate::GSI_CACHE_TTL`] after the row was inserted, and every
//! write decided from it has been sent; the margin in the delay covers the
//! time such a write takes to land. A write held up between its cache check
//! and its landing for longer than the margin, whose process then stops
//! before its check, is the one case the pass does not cover.
//!
//! The pass reads the index in `_id` order and checks each entry against the
//! base item it names, then reads the base table in `_id` order and checks
//! each item's entry. An entry differs when its key or any projected
//! attribute differs from the entry the item has now. A difference is
//! repaired in a transaction that reads the base item again and writes its
//! document, as the per-write repair does, so a concurrent write of the item
//! serializes with it. Reads outside the transactions are only a work list.
//! A base document that does not decode is left alone, as the backfill
//! leaves it. An item whose key the index cannot hold (a number sort key of
//! more than 34 significant digits, which only an instance that did not yet
//! know of the index stores) has no entry; the pass counts it and logs a
//! warning, as the backfill skips it, and goes on. The pass ends early once
//! the index row is gone or the table is being deleted.
//!
//! One instance runs a given pass: it claims the row for
//! [`RECONCILE_LEASE`], renews the claim after each batch, and clears the
//! mark and the claim when the pass ends. The lease is written and compared
//! on the server's clock (`$$NOW`), so instances whose clocks differ agree
//! on when it ends. The renewal and the clear match only the claim's owner,
//! and a pass whose renewal matches nothing has lost its claim and ends. A pass that fails, or whose
//! instance stops, leaves the claim to expire, and any instance then runs it
//! again. The pass runs as its own task, so the backfill worker that started
//! it goes on taking backfills and restore hand-overs.

use std::collections::HashMap;
use std::time::Duration;

use bson::{Bson, Document, doc};
use extenddb_core::types::{AttributeDefinition, Item, TableKeyInfo, extract_key};
use extenddb_storage::error::StorageError;
use futures::TryStreamExt;

use super::index_recheck::{IndexRow, indexable};
use super::{CONTENTION_RETRY_ATTEMPTS, CommitOutcome, TxErr, backoff_sleep, project_item};
use crate::MongoEngine;
use crate::data::{data_collection_name, document_to_item, index_document, item_to_document};

/// Added to [`crate::GSI_CACHE_TTL`] for the time a write decided from an
/// expiring cache entry takes to land, and for clock rate differences
/// between processes.
pub(crate) const RECONCILE_MARGIN: Duration = Duration::from_secs(30);

/// How long after a worker first sees a `reconcile_pending` index row it
/// runs the pass.
pub(crate) const RECONCILE_DELAY: Duration =
    Duration::from_secs(crate::GSI_CACHE_TTL.as_secs() + RECONCILE_MARGIN.as_secs());

/// Documents read per batch of either scan. Tests use small batches, so a
/// test table spans several and the claim is renewed between them.
#[cfg(not(test))]
const RECONCILE_BATCH: i64 = 500;
#[cfg(test)]
pub(crate) const RECONCILE_BATCH: i64 = 4;

/// How long a claim on a pass lasts unless it is renewed. The pass renews it
/// after each batch, so this only needs to exceed the time one batch takes,
/// plus any clock difference between the instances.
pub(crate) const RECONCILE_LEASE: Duration = Duration::from_secs(300);

/// What one pass found and repaired.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReconcileReport {
    /// Entries that named no base item, or not the entry the item has now.
    pub(crate) stale_entries: usize,
    /// Base items whose entry was missing or out of date.
    pub(crate) missing_entries: usize,
    /// Base items whose key the index cannot hold (a number sort key of more
    /// than 34 significant digits), which have no entry. Only an instance
    /// that did not yet know of the index stores such an item.
    pub(crate) unindexable_items: usize,
    /// The pass ended early: the index row is gone, the table is being
    /// deleted, or another instance holds the claim.
    pub(crate) ended_early: bool,
}

/// Whether a scan goes on.
enum Flow {
    Continue,
    Stop,
}

/// What one repair transaction did.
enum Repaired {
    /// The item's entry is now the one it should have, or the item does not
    /// decode and is left alone.
    Done,
    /// The index row is gone or the table is being deleted; nothing was
    /// written.
    Gone,
}

/// This instance's claim on a pass, as written to the index row.
pub(crate) struct Claim {
    row_id: Bson,
    index_id: String,
    owner: String,
}

impl Claim {
    /// The filter that matches the row while this claim holds it.
    fn filter(&self) -> Document {
        doc! {
            "_id": self.row_id.clone(),
            "index_id": &self.index_id,
            "reconcile_claim_owner": &self.owner,
        }
    }
}

/// The `$set` stage of an update pipeline that sets the lease to end
/// [`RECONCILE_LEASE`] from now on the server's clock.
fn lease_stage(extra: Document) -> Vec<Document> {
    let mut set = extra;
    set.insert(
        "reconcile_claimed_until",
        doc! { "$add": ["$$NOW", RECONCILE_LEASE.as_millis() as i64] },
    );
    vec![doc! { "$set": set }]
}

/// Everything the pass needs about the index and its table.
struct Target<'a> {
    key_info: &'a TableKeyInfo,
    /// The `_id` of the index row.
    row_id: Bson,
    row: &'a IndexRow,
    definitions: &'a [AttributeDefinition],
    base: mongodb::Collection<Document>,
    index: mongodb::Collection<Document>,
    claim: Option<&'a Claim>,
}

impl Target<'_> {
    /// The entry `item` has in the index, if any. An item whose key the
    /// index cannot hold (a number sort key of more than 34 significant
    /// digits) is a `Validation` error.
    fn expected_entry(&self, item: &Item) -> Result<Option<Document>, StorageError> {
        if !indexable(item, &self.row.key_schema, self.definitions) {
            return Ok(None);
        }
        let projected = project_item(
            item,
            &self.row.key_schema,
            &self.key_info.key_schema,
            &self.row.projection,
        );
        index_document(
            &projected,
            &self.row.key_schema,
            &self.key_info.key_schema,
            self.definitions,
        )
        .map(Some)
    }

    /// [`Self::expected_entry`], where an item whose key the index cannot
    /// hold has no entry. The base scan counts such items
    /// ([`ReconcileReport::unindexable_items`]).
    fn entry_or_none(&self, item: &Item) -> Result<Option<Document>, StorageError> {
        match self.expected_entry(item) {
            Err(StorageError::Validation(_)) => Ok(None),
            other => other,
        }
    }

    /// The `_id` of the base document for the base key in `item`.
    fn base_id(&self, item: &Item) -> Result<Bson, StorageError> {
        let key = extract_key(item, &self.key_info.key_schema);
        let doc = item_to_document(
            &key,
            &self.key_info.key_schema,
            &self.key_info.attribute_definitions,
        )?;
        doc.get("_id")
            .cloned()
            .ok_or_else(|| StorageError::Internal("base document without _id".to_owned()))
    }

    /// Whether the stored `entry` is the one `expected` describes: the same
    /// `_id`, and the same key and projected attributes.
    fn same_entry(entry: &Document, expected: &Document) -> bool {
        entry.get("_id") == expected.get("_id")
            && match (document_to_item(entry), document_to_item(expected)) {
                (Ok(a), Ok(b)) => a == b,
                _ => false,
            }
    }
}

impl MongoEngine {
    /// Run the reconcile pass of the index `row_doc` describes. Returns what
    /// it repaired; a table that no longer exists has nothing to repair.
    #[cfg(test)]
    pub(crate) async fn reconcile_index(
        &self,
        row_doc: &Document,
    ) -> Result<ReconcileReport, StorageError> {
        self.reconcile_index_claimed(row_doc, None).await
    }

    /// [`Self::reconcile_index`] under `claim`, which the pass renews after
    /// each batch; it ends early once the claim is lost.
    async fn reconcile_index_claimed(
        &self,
        row_doc: &Document,
        claim: Option<&Claim>,
    ) -> Result<ReconcileReport, StorageError> {
        let row = IndexRow::parse(row_doc)
            .ok_or_else(|| StorageError::Internal("index row without index_id".to_owned()))?;
        let table_id = row_doc
            .get_document("_id")
            .and_then(|id| id.get_str("table_id"))
            .map_err(|_| StorageError::Internal("index row without _id.table_id".to_owned()))?;
        let key_info = match self.table_key_info_by_table_id_impl(table_id).await {
            Ok(key_info) => key_info,
            Err(StorageError::TableNotFound(_)) => return Ok(ReconcileReport::default()),
            Err(error) => return Err(error),
        };
        let definitions = self
            .index_definitions(&key_info, std::slice::from_ref(&row), None)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let target = Target {
            key_info: &key_info,
            row_id: row_doc
                .get("_id")
                .cloned()
                .ok_or_else(|| StorageError::Internal("index row without _id".to_owned()))?,
            row: &row,
            definitions: &definitions,
            base: self
                .data_db
                .collection::<Document>(&data_collection_name(&key_info.table_id)),
            index: self
                .data_db
                .collection::<Document>(&data_collection_name(&row.index_id)),
            claim,
        };
        let mut report = ReconcileReport::default();
        if let Flow::Continue = self.reconcile_entries(&target, &mut report).await? {
            self.reconcile_items(&target, &mut report).await?;
        }
        if report.stale_entries + report.missing_entries > 0 {
            tracing::info!(
                index_id = %row.index_id,
                stale_entries = report.stale_entries,
                missing_entries = report.missing_entries,
                "index reconcile: repaired entries"
            );
        }
        if report.unindexable_items > 0 {
            tracing::warn!(
                index_id = %row.index_id,
                unindexable_items = report.unindexable_items,
                "index reconcile: items whose index key the index cannot hold have no entry"
            );
        }
        Ok(report)
    }

    /// Renew `target`'s claim after a batch. `Stop` when the claim is lost,
    /// and so is the row's mark.
    async fn renew_claim(
        &self,
        target: &Target<'_>,
        report: &mut ReconcileReport,
    ) -> Result<Flow, StorageError> {
        let Some(claim) = target.claim else {
            return Ok(Flow::Continue);
        };
        let renewed = self
            .catalog_db
            .collection::<Document>("indexes")
            .update_one(claim.filter(), lease_stage(Document::new()))
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        if renewed.matched_count == 0 {
            report.ended_early = true;
            return Ok(Flow::Stop);
        }
        Ok(Flow::Continue)
    }

    /// Run one repair, and `Stop` the pass once its index is gone.
    async fn repair_or_stop(
        &self,
        target: &Target<'_>,
        base_id: &Bson,
        stale: Option<Bson>,
        report: &mut ReconcileReport,
    ) -> Result<Flow, StorageError> {
        match self.repair_reconciled_item(target, base_id, stale).await? {
            Repaired::Done => Ok(Flow::Continue),
            Repaired::Gone => {
                report.ended_early = true;
                Ok(Flow::Stop)
            }
        }
    }

    /// Check every entry against the base item it names.
    async fn reconcile_entries(
        &self,
        target: &Target<'_>,
        report: &mut ReconcileReport,
    ) -> Result<Flow, StorageError> {
        let mut after: Option<Bson> = None;
        loop {
            let entries = read_batch(&target.index, after.as_ref()).await?;
            let Some(last) = entries.last() else {
                return Ok(Flow::Continue);
            };
            after = last.get("_id").cloned();
            let mut named = Vec::with_capacity(entries.len());
            for entry in &entries {
                // An entry whose item does not decode, or lacks the base
                // key, cannot be traced to an item; it is left alone.
                let base_id = document_to_item(entry)
                    .ok()
                    .and_then(|item| target.base_id(&item).ok());
                named.push(base_id);
            }
            let ids: Vec<Bson> = named.iter().flatten().cloned().collect();
            let bases = read_by_ids(&target.base, ids).await?;
            for (entry, base_id) in entries.iter().zip(named) {
                let Some(base_id) = base_id else {
                    continue;
                };
                let expected = match bases.get(&id_key(&base_id)).map(document_to_item) {
                    Some(Ok(item)) => target.entry_or_none(&item)?,
                    // A base document that does not decode is left alone,
                    // with whatever entries it has, as the backfill leaves
                    // it.
                    Some(Err(_)) => continue,
                    None => None,
                };
                if expected
                    .as_ref()
                    .is_some_and(|e| Target::same_entry(entry, e))
                {
                    continue;
                }
                report.stale_entries += 1;
                let stale = entry.get("_id").cloned();
                if let Flow::Stop = self.repair_or_stop(target, &base_id, stale, report).await? {
                    return Ok(Flow::Stop);
                }
            }
            if let Flow::Stop = self.renew_claim(target, report).await? {
                return Ok(Flow::Stop);
            }
            if (entries.len() as i64) < RECONCILE_BATCH {
                return Ok(Flow::Continue);
            }
        }
    }

    /// Check every base item's entry.
    async fn reconcile_items(
        &self,
        target: &Target<'_>,
        report: &mut ReconcileReport,
    ) -> Result<(), StorageError> {
        let mut after: Option<Bson> = None;
        loop {
            let bases = read_batch(&target.base, after.as_ref()).await?;
            let Some(last) = bases.last() else {
                return Ok(());
            };
            after = last.get("_id").cloned();
            let mut expected = Vec::with_capacity(bases.len());
            for base in &bases {
                // A base document that does not decode is skipped, as the
                // backfill skips it.
                let entry = match document_to_item(base).map(|item| target.expected_entry(&item)) {
                    Ok(Ok(entry)) => entry,
                    Ok(Err(StorageError::Validation(error))) => {
                        report.unindexable_items += 1;
                        tracing::warn!(
                            index_id = %target.row.index_id,
                            error = %error,
                            "index reconcile: an item's index key cannot be held by the index; \
                             the item is stored and has no entry in it"
                        );
                        None
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_) => None,
                };
                expected.push(entry);
            }
            let ids: Vec<Bson> = expected
                .iter()
                .flatten()
                .filter_map(|e| e.get("_id").cloned())
                .collect();
            let stored = read_by_ids(&target.index, ids).await?;
            for (base, entry) in bases.iter().zip(expected) {
                let Some(entry) = entry else {
                    continue;
                };
                let id = entry.get("_id").cloned().unwrap_or(Bson::Null);
                if stored
                    .get(&id_key(&id))
                    .is_some_and(|s| Target::same_entry(s, &entry))
                {
                    continue;
                }
                report.missing_entries += 1;
                let base_id = base.get("_id").cloned().unwrap_or(Bson::Null);
                if let Flow::Stop = self.repair_or_stop(target, &base_id, None, report).await? {
                    return Ok(());
                }
            }
            if let Flow::Stop = self.renew_claim(target, report).await? {
                return Ok(());
            }
            if (bases.len() as i64) < RECONCILE_BATCH {
                return Ok(());
            }
        }
    }

    /// In one transaction: read the base item at `base_id` again, delete
    /// `stale` unless it is the item's entry, and write the item's entry.
    /// Nothing is written once the index row is gone or the table is being
    /// deleted, which is `Gone`, or when the base document does not decode.
    async fn repair_reconciled_item(
        &self,
        target: &Target<'_>,
        base_id: &Bson,
        stale: Option<Bson>,
    ) -> Result<Repaired, StorageError> {
        let indexes = self.catalog_db.collection::<Document>("indexes");
        let tables = self.catalog_db.collection::<Document>("tables");
        let mut session = self
            .client
            .start_session()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let tx_options = self.write_transaction_options();

        // No contention deadline, as in the backfill: no request waits on
        // this background pass.
        for attempt in 0..CONTENTION_RETRY_ATTEMPTS {
            session
                .start_transaction()
                .with_options(tx_options.clone())
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let attempt_res: Result<Option<Repaired>, TxErr> = async {
                let row = indexes
                    .find_one(doc! { "_id": &target.row_id, "index_id": &target.row.index_id })
                    .projection(doc! { "_id": 1 })
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                let table = tables
                    .find_one(doc! { "table_id": &target.key_info.table_id })
                    .projection(doc! { "table_status": 1 })
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                let live = table
                    .as_ref()
                    .is_some_and(|t| t.get_str("table_status").unwrap_or("ACTIVE") != "DELETING");
                if row.is_none() || !live {
                    return Ok(Some(Repaired::Gone));
                }
                let base = target
                    .base
                    .find_one(doc! { "_id": base_id })
                    .session(&mut session)
                    .await
                    .map_err(TxErr::from)?;
                let entry = match base.as_ref().map(document_to_item) {
                    Some(Ok(item)) => target.entry_or_none(&item)?,
                    Some(Err(_)) => return Ok(Some(Repaired::Done)),
                    None => None,
                };
                #[cfg(test)]
                super::index_recheck::hold_repair(&target.key_info.table_id).await;
                if base.is_some() {
                    // Write the base document, leaving it as it was, so a
                    // write of the item that commits after this read
                    // conflicts with the repair.
                    let token = uuid::Uuid::new_v4().to_string();
                    for update in [
                        doc! { "$set": { "_index_repair_guard": &token } },
                        doc! { "$unset": { "_index_repair_guard": "" } },
                    ] {
                        target
                            .base
                            .update_one(doc! { "_id": base_id }, update)
                            .session(&mut session)
                            .await
                            .map_err(TxErr::from)?;
                    }
                }
                let entry_id = entry.as_ref().and_then(|e| e.get("_id").cloned());
                if let Some(stale) = &stale
                    && entry_id.as_ref() != Some(stale)
                {
                    target
                        .index
                        .delete_one(doc! { "_id": stale })
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;
                }
                if let (Some(entry), Some(id)) = (entry, entry_id) {
                    target
                        .index
                        .replace_one(doc! { "_id": id }, entry)
                        .upsert(true)
                        .session(&mut session)
                        .await
                        .map_err(TxErr::from)?;
                }
                Ok(None)
            }
            .await;

            match attempt_res {
                Ok(None) => match self.commit_write_transaction(&mut session, None).await? {
                    CommitOutcome::Committed => return Ok(Repaired::Done),
                    CommitOutcome::RerunBody(_) => backoff_sleep(attempt).await,
                },
                Ok(Some(outcome)) => {
                    let _ = session.abort_transaction().await;
                    return Ok(outcome);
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
            "index reconcile: too many concurrent write conflicts, giving up".to_owned(),
        ))
    }
}

/// Up to [`RECONCILE_BATCH`] documents of `coll` after `after`, in `_id`
/// order.
async fn read_batch(
    coll: &mongodb::Collection<Document>,
    after: Option<&Bson>,
) -> Result<Vec<Document>, StorageError> {
    let filter = match after {
        Some(after) => doc! { "_id": { "$gt": after.clone() } },
        None => doc! {},
    };
    coll.find(filter)
        .sort(doc! { "_id": 1 })
        .limit(RECONCILE_BATCH)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?
        .try_collect()
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))
}

/// The documents of `coll` with the given `_id`s, by [`id_key`].
async fn read_by_ids(
    coll: &mongodb::Collection<Document>,
    ids: Vec<Bson>,
) -> Result<HashMap<String, Document>, StorageError> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let docs: Vec<Document> = coll
        .find(doc! { "_id": { "$in": ids } })
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?
        .try_collect()
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(docs
        .into_iter()
        .map(|d| (id_key(d.get("_id").unwrap_or(&Bson::Null)), d))
        .collect())
}

/// A map key for a document `_id`.
fn id_key(id: &Bson) -> String {
    id.clone().into_relaxed_extjson().to_string()
}

/// Start the reconcile pass of every index whose turn has come: ACTIVE,
/// still `reconcile_pending`, first seen by this worker at least
/// [`RECONCILE_DELAY`] ago, and not claimed by a live pass. Each pass this
/// instance claims runs as a task in `tasks`. `first_seen` is the worker's
/// record of when it first listed each pending index. A failed pass is
/// logged and keeps its claim until [`RECONCILE_LEASE`] ends, when any
/// instance tries it again.
pub(crate) async fn run_due_reconciles(
    storage: &MongoEngine,
    first_seen: &mut HashMap<String, std::time::Instant>,
    tasks: &mut tokio::task::JoinSet<()>,
) {
    let indexes = storage.catalog_db.collection::<Document>("indexes");
    let rows: Vec<Document> = match indexes.find(doc! { "reconcile_pending": true }).await {
        Ok(cursor) => match cursor.try_collect().await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!("index reconcile: list failed: {e}");
                return;
            }
        },
        Err(e) => {
            tracing::warn!("index reconcile: list failed: {e}");
            return;
        }
    };
    let now = std::time::Instant::now();
    let listed: Vec<String> = rows
        .iter()
        .filter_map(|r| r.get_str("index_id").ok().map(str::to_owned))
        .collect();
    first_seen.retain(|id, _| listed.contains(id));
    for row in rows {
        let Ok(index_id) = row.get_str("index_id").map(str::to_owned) else {
            continue;
        };
        let seen = *first_seen.entry(index_id.clone()).or_insert(now);
        if !reconcile_is_due(&row, seen, now) {
            continue;
        }
        let claim = match claim_pass(storage, &row, &index_id).await {
            Ok(Some(claim)) => claim,
            Ok(None) => continue,
            Err(e) => {
                tracing::warn!("index reconcile: index_id={index_id}: claim failed: {e}");
                continue;
            }
        };
        let storage = storage.clone();
        tasks.spawn(async move { run_claimed_pass(&storage, &row, &claim).await });
    }
}

/// Claim the pass of `row` for this instance, unless a live claim holds it.
async fn claim_pass(
    storage: &MongoEngine,
    row: &Document,
    index_id: &str,
) -> Result<Option<Claim>, StorageError> {
    let Some(row_id) = row.get("_id").cloned() else {
        return Ok(None);
    };
    let claim = Claim {
        row_id,
        index_id: index_id.to_owned(),
        owner: uuid::Uuid::new_v4().to_string(),
    };
    let claimed = storage
        .catalog_db
        .collection::<Document>("indexes")
        .update_one(
            doc! {
                "_id": claim.row_id.clone(),
                "index_id": index_id,
                "index_status": "ACTIVE",
                "reconcile_pending": true,
                "$or": [
                    { "reconcile_claimed_until": { "$exists": false } },
                    { "$expr": { "$lte": ["$reconcile_claimed_until", "$$NOW"] } },
                ],
            },
            lease_stage(doc! { "reconcile_claim_owner": &claim.owner }),
        )
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok((claimed.matched_count == 1).then_some(claim))
}

/// Run the pass this instance claimed, then clear the row's mark and claim.
async fn run_claimed_pass(storage: &MongoEngine, row: &Document, claim: &Claim) {
    let index_id = &claim.index_id;
    match storage.reconcile_index_claimed(row, Some(claim)).await {
        Ok(report) if report.ended_early => {
            tracing::info!("index reconcile: index_id={index_id} ended early");
        }
        Ok(_) => {
            #[cfg(test)]
            super::index_recheck::hold_repair(&format!("clear:{index_id}")).await;
            let cleared = storage
                .catalog_db
                .collection::<Document>("indexes")
                .update_one(
                    claim.filter(),
                    doc! { "$unset": {
                        "reconcile_pending": "",
                        "reconcile_claim_owner": "",
                        "reconcile_claimed_until": "",
                    } },
                )
                .await;
            match cleared {
                Ok(cleared) if cleared.matched_count == 1 => {
                    tracing::info!("index reconcile: index_id={index_id} done");
                }
                Ok(_) => tracing::info!(
                    "index reconcile: index_id={index_id} claim lost before the mark was cleared"
                ),
                Err(e) => {
                    tracing::warn!("index reconcile: index_id={index_id}: clear failed: {e}")
                }
            }
        }
        Err(e) => tracing::warn!("index reconcile: index_id={index_id} failed: {e}"),
    }
}

/// Whether the pass of `row`, first seen at `seen`, may run at `now`.
pub(crate) fn reconcile_is_due(
    row: &Document,
    seen: std::time::Instant,
    now: std::time::Instant,
) -> bool {
    row.get_str("index_status") == Ok("ACTIVE")
        && now.saturating_duration_since(seen) >= RECONCILE_DELAY
}
