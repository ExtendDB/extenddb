// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The index rows of one restore backfill batch, written in bulk.
//!
//! A restore target stays CREATING, and answers no read or write, until the
//! backfill worker has filled every index from the loaded base collection and
//! flipped the table ACTIVE. Nothing else writes the target's index
//! collections in that window, so a restore backfill needs neither the live
//! backfill's per-item claim transaction nor a write per item. A batch's rows
//! are buffered as encoded documents and sent as one `insert_many` at the
//! end of the batch, in the batch's transaction (below); the driver splits
//! one call by the server's message and write-batch bounds.
//!
//! A restore batch's read of base documents ends at [`BATCH_BYTES`] of
//! encoded documents as well as at the batch's document count. The batch
//! holds its documents encoded and decodes one at a time while it converts
//! it, so a job holds about that much of encoded documents, encoded rows
//! about as large and the driver's buffers, whatever the item size: a full
//! batch of items of many small maps allocated 5.7 times [`BATCH_BYTES`]. The batch's
//! loops yield to the runtime every [`PACE`] documents, so the conversion
//! does not hold a runtime thread for a whole batch.
//!
//! A row's `_id` is its index key and base key ([`index_document`]), and the
//! row is computed from the base item and the key schemas alone, and nothing
//! writes the base collection while the target is CREATING. So a row already
//! present holds what this run computed: an earlier attempt of the same
//! batch wrote it before a restart (the worker persists its cursor only
//! after a batch completes), or another server's worker wrote it while
//! running the same job. Present rows are not written again, and a rerun of
//! a batch is at most one insert, of the rows missing. Rows are never deleted here.
//!
//! Nothing leases a job to one server, so two servers on one catalog can run
//! the same job. One whose batch is delayed (a paused process, a slow
//! network) past the moment the other server turned the index and the table
//! ACTIVE would insert rows it computed from items a client has since
//! changed: the row for an item's old index key, which nothing removes. So a
//! batch's rows go in one transaction whose last statement before the
//! commit increments `restore_batches` on the index's catalog document,
//! filtered on the index being a restore index still CREATING. When the
//! filter matches nothing the index is ACTIVE or gone, and the transaction
//! is aborted, so none of its rows lands. When it matches, the transaction
//! holds that document until it ends: the update that turns the index ACTIVE
//! waits for the commit. An ACTIVE update that commits after the
//! transaction's first statement conflicts with the fence, and the
//! transaction runs again and finds the index ACTIVE. The table turns ACTIVE
//! only after its last index does, so no row of a batch commits after the
//! table is ACTIVE. The fence comes last so that the catalog document is held
//! only from the fence to the commit; the batch's inserted rows are held for
//! the whole transaction, and a second server's transaction writing the same
//! rows conflicts with them and runs again.
//!
//! In the transaction a duplicate key aborts the whole transaction, so the
//! batch first reads which of its rows are present and inserts the others.
//! Two runs of one batch at once write the same rows and the same catalog
//! document, so one of them meets a write conflict on the rows or on the
//! fence (a transient transaction error) and runs again, and its new read
//! finds the rows the other committed.

use std::collections::HashSet;

use bson::{Document, RawDocumentBuf, doc};
use extenddb_core::types::Item;
use extenddb_storage::error::StorageError;

use super::{
    CommitOutcome, GsiBackfillContext, TRANSIENT_RETRY_ATTEMPTS, TxErr, backoff_sleep, project_item,
};
use crate::MongoEngine;
use crate::data::{data_collection_name, index_document};

/// Encoded bytes of base documents that end a restore batch's read.
pub(super) const BATCH_BYTES: usize = 16 * 1024 * 1024;

/// Documents read or converted between two yields of a restore batch.
const PACE: usize = 16;

/// Yield to the runtime when `restore` and `n` is a multiple of [`PACE`].
pub(super) async fn pace(restore: bool, n: usize) {
    if restore && n > 0 && n.is_multiple_of(PACE) {
        tokio::task::yield_now().await;
    }
}

fn internal(e: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(e.to_string())
}

/// The index row of `item`, projected for the index `context` names. A
/// `Validation` error is an item the index cannot hold; the caller skips it,
/// as the live path does.
pub(super) fn restore_index_row(
    context: &GsiBackfillContext<'_>,
    item: &Item,
) -> Result<Document, StorageError> {
    let projected = project_item(
        item,
        context.idx_key_schema,
        &context.key_info.key_schema,
        context.projection,
    );
    index_document(
        &projected,
        context.idx_key_schema,
        &context.key_info.key_schema,
        &context.key_info.attribute_definitions,
    )
}

/// The rows of one restore backfill batch on their way to the index
/// collection (module doc).
pub(super) struct RestoreRows<'a> {
    engine: &'a MongoEngine,
    index_id: &'a str,
    rows: Vec<RawDocumentBuf>,
}

/// What one attempt of a batch's transaction found.
enum Attempt {
    /// The index is a restore index still CREATING; the rows are written.
    Written,
    /// The index is ACTIVE or gone; nothing is written.
    Fenced,
}

impl<'a> RestoreRows<'a> {
    pub(super) fn new(engine: &'a MongoEngine, index_id: &'a str) -> Self {
        Self {
            engine,
            index_id,
            rows: Vec::new(),
        }
    }

    /// Buffer `row`, encoded.
    pub(super) fn push(&mut self, row: Document) -> Result<(), StorageError> {
        self.rows
            .push(RawDocumentBuf::from_document(&row).map_err(internal)?);
        Ok(())
    }

    /// Write the buffered rows in one transaction fenced on the index still
    /// being a CREATING restore index (module doc). A row already present
    /// holds what this run computed and is not written again. A batch whose
    /// index is ACTIVE or gone writes nothing and returns `Ok`; the worker's
    /// cursor update then finds the index no longer CREATING and ends the
    /// job. Any other write error, and a write concern error, is returned;
    /// the worker then leaves the batch's cursor where it was and runs the
    /// batch again on its next cycle.
    pub(super) async fn flush(&mut self) -> Result<(), StorageError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.rows);
        let engine = self.engine;
        let write_concern = engine
            .data_db
            .write_concern()
            .cloned()
            .unwrap_or_else(|| crate::majority_write_concern(None));
        let options = mongodb::options::TransactionOptions::builder()
            .read_concern(engine.transaction_read_concern())
            .write_concern(write_concern)
            .build();
        let mut session = engine.client.start_session().await.map_err(internal)?;
        for attempt in 0..TRANSIENT_RETRY_ATTEMPTS {
            session
                .start_transaction()
                .with_options(options.clone())
                .await
                .map_err(internal)?;
            match self.attempt(&mut session, &rows).await {
                Ok(Attempt::Written) => {
                    match engine.commit_write_transaction(&mut session, None).await? {
                        CommitOutcome::Committed => return Ok(()),
                        CommitOutcome::RerunBody(_) => backoff_sleep(attempt).await,
                    }
                }
                Ok(Attempt::Fenced) => {
                    let _ = session.abort_transaction().await;
                    tracing::info!(
                        index_id = %self.index_id,
                        "GSI backfill: restore batch not written, the index is no longer CREATING"
                    );
                    return Ok(());
                }
                Err(TxErr::Transient(_)) => {
                    let _ = session.abort_transaction().await;
                    backoff_sleep(attempt).await;
                }
                Err(TxErr::Fatal(error)) => {
                    let _ = session.abort_transaction().await;
                    return Err(error);
                }
            }
        }
        Err(StorageError::TransactionConflict(
            "GSI backfill: too many concurrent write conflicts on a restore batch, giving up"
                .to_owned(),
        ))
    }

    /// One attempt of the batch's transaction: the read of the rows present,
    /// the insert of the others, and the fence last, so the catalog document
    /// is held only from the fence to the commit (module doc).
    async fn attempt(
        &self,
        session: &mut mongodb::ClientSession,
        rows: &[RawDocumentBuf],
    ) -> Result<Attempt, TxErr> {
        let coll = self
            .engine
            .data_db
            .collection::<RawDocumentBuf>(&data_collection_name(self.index_id));
        let ids = rows.iter().map(row_id).collect::<Result<Vec<_>, _>>()?;
        let mut present = HashSet::new();
        let mut cursor = coll
            .find(doc! { "_id": { "$in": ids } })
            .projection(doc! { "_id": 1 })
            .session(&mut *session)
            .await?;
        while let Some(found) = cursor.next(&mut *session).await {
            present.insert(id_key(&found?)?);
        }
        drop(cursor);
        test_hold(self.index_id, HoldPoint::Present).await;
        let missing = rows
            .iter()
            .filter_map(|row| match id_key(row) {
                Ok(key) if present.contains(&key) => None,
                Ok(_) => Some(Ok(row)),
                Err(error) => Some(Err(error)),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !missing.is_empty() {
            coll.insert_many(missing)
                .ordered(false)
                .session(&mut *session)
                .await?;
        }

        let fence = self
            .engine
            .catalog_db
            .collection::<Document>("indexes")
            .update_one(
                doc! {
                    "index_id": self.index_id,
                    "index_status": "CREATING",
                    "backfill_mode": "restore",
                },
                doc! { "$inc": { "restore_batches": 1_i64 } },
            )
            .session(&mut *session)
            .await?;
        if fence.matched_count == 0 {
            return Ok(Attempt::Fenced);
        }
        test_hold(self.index_id, HoldPoint::Fenced).await;
        Ok(Attempt::Written)
    }
}

/// The `_id` of an encoded row.
fn row_id(row: &RawDocumentBuf) -> Result<bson::Bson, TxErr> {
    let id = row
        .get("_id")
        .map_err(|e| TxErr::Fatal(internal(e)))?
        .ok_or_else(|| TxErr::Fatal(internal("restore index row without _id")))?;
    bson::Bson::try_from(id.to_raw_bson()).map_err(|e| TxErr::Fatal(internal(e)))
}

/// The encoded `_id` of `row`, which compares rows by their stored key.
fn id_key(row: &RawDocumentBuf) -> Result<Vec<u8>, TxErr> {
    let id = row
        .get("_id")
        .map_err(|e| TxErr::Fatal(internal(e)))?
        .ok_or_else(|| TxErr::Fatal(internal("restore index row without _id")))?;
    let mut key = RawDocumentBuf::new();
    key.append("_id", id.to_raw_bson());
    Ok(key.into_bytes())
}

/// Where a test holds a batch ([`test_hold`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HoldPoint {
    /// After the batch's read of base documents, before its transaction.
    Read,
    /// In the transaction, after the read of the rows present.
    Present,
    /// In the transaction, after the fence matched, before the commit.
    Fenced,
}

/// Hold a batch of `index_id` at `point`, while a test changes what the
/// batch read or writes beside it (`fence_tests`). Without an armed hold,
/// and outside the crate's tests, nothing waits.
pub(super) async fn test_hold(index_id: &str, point: HoldPoint) {
    #[cfg(test)]
    hold::at(index_id, point).await;
    #[cfg(not(test))]
    let _ = (index_id, point);
}

#[cfg(test)]
pub(super) mod hold {
    use std::sync::Mutex;

    use tokio::sync::oneshot;

    use super::HoldPoint;

    type Armed = (
        String,
        HoldPoint,
        oneshot::Sender<()>,
        oneshot::Receiver<()>,
    );
    static ARMED: Mutex<Vec<Armed>> = Mutex::new(Vec::new());

    /// Arm a hold for the next batch of `index_id` at `point`: the
    /// receiver fires once that batch reaches it, and the batch waits until
    /// the sender is used or dropped.
    pub(crate) fn arm(
        index_id: &str,
        point: HoldPoint,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        ARMED
            .lock()
            .expect("holds")
            .push((index_id.to_owned(), point, reached_tx, release_rx));
        (reached_rx, release_tx)
    }

    pub(super) async fn at(index_id: &str, point: HoldPoint) {
        let armed = {
            let mut holds = ARMED.lock().expect("holds");
            holds
                .iter()
                .position(|(id, at, _, _)| id == index_id && *at == point)
                .map(|at| holds.remove(at))
        };
        if let Some((_, _, reached, release)) = armed {
            let _ = reached.send(());
            let _ = release.await;
        }
    }
}

#[cfg(test)]
#[path = "data_engine_restore_backfill_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "data_engine_restore_backfill_error_tests.rs"]
mod error_tests;

#[cfg(test)]
#[path = "data_engine_restore_backfill_memory_tests.rs"]
mod memory_tests;

#[cfg(test)]
#[path = "data_engine_restore_backfill_fence_tests.rs"]
mod fence_tests;
