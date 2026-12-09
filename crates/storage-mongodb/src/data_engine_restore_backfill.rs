// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The index rows of one restore backfill batch, written in bulk.
//!
//! A restore target stays CREATING, and answers no read or write, until the
//! backfill worker has filled every index from the loaded base collection and
//! flipped the table ACTIVE. Nothing else writes the target's index
//! collections in that window, so a restore backfill needs neither the live
//! backfill's per-item claim transaction nor a write per item. A batch's rows
//! are buffered as encoded documents and sent as one unordered `insert_many`
//! at the end of the batch; the driver splits one call by the server's
//! message and write-batch bounds.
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
//! writes the base collection while the target is CREATING. So a row the
//! server refuses as a duplicate key already holds what this run computed:
//! an earlier attempt of the same batch wrote it before a restart (the
//! worker persists its cursor only after a batch completes), or another
//! server's worker wrote it while running the same job. Duplicates count as
//! written, and a rerun of a batch is one insert. Rows are never deleted
//! here.
//!
//! A second server that is still running a batch of the job after the table
//! went ACTIVE can insert a row that a live write has since removed or moved,
//! as the per-row upsert before this module could. Nothing fences a backfill
//! job against such a server; that is a separate issue (#1815).

use bson::{Document, RawDocumentBuf};
use extenddb_core::types::Item;
use extenddb_storage::error::StorageError;

use super::{GsiBackfillContext, project_item};
use crate::data::index_document;
use crate::restore_engine::DUPLICATE_KEY;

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
pub(super) struct RestoreRows {
    coll: mongodb::Collection<RawDocumentBuf>,
    rows: Vec<RawDocumentBuf>,
}

impl RestoreRows {
    pub(super) fn new(db: &mongodb::Database, collection: &str) -> Self {
        Self {
            coll: db.collection(collection),
            rows: Vec::new(),
        }
    }

    /// Buffer `row`, encoded.
    pub(super) fn push(&mut self, row: Document) -> Result<(), StorageError> {
        self.rows
            .push(RawDocumentBuf::from_document(&row).map_err(internal)?);
        Ok(())
    }

    /// Write the buffered rows in one unordered `insert_many`. A row the
    /// server refuses as a duplicate key is already there (module doc) and
    /// counts as written. Any other write error, and a write concern error,
    /// is returned; the worker then leaves the batch's cursor where it was
    /// and runs the batch again on its next cycle.
    pub(super) async fn flush(&mut self) -> Result<(), StorageError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let result = self.coll.insert_many(&self.rows).ordered(false).await;
        self.rows.clear();
        let Err(error) = result else {
            return Ok(());
        };
        match &*error.kind {
            mongodb::error::ErrorKind::InsertMany(failure)
                if failure.write_concern_error.is_none()
                    && failure
                        .write_errors
                        .as_ref()
                        .is_some_and(|errors| errors.iter().all(|e| e.code == DUPLICATE_KEY)) =>
            {
                Ok(())
            }
            _ => Err(internal(error)),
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
