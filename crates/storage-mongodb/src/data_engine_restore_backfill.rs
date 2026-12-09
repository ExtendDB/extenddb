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
//! message and write-batch bounds. A restore batch's read of base documents
//! ends at [`BATCH_BYTES`] of encoded documents as well as at the batch's
//! document count. The batch holds its documents encoded and decodes one at
//! a time while it converts it, so a job holds about that much of encoded
//! documents, encoded rows about as large and the driver's buffers, whatever
//! the item size: about five times [`BATCH_BYTES`] at most for a full batch. The batch's loops yield to the runtime every
//! [`PACE`] documents, so the conversion does not hold a runtime thread for a
//! whole batch.
//!
//! A row's `_id` is its index key and base key ([`index_document`]), so a row
//! already present is the same row: one an earlier attempt of the same batch
//! wrote before a restart (the worker persists its cursor only after a batch
//! completes), or one another server's worker wrote while it ran the same job.
//! The server refuses such a row with a duplicate key, and the row present is
//! replaced by `_id`. The replace does not insert: the duplicate key showed
//! the row was there, nothing removes a row while the target is CREATING, so
//! a row gone by the replace was removed after the table went ACTIVE (a live
//! write that moved the item's index key) and must not be re-created. Rows
//! are never deleted here, so a second worker on the same job cannot remove a
//! row the first has written.
//!
//! Before this module each restored row was its own upserting `replace_one`,
//! one round trip and one majority-acknowledged write per row: at 100,000
//! items on a one-node replica set, 123 to 146 s for a GSI over 50,000 items
//! and another 80 to 82 s for an LSI over 33,334.

use bson::{Bson, Document, RawDocumentBuf, doc};
use extenddb_core::types::Item;
use extenddb_storage::error::StorageError;

use super::{GsiBackfillContext, project_item};
use crate::data::index_document;

/// The server's duplicate-key error code.
const DUPLICATE_KEY: i32 = 11000;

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
    ids: Vec<Bson>,
}

impl RestoreRows {
    pub(super) fn new(db: &mongodb::Database, collection: &str) -> Self {
        Self {
            coll: db.collection(collection),
            rows: Vec::new(),
            ids: Vec::new(),
        }
    }

    /// Buffer `row`, encoded.
    pub(super) fn push(&mut self, row: Document) -> Result<(), StorageError> {
        let id = row.get("_id").cloned().unwrap_or(Bson::Null);
        self.rows
            .push(RawDocumentBuf::from_document(&row).map_err(internal)?);
        self.ids.push(id);
        Ok(())
    }

    /// Write the buffered rows: one unordered `insert_many`, then a replace
    /// by `_id` of each row the server refused as a duplicate key
    /// ([`replace_present`]). Any other
    /// write error, and a write concern error, is returned; the worker then
    /// leaves the batch's cursor where it was and runs the batch again on its
    /// next cycle.
    pub(super) async fn flush(&mut self) -> Result<(), StorageError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let result = self.coll.insert_many(&self.rows).ordered(false).await;
        let rows = std::mem::take(&mut self.rows);
        let ids = std::mem::take(&mut self.ids);
        let error = match result {
            Ok(_) => return Ok(()),
            Err(error) => error,
        };
        let duplicates: Vec<usize> = match &*error.kind {
            mongodb::error::ErrorKind::InsertMany(failure)
                if failure.write_concern_error.is_none()
                    && failure
                        .write_errors
                        .as_ref()
                        .is_some_and(|errors| errors.iter().all(|e| e.code == DUPLICATE_KEY)) =>
            {
                failure
                    .write_errors
                    .iter()
                    .flatten()
                    .map(|e| e.index)
                    .collect()
            }
            _ => return Err(internal(error)),
        };
        replace_present(&self.coll, &rows, &ids, &duplicates).await
    }
}

/// Replace by `_id` each row of `rows` that `indices` names, without
/// inserting one that is no longer there (module doc).
async fn replace_present(
    coll: &mongodb::Collection<RawDocumentBuf>,
    rows: &[RawDocumentBuf],
    ids: &[Bson],
    indices: &[usize],
) -> Result<(), StorageError> {
    for &index in indices {
        let (Some(row), Some(id)) = (rows.get(index), ids.get(index)) else {
            return Err(internal(format!(
                "restore index rows: the server named row {index} of {}",
                rows.len()
            )));
        };
        coll.replace_one(doc! { "_id": id }, row)
            .upsert(false)
            .await
            .map_err(internal)?;
    }
    Ok(())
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
