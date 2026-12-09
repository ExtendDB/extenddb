// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The rows a Query or Scan read evaluated, for the read paths that count
//! them: an item, or the key of a row that holds no committed item because a
//! transaction holds the key.
//!
//! With a `Limit`, the service counts a key an in-flight TransactWriteItems
//! holds in `ScannedCount` and against the `Limit` without returning it, and
//! can end a page with that key as the `LastEvaluatedKey` (measured
//! 2026-12-09: Query `Limit` 3 answered `Count` 0, `ScannedCount` 3 and the
//! key of an in-flight Put). Without a `Limit` it counted none of them.

use extenddb_core::types::Item;

use crate::error::StorageError;

/// One row a Query or Scan read.
#[derive(Debug, Clone, PartialEq)]
pub enum ReadRow {
    /// A committed item.
    Item(Item),
    /// The key of a row a transaction holds that has no committed item.
    Held(Item),
}

/// The rows of a Query or Scan read, and the key to read on after them.
pub type ReadRowsResult = Result<(Vec<ReadRow>, Option<Item>), StorageError>;

/// The items of `rows`, without the held keys.
#[must_use]
pub fn items_of(rows: Vec<ReadRow>) -> Vec<Item> {
    rows.into_iter()
        .filter_map(|row| match row {
            ReadRow::Item(item) => Some(item),
            ReadRow::Held(_) => None,
        })
        .collect()
}
