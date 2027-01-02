// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The error of an unconditional write of a missing item whose every attempt
//! hit the `_id_` unique index.
//!
//! The write's filter names the key fields (`pk`, plus `sk_*` on a table with
//! a sort key), and the document it inserts has the key text as its `_id`. A
//! duplicate key on `_id` therefore has two causes. Another writer created the
//! same item first, and the next attempt finds it: that is the create race,
//! and a retry clears it. Or a document holds the `_id` under other key
//! fields: no retry clears that, because the filter never finds the document
//! and every insert meets it.

use bson::{Bson, Document, doc};
use extenddb_storage::error::StorageError;

use crate::data::stored::StoredDoc;

/// The error when `attempts` attempts of `operation` on the item whose `_id`
/// is `id` and whose key filter is `key_filter` each met a duplicate key on
/// `_id`. No attempt wrote.
///
/// When a document still holds `id` under key fields other than
/// `key_filter`'s, the error is `Internal` and names that document's key
/// fields. Otherwise each attempt lost the create race, and the error is
/// `Transient` (HTTP 503, which the SDKs retry, and a BatchWriteItem request
/// left in `UnprocessedItems`), with the message the `PostgreSQL` backend
/// returns when its own retries of this race run out.
pub(super) async fn create_race_give_up(
    coll: &mongodb::Collection<StoredDoc>,
    id: &Bson,
    key_filter: &Document,
    operation: &str,
    attempts: u32,
) -> StorageError {
    let holder = match coll
        .clone_with_type::<Document>()
        .find_one(doc! { "_id": id.clone() })
        .await
    {
        Ok(holder) => holder,
        Err(e) => return StorageError::Internal(e.to_string()),
    };
    if let Some(holder) = holder
        && key_filter.iter().any(|(k, v)| holder.get(k) != Some(v))
    {
        let held: Document = key_filter
            .keys()
            .filter_map(|k| holder.get(k).map(|v| (k.clone(), v.clone())))
            .collect();
        return StorageError::Internal(format!(
            "{operation} could not create the item: the document with _id {id} holds the key \
             fields {held}, not the item's key fields {key_filter}"
        ));
    }
    StorageError::Transient(format!(
        "{operation} could not create the item after {attempts} attempts: each insert lost the \
         create race to a concurrent writer"
    ))
}
