// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared post-read processing for Query and Scan operations.
//!
//! Both operations read from storage in chunks and apply the same filter,
//! project, and page-budget pipeline to each item as it arrives, stopping the
//! read when the page is full. This module holds that shared logic.

use std::collections::{HashMap, HashSet};

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    Expr, ExpressionMaps, PathElement, Projection, evaluate_condition, validate_unused_attributes,
};
use extenddb_core::types::{
    IndexInfo, Item, KeySchemaElement, Select, extract_key, item_size_bytes,
};
use extenddb_storage::{BoxedFuture, ReadRow, ReadRowsResult};

use crate::create_table::storage_err_to_dynamo;
use crate::index_helpers::apply_index_projection;

/// Reject `ExpressionAttributeNames` entries the projection never references.
///
/// Mirrors the unused-attribute check Query and Scan run via
/// `validate_unused_attributes`, narrowed to read handlers that accept only a
/// projection (`GetItem`, `BatchGetItem`). `names` is the raw request map with
/// keys still carrying their `#` prefix. The caller passes this only for a
/// user-supplied `ProjectionExpression`. Desugared `AttributesToGet` uses
/// synthetic placeholders, so it is not checked here; duplicate
/// `AttributesToGet` entries are currently accepted (a divergence from
/// Amazon DynamoDB, tracked separately).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when a declared name is unused.
pub fn validate_projection_unused_names(
    names: Option<&HashMap<String, String>>,
    projection: &[Vec<PathElement>],
) -> Result<(), DynamoDbError> {
    let Some(names) = names.filter(|m| !m.is_empty()) else {
        return Ok(());
    };
    let mut used_names: HashSet<String> = HashSet::new();
    for path in projection {
        for el in path {
            if let PathElement::Attribute(name) = el
                && let Some(stripped) = name.strip_prefix('#')
            {
                used_names.insert(stripped.to_owned());
            }
        }
    }
    validate_unused_attributes(
        names,
        &HashMap::new(),
        &[],
        &[],
        &used_names,
        &HashSet::new(),
    )
}

/// Refuse an empty `AttributesToGet` name with `Empty attribute name`, as the
/// service does (measured 2026-12-28, us-east-1). A JSON null element reaches
/// here as an empty name. The service walks the list in order, and a name
/// written twice ahead of the empty one gets its duplicate text instead
/// (`["a", "a", ""]`). ExtendDB does not refuse a duplicate name yet (#1852),
/// so such a list is left as it was.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for an empty name.
pub(crate) fn validate_attributes_to_get_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
) -> Result<(), DynamoDbError> {
    let mut seen = HashSet::new();
    for name in names {
        if name.is_empty() {
            return Err(DynamoDbError::ValidationException(
                "Empty attribute name".to_owned(),
            ));
        }
        if !seen.insert(name) {
            return Ok(());
        }
    }
    Ok(())
}

/// Result of the post-read processing pipeline.
#[derive(Debug)]
pub struct PostReadResult {
    pub items: Option<Vec<Item>>,
    pub count: i64,
    pub scanned_count: i64,
    pub last_evaluated_key: Option<Item>,
}

/// The `DynamoDB` page budget of 1 MB. A Query or Scan page ends on the item
/// that brings the bytes it has evaluated to [`PAGE_END_BYTES`].
pub const PAGE_BYTE_BUDGET: usize = 1_048_576;

/// The evaluated bytes at which a page ends, on the item that reaches them.
/// The service ends the page on the item that reaches 1,048,575 or 1,048,576
/// bytes. Between about 1,024 and 256 bytes below 1 MB it ends on that item
/// on some requests and on the next item on others (measured 2026-12-23).
/// shortcut: 512 bytes is the middle of that range; revisit when a stable rule is measured.
pub const PAGE_END_BYTES: usize = PAGE_BYTE_BUDGET - 512;

/// Items requested from storage on the first chunk of a page.
const FIRST_CHUNK: i64 = 128;
/// Bounds on later chunk sizes. The lower bound keeps round trips reasonable
/// for tiny items; the upper bound caps the memory one chunk can hold when
/// the items after the estimate are far larger than the items before it
/// (1,024 items of the 400 KB maximum is 400 MB, against a whole table
/// before this change).
const MIN_CHUNK: i64 = 32;
const MAX_CHUNK: i64 = 1024;

/// The inputs to the post-read pipeline that stay fixed across the chunks of
/// one page.
pub struct PostRead<'a> {
    pub filter: Option<&'a Expr>,
    pub projection: Option<&'a Projection>,
    pub maps: &'a ExpressionMaps,
    /// Key schema used for `LastEvaluatedKey` and for the chunk cursor: the
    /// base key, plus the index key on an index read.
    pub lek_key_schema: &'a [KeySchemaElement],
    pub select: Option<&'a Select>,
    /// Whether a page that ends at the byte budget always carries a
    /// `LastEvaluatedKey` (a Scan) or only when more data may follow (a Query).
    pub key_at_budget: bool,
    pub index_proj: Option<&'a IndexInfo>,
    pub base_key_schema: &'a [KeySchemaElement],
}

/// A page of a Query or Scan, plus the bytes that were evaluated to build it
/// (the basis for `ConsumedCapacity`).
#[derive(Debug)]
pub struct PageReadResult {
    pub post: PostReadResult,
    pub evaluated_bytes: usize,
}

/// Applies `FilterExpression`, `ProjectionExpression`, `Select`, and the page
/// byte budget to items one at a time, so the caller can stop reading from
/// storage as soon as the page is full.
struct PostReadAccumulator<'a> {
    post: &'a PostRead<'a>,
    is_count: bool,
    scanned_count: i64,
    filtered_count: i64,
    evaluated_bytes: usize,
    result_items: Vec<Item>,
    last_processed_key: Option<Item>,
}

impl<'a> PostReadAccumulator<'a> {
    fn new(post: &'a PostRead<'a>) -> Self {
        Self {
            post,
            is_count: matches!(post.select, Some(Select::Count)),
            scanned_count: 0,
            filtered_count: 0,
            evaluated_bytes: 0,
            result_items: Vec::new(),
            last_processed_key: None,
        }
    }

    /// Evaluate `item`, including the item that brings the page to
    /// [`PAGE_END_BYTES`]: the service keeps that item and ends the page on
    /// it (measured 2026-12-18). The budget applies to evaluated bytes whether or not the
    /// item passes the filter: a page whose items all fail the filter still
    /// ends at the budget, with `Count` 0 and a `LastEvaluatedKey`, as the
    /// service does.
    fn push(&mut self, item: &Item) -> Result<(), DynamoDbError> {
        self.evaluated_bytes += item_size_bytes(item);
        self.scanned_count += 1;
        self.last_processed_key = Some(extract_key(item, self.post.lek_key_schema));

        if let Some(filter_expr) = self.post.filter {
            let passed = evaluate_condition(filter_expr, item, self.post.maps).map_err(|e| {
                let msg = e.to_string();
                if msg.starts_with("Invalid ") {
                    DynamoDbError::ValidationException(msg)
                } else {
                    DynamoDbError::ValidationException(format!("Invalid FilterExpression: {msg}"))
                }
            })?;
            if !passed {
                return Ok(());
            }
        }

        self.filtered_count += 1;

        if !self.is_count {
            let projected = if let Some(proj) = self.post.projection {
                proj.apply(item)
            } else if let Some(idx) = self.post.index_proj {
                apply_index_projection(item, idx, self.post.base_key_schema)
            } else {
                item.clone()
            };
            self.result_items.push(projected);
        }
        Ok(())
    }

    /// Items to request next so the remaining budget fills in one round trip,
    /// estimated from the average size of the items evaluated so far.
    fn next_chunk(&self) -> i64 {
        if self.scanned_count == 0 {
            return FIRST_CHUNK;
        }
        let avg = (self.evaluated_bytes / usize::try_from(self.scanned_count).unwrap_or(1)).max(1);
        let remaining = PAGE_BYTE_BUDGET.saturating_sub(self.evaluated_bytes);
        // One extra so the read that fills the budget also learns whether
        // more data exists, and an eighth of slack for size variance.
        let want = remaining / avg + 1;
        i64::try_from(want + want / 8)
            .unwrap_or(MAX_CHUNK)
            .clamp(MIN_CHUNK, MAX_CHUNK)
    }

    /// Close the page. `more` says whether data may remain after the last
    /// evaluated item; when it does, that item's key is the `LastEvaluatedKey`.
    fn finish(self, more: bool) -> PageReadResult {
        let count = if self.is_count {
            self.filtered_count
        } else {
            i64::try_from(self.result_items.len()).unwrap_or(i64::MAX)
        };
        PageReadResult {
            post: PostReadResult {
                items: if self.is_count {
                    None
                } else {
                    Some(self.result_items)
                },
                count,
                scanned_count: self.scanned_count,
                last_evaluated_key: if more { self.last_processed_key } else { None },
            },
            evaluated_bytes: self.evaluated_bytes,
        }
    }
}

/// Read one page of a Query or Scan from storage in chunks.
///
/// `fetch(cursor, count)` performs the storage read for up to `count` items
/// after `cursor` (a full `LastEvaluatedKey`-shaped key, or `None` for the
/// start) and returns the rows with the storage layer's own
/// `LastEvaluatedKey`, which is `Some` when more rows exist past the chunk.
/// A [`ReadRow::Held`] key holds no committed item: the page passes over it,
/// counts it in neither `Count` nor `ScannedCount` nor the `Limit`, and goes
/// on from it (see [`extenddb_storage::read_rows`]).
///
/// The page ends on the item that brings it to [`PAGE_END_BYTES`], when
/// `limit` items have been evaluated (always with a `LastEvaluatedKey`, as the
/// service does), or when storage is exhausted. Storage is
/// asked for at most one chunk beyond what the page needs, so the memory and
/// time of a page depend on the page, not on the size of the table or
/// partition behind it.
///
/// # Errors
///
/// Returns the storage error mapped through `storage_err_to_dynamo`, a
/// `ValidationException` from `FilterExpression` evaluation, or an
/// `InternalServerError` when storage returns a page that does not advance
/// the cursor (which would otherwise loop).
pub async fn read_page<'s, F>(
    limit: Option<i64>,
    exclusive_start_key: Option<&Item>,
    post: &PostRead<'_>,
    mut fetch: F,
) -> Result<PageReadResult, DynamoDbError>
where
    F: FnMut(Option<&Item>, i64) -> BoxedFuture<'s, ReadRowsResult>,
{
    let mut acc = PostReadAccumulator::new(post);
    let mut cursor: Option<Item> = exclusive_start_key.cloned();
    // Held rows this page passed over. They take no unit of the Limit, so
    // each fetch under a Limit also asks for as many rows as were held
    // before it: a run of held keys then costs a number of fetches that
    // grows with its logarithm, not with its length.
    let mut held_seen: i64 = 0;

    loop {
        let want = match limit {
            Some(l) => acc
                .next_chunk()
                .min(l - acc.scanned_count + held_seen)
                .max(1),
            None => acc.next_chunk(),
        };
        let (rows, storage_lek) = fetch(cursor.as_ref(), want)
            .await
            .map_err(storage_err_to_dynamo)?;

        for (at, row) in rows.iter().enumerate() {
            // A backend that returns more than it was asked for must not push
            // the page past Limit.
            if limit.is_some_and(|l| acc.scanned_count >= l) {
                return Ok(acc.finish(true));
            }
            match row {
                ReadRow::Item(item) => {
                    acc.push(item)?;
                    if acc.evaluated_bytes >= PAGE_END_BYTES {
                        // A Query returns a key only when data may follow the
                        // crossing item; a Scan always does (measured
                        // 2026-12-18).
                        let more = post.key_at_budget
                            || at + 1 < rows.len()
                            || storage_lek.is_some()
                            || limit.is_some_and(|l| acc.scanned_count >= l);
                        return Ok(acc.finish(more));
                    }
                }
                ReadRow::Held(_) => held_seen += 1,
            }
        }

        // Reaching Limit ends the page with a LastEvaluatedKey whether or not
        // storage reports more: the service stops at Limit without looking
        // past it (measured 2026-09-16: Limit 5 over exactly 5 items returns
        // a key, and the next page is empty with none).
        if limit.is_some_and(|l| acc.scanned_count >= l) {
            return Ok(acc.finish(true));
        }
        if storage_lek.is_none() {
            return Ok(acc.finish(false));
        }
        // Every fetched item was evaluated and storage has more: continue
        // from the last one, addressed the way a client would address it. A
        // page that does not move the cursor (empty, or the same key again)
        // would loop forever, so it is an error rather than a retry.
        let next = rows.last().map(|row| match row {
            ReadRow::Item(item) | ReadRow::Held(item) => extract_key(item, post.lek_key_schema),
        });
        if next.is_none() || next == cursor {
            return Err(DynamoDbError::InternalServerError(
                "storage returned a page that did not advance the read cursor".to_owned(),
            ));
        }
        cursor = next;
    }
}

#[cfg(test)]
#[path = "read_helpers_held_tests.rs"]
mod held_tests;

#[cfg(test)]
#[path = "read_helpers_tests.rs"]
mod tests;
