// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A read of a secondary index that names an attribute the index does not
//! project.
//!
//! Measured on the service in us-east-1 on 2026-12-28 for Query, each request
//! twice:
//!
//! * On a GSI that does not project every attribute, a `ProjectionExpression`
//!   or an `AttributesToGet` that names an attribute the index does not hold
//!   is refused with `Global secondary index <name> does not project [<a>,
//!   <b>]`, the attributes in written order, each once, a path into a map or
//!   list named by the attribute it starts at. It is reported after every
//!   other check of the request, the `ExclusiveStartKey` checks included.
//! * On an LSI that does not project every attribute, `Select`
//!   `ALL_ATTRIBUTES`, or a `ProjectionExpression` or `AttributesToGet` that
//!   names such an attribute (one no item has included), reads the item of
//!   each index entry from the table. The projection is served from that
//!   item. The `Table` arm is charged each item read, rounded up to 4 KB on
//!   its own (one unit a block when strongly consistent, half a unit
//!   otherwise), and at least one block when the read returns no entry.
//!   `TOTAL` gives the sum. An item read counts toward the 1 MB of a page
//!   beside its index entry.
//! * The index arm is charged here as it is without the table read: the
//!   summed bytes of the entries, rounded up to 4 KB. That matches the
//!   service on a `KEYS_ONLY` LSI and on small `INCLUDE` entries. On an
//!   `INCLUDE` LSI with sizeable entries the service charges about one unit
//!   more on the index arm once it reads the table items (for example 5
//!   against 4 for three entries of 5,013 bytes), and no rule found fits
//!   the measurements; docs/differences-from-dynamodb.md lists them.
//! * The table read does not share a snapshot with the index read. An
//!   entry whose item is gone, or now carries other key values, when its
//!   item is read is left out of the page (see
//!   [`read_page_fetching`](crate::read_helpers::read_page_fetching)).
//!
//! A Scan of an index answers the same, measured on the service on
//! 2026-12-28, each request twice, with these differences:
//!
//! * The GSI refusal comes ahead of the `ExclusiveStartKey` checks, the
//!   check that the key belongs to the `Segment` included.
//! * A filter that names an attribute the index does not project is not
//!   refused. It is evaluated on the table item when the page reads the
//!   items and on the index entry when it does not.
//! * The service charges a Scan at least one unit for each storage
//!   partition a page reads, on the `Table` arm as on the index arm. Here a
//!   page is charged at least one block on the `Table` arm, as a Query is.
//!   The two agree on a page that ends inside one partition.
//!
//! The functions take the index, the table key schema and the attribute
//! names a read projects, so a `PartiQL` `SELECT` of an index can use them
//! as Query and Scan do.

use std::collections::BTreeSet;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{ExpressionMaps, PathElement};
use extenddb_core::types::{
    ConsumedCapacity, IndexInfo, IndexType, Item, KeySchemaElement, ProjectionType, QueryInput,
    ReturnConsumedCapacity, Select, TableKeyInfo, extract_key, item_size_bytes,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{BoxedFuture, ReadOptions, ReadRow, StorageEngine};

use crate::capacity_helpers::{page_read_capacity, read_capacity_units};
use crate::read_helpers::PageReadResult;

/// Table items read at a time under one page, so a page of large items holds
/// at most this many item reads beyond the item that ends it.
pub const FETCH_WINDOW: usize = 16;

/// The attributes an index holds (table key, index key and any `INCLUDE`
/// attributes), or `None` when it projects every attribute.
pub fn projected_attributes<'a>(
    info: &'a IndexInfo,
    base_key_schema: &'a [KeySchemaElement],
) -> Option<BTreeSet<&'a str>> {
    if info.projection.projection_type == ProjectionType::All {
        return None;
    }
    let mut held: BTreeSet<&str> = base_key_schema
        .iter()
        .chain(&info.key_schema)
        .map(|k| k.attribute_name.as_str())
        .collect();
    if let Some(non_key) = &info.projection.non_key_attributes {
        held.extend(non_key.iter().map(String::as_str));
    }
    Some(held)
}

/// The names in `names` that `held` does not contain, each once, in the
/// order of `names`.
pub fn unprojected<'a>(
    names: impl IntoIterator<Item = &'a str>,
    held: &BTreeSet<&str>,
) -> Vec<&'a str> {
    let mut missing: Vec<&str> = Vec::new();
    for name in names {
        if !held.contains(name) && !missing.contains(&name) {
            missing.push(name);
        }
    }
    missing
}

/// The attribute each of `paths` starts at, `#name` references resolved
/// through `maps` or the names of a desugared `AttributesToGet`, in written
/// order. A reference neither defines is left as written; the projection
/// compile has refused it already.
pub fn projection_path_roots(
    paths: &[Vec<PathElement>],
    maps: &ExpressionMaps,
    extra_names: &std::collections::HashMap<String, String>,
) -> Vec<String> {
    paths
        .iter()
        .filter_map(|path| match path.first() {
            Some(PathElement::Attribute(name)) => Some(match name.strip_prefix('#') {
                Some(stripped) => maps
                    .names
                    .get(stripped)
                    .or_else(|| extra_names.get(name))
                    .cloned()
                    .unwrap_or_else(|| name.clone()),
                None => name.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// Refuse a read of the GSI `info` whose projection names an attribute the
/// index does not project. `projected` are the attribute names of the
/// request's `ProjectionExpression` or `AttributesToGet` (see
/// [`projection_path_roots`]).
///
/// # Errors
///
/// Returns the service's `ValidationException` naming the index and the
/// attributes it does not project.
pub fn refuse_unprojected_gsi_read(
    info: &IndexInfo,
    base_key_schema: &[KeySchemaElement],
    projected: &[String],
) -> Result<(), DynamoDbError> {
    if info.index_type != IndexType::Gsi {
        return Ok(());
    }
    let Some(held) = projected_attributes(info, base_key_schema) else {
        return Ok(());
    };
    let missing = unprojected(projected.iter().map(String::as_str), &held);
    if missing.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: Global secondary index {} does not \
         project [{}]",
        info.index_name,
        missing.join(", ")
    )))
}

/// Whether a read of the LSI `info` reads each entry's item from the table:
/// `Select` `ALL_ATTRIBUTES`, or a projection (`projected`, as for
/// [`refuse_unprojected_gsi_read`]) that names an attribute the index does
/// not project.
pub fn reads_table_items(
    info: &IndexInfo,
    base_key_schema: &[KeySchemaElement],
    select: Option<&Select>,
    projected: &[String],
) -> bool {
    if info.index_type != IndexType::Lsi {
        return false;
    }
    let Some(held) = projected_attributes(info, base_key_schema) else {
        return false;
    };
    matches!(select, Some(Select::AllAttributes))
        || !unprojected(projected.iter().map(String::as_str), &held).is_empty()
}

/// The projection checks of a read of `index`: refuse an attribute a GSI
/// does not project ([`refuse_unprojected_gsi_read`]), and say whether an
/// LSI read reads the table items ([`reads_table_items`]). A read of the
/// table reads no item.
///
/// # Errors
///
/// Returns the GSI refusal.
pub fn check_index_projection(
    index: Option<&IndexInfo>,
    base_key_schema: &[KeySchemaElement],
    select: Option<&Select>,
    projected: &[String],
) -> Result<bool, DynamoDbError> {
    let Some(info) = index else {
        return Ok(false);
    };
    refuse_unprojected_gsi_read(info, base_key_schema, projected)?;
    Ok(reads_table_items(info, base_key_schema, select, projected))
}

/// The table item reads of a Query: the GSI refusal and the LSI decision of
/// [`check_index_projection`] for `index`, then a [`TableItemFetch`] with the
/// Query's `ConsistentRead` when the read needs the items. The service makes
/// the refusal after the `Select` `ALL_ATTRIBUTES` index check (measured
/// 2026-12-28).
///
/// # Errors
///
/// Returns the GSI refusal.
pub fn query_table_items<'a>(
    ctx: &'a crate::OperationContext,
    key_info: &'a TableKeyInfo,
    index: Option<&IndexInfo>,
    input: &QueryInput,
    projected: &[String],
) -> Result<Option<TableItemFetch<'a>>, DynamoDbError> {
    index_table_items(
        ctx,
        key_info,
        index,
        input.select.as_ref(),
        input.consistent_read == Some(true),
        projected,
    )
}

/// The table item reads of a Query or a Scan of `index` (see
/// [`query_table_items`]): the GSI refusal, then a [`TableItemFetch`] with
/// the read's consistency (`strongly_consistent`) when it needs the items.
///
/// # Errors
///
/// Returns the GSI refusal.
pub fn index_table_items<'a>(
    ctx: &'a crate::OperationContext,
    key_info: &'a TableKeyInfo,
    index: Option<&IndexInfo>,
    select: Option<&Select>,
    strongly_consistent: bool,
    projected: &[String],
) -> Result<Option<TableItemFetch<'a>>, DynamoDbError> {
    let reads = check_index_projection(index, &key_info.key_schema, select, projected)?;
    Ok(reads.then(|| TableItemFetch {
        storage: ctx.storage.as_ref(),
        key_info,
        opts: ReadOptions::new(strongly_consistent),
    }))
}

/// The read units and `ConsumedCapacity` of a Query `page` of `index`: the
/// units of the rows read, plus, when the page read the table items
/// (`fetched`), their units on the `Table` arm (see [`add_table_read`]).
#[must_use]
pub fn query_page_capacity(
    input: &QueryInput,
    index: Option<&IndexInfo>,
    page: &PageReadResult,
    fetched: bool,
) -> (f64, Option<ConsumedCapacity>) {
    index_page_capacity(
        input.return_consumed_capacity,
        &input.table_name,
        input.consistent_read == Some(true),
        index,
        page,
        fetched,
    )
}

/// The read units and `ConsumedCapacity` of a Query or Scan `page` of
/// `index` (see [`query_page_capacity`]).
#[must_use]
pub fn index_page_capacity(
    rcc: ReturnConsumedCapacity,
    table_name: &str,
    strongly_consistent: bool,
    index: Option<&IndexInfo>,
    page: &PageReadResult,
    fetched: bool,
) -> (f64, Option<ConsumedCapacity>) {
    let rows = read_capacity_units(page.evaluated_bytes, strongly_consistent);
    let mut capacity = page_read_capacity(rcc, table_name, index, rows);
    let blocks = fetched.then_some(page.table_item_blocks);
    let table = add_table_read(capacity.as_mut(), blocks, strongly_consistent);
    (rows + table, capacity)
}

/// The table items behind index entries, for [`read_page_fetching`].
///
/// [`read_page_fetching`]: crate::read_helpers::read_page_fetching
pub trait TableItems: Sync {
    /// The table item of each of `rows`, in order: `None` for a held key and
    /// for an entry whose item is gone.
    fn fetch<'a>(&'a self, rows: &'a [ReadRow]) -> BoxedFuture<'a, FetchedItems>;
}

/// The answer of [`TableItems::fetch`].
pub type FetchedItems = Result<Vec<Option<Item>>, StorageError>;

/// Reads the table item behind each index entry of a page, with the
/// consistency of the read of the index.
pub struct TableItemFetch<'a> {
    pub storage: &'a dyn StorageEngine,
    /// The table's key info; its key schema addresses each item.
    pub key_info: &'a TableKeyInfo,
    pub opts: ReadOptions,
}

impl TableItems for TableItemFetch<'_> {
    /// The reads run concurrently; the first storage error is returned.
    fn fetch<'a>(&'a self, rows: &'a [ReadRow]) -> BoxedFuture<'a, FetchedItems> {
        Box::pin(async move {
            let reads = rows.iter().map(|row| async move {
                match row {
                    ReadRow::Item(entry) => {
                        let key = extract_key(entry, &self.key_info.key_schema);
                        self.storage.get_item(self.key_info, &key, self.opts).await
                    }
                    ReadRow::Held(_) => Ok(None),
                }
            });
            futures::future::try_join_all(reads).await
        })
    }
}

/// The 4 KB blocks a read of `item` is charged on the table arm.
#[must_use]
pub fn table_item_blocks(item: Option<&Item>) -> u64 {
    item.map_or(0, |item| item_size_bytes(item).div_ceil(4096) as u64)
}

/// The units of the table items a page read: `blocks` (see
/// [`table_item_blocks`]), at least one, a unit each when strongly
/// consistent and half a unit otherwise.
#[must_use]
#[allow(clippy::cast_precision_loss)] // a page holds well under 2^52 blocks
pub fn table_read_units(blocks: u64, strongly_consistent: bool) -> f64 {
    let full = blocks.max(1) as f64;
    if strongly_consistent {
        full
    } else {
        full * 0.5
    }
}

/// Add the units of the table items a page read (`blocks`, `None` when it
/// read none; see [`table_read_units`]) to the `Table` arm and the total of
/// `capacity`, and return them.
pub fn add_table_read(
    capacity: Option<&mut ConsumedCapacity>,
    blocks: Option<u64>,
    strongly_consistent: bool,
) -> f64 {
    let Some(blocks) = blocks else {
        return 0.0;
    };
    let units = table_read_units(blocks, strongly_consistent);
    if let Some(capacity) = capacity {
        capacity.capacity_units += units;
        if let Some(table) = capacity.table.as_mut() {
            table.capacity_units += units;
        }
    }
    units
}

#[cfg(test)]
#[path = "index_fetch_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "index_fetch_query_tests.rs"]
mod query_tests;

#[cfg(test)]
#[path = "index_fetch_scan_tests.rs"]
mod scan_tests;
