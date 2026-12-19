// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Helpers for building `ConsumedCapacity` responses and `ItemCollectionMetrics`.
//!
//! Computes real capacity units based on item sizes and consistency mode.
//! Read CU: `ceil(item_size / 4KB)`, halved for eventually consistent reads.
//! Write CU: `ceil(item_size / 1KB)`.

use std::sync::atomic::AtomicU64;

use extenddb_core::types::{
    ConsumedCapacity, Item, ItemCollectionMetrics, KeySchemaElement, Projection, ProjectionType,
    ReturnConsumedCapacity, ReturnItemCollectionMetrics, TableKeyInfo, VectorIndexKeyInfo,
    attribute_value_size, item_size_bytes,
};

/// Global counter for requests that used approximate consumed capacity.
/// Incremented by engine handlers; read and reset by the background warning task.
pub static CAPACITY_REQUEST_COUNT: AtomicU64 = AtomicU64::new(0);

/// Build a `ConsumedCapacity` for a read operation with real CU, or `None` if not requested.
#[must_use]
pub fn read_capacity(
    rcc: ReturnConsumedCapacity,
    table_name: &str,
    cu: f64,
) -> Option<ConsumedCapacity> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(ConsumedCapacity::read(table_name, cu, indexes))
        }
    }
}

/// Build the `ConsumedCapacity` of a `Query` or `Scan` page, or `None` if not
/// requested. With `INDEXES`, a read of a secondary index puts the units on
/// that index's arm and 0 on the `Table` arm, and the total repeats them. A
/// read of the table, and `TOTAL`, keep the shape of [`read_capacity`].
#[must_use]
pub fn page_read_capacity(
    rcc: ReturnConsumedCapacity,
    table_name: &str,
    index: Option<&extenddb_core::types::IndexInfo>,
    cu: f64,
) -> Option<ConsumedCapacity> {
    match (index, rcc) {
        (Some(info), ReturnConsumedCapacity::Indexes) => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Some(ConsumedCapacity::read_on_index(
                table_name,
                &info.index_name,
                cu,
                info.index_type == extenddb_core::types::IndexType::Gsi,
            ))
        }
        _ => read_capacity(rcc, table_name, cu),
    }
}

/// Build a `ConsumedCapacity` for a write operation with real CU, or `None` if not requested.
#[must_use]
pub fn write_capacity(
    rcc: ReturnConsumedCapacity,
    table_name: &str,
    cu: f64,
) -> Option<ConsumedCapacity> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(ConsumedCapacity::write(table_name, cu, indexes))
        }
    }
}

/// Build a write `ConsumedCapacity` with a per-index breakdown for `INDEXES`
/// mode, or the plain table-level capacity otherwise.
///
/// `base_cu` is the base-table write capacity. `old_item` and `new_item`
/// describe the index transition: inserts provide only the new item, deletes
/// only the old item, and replacements/updates provide both. Index metadata
/// comes from the cached `TableKeyInfo`. The vector indexes named in
/// `allocating` are charged nothing ([`vector_write_charges`]).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn write_capacity_indexed(
    rcc: ReturnConsumedCapacity,
    table_name: &str,
    base_cu: f64,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    charge_unchanged_projection: bool,
    key_info: &TableKeyInfo,
    allocating: &[String],
) -> Option<ConsumedCapacity> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (gsi, lsi) =
                index_write_units(old_item, new_item, charge_unchanged_projection, key_info);
            let breakdown = rcc == ReturnConsumedCapacity::Indexes;
            let vector = vector_write_charges(old_item, new_item, key_info, allocating);
            Some(
                ConsumedCapacity::write_indexed(table_name, base_cu, gsi, lsi, breakdown)
                    .with_vector_writes(vector, breakdown),
            )
        }
    }
}

/// Compute per-GSI and per-LSI write capacity units for an item transition.
///
/// Returns `(gsi_units, lsi_units)` keyed by index name. Sparse-index inserts
/// and deletes are charged from the projection that exists. When both versions
/// project into an index, a changed key is a delete plus an insert. With an
/// unchanged key, an identical projected entry is skipped on every write path
/// (measured: an identical PutItem overwrite reports the table arm alone, the
/// same rule updates and deletes already followed).
///
/// Index metadata is read from the cached `TableKeyInfo`, so no extra catalog
/// round-trip is needed.
#[must_use]
pub fn index_write_units(
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    charge_unchanged_projection: bool,
    key_info: &TableKeyInfo,
) -> (
    std::collections::HashMap<String, f64>,
    std::collections::HashMap<String, f64>,
) {
    let base_keys: Vec<&str> = key_info
        .base_key_schema
        .iter()
        .map(|k| k.attribute_name.as_str())
        .collect();

    let mut gsi = std::collections::HashMap::new();
    for index in &key_info.global_secondary_indexes {
        if let Some(cu) = one_index_write_units(
            old_item,
            new_item,
            charge_unchanged_projection,
            &index.key_schema,
            &base_keys,
            &index.projection,
        ) {
            gsi.insert(index.index_name.clone(), cu);
        }
    }

    let mut lsi = std::collections::HashMap::new();
    for index in &key_info.local_secondary_indexes {
        if let Some(cu) = one_index_write_units(
            old_item,
            new_item,
            charge_unchanged_projection,
            &index.key_schema,
            &base_keys,
            &index.projection,
        ) {
            lsi.insert(index.index_name.clone(), cu);
        }
    }

    (gsi, lsi)
}

/// Per-vector-index `VectorWriteRequestBytes` for an item transition.
///
/// Measured model (2026-08-13, live service): the charge is
/// `max(dimensions * 4 + projected_non_vector_bytes, 1024)`, incurred whenever
/// the PROJECTED index entry changes (which is not the same rule the public
/// docs state), and DOUBLED when the search-schema HASH value changes, because
/// the entry moves partition and is billed as a delete plus an insert. Only an
/// image that has the vector attribute, and the search-schema HASH attribute
/// when the index declares one, is charged: [`in_vector_index`] checks that
/// they are present, not their values (#2373). The charged image is the
/// written one, or the old one for a delete and for a write that takes the
/// item out of the index (measured 2026-12-16: an `UpdateItem` or `PutItem`
/// that removes the search-schema HASH attribute is charged the old image).
///
/// [`in_vector_index`]: extenddb_core::vector_capacity::in_vector_index
///
/// An index named in `allocating` is charged nothing: a write while the index
/// reports `CREATING` with `Backfilling` false carries no `VectorIndexes`
/// member (measured 2026-12-16 and 2026-12-17).
///
/// Returns an empty map when nothing is charged; callers pass the result to
/// [`ConsumedCapacity::with_vector_writes`], which omits empty maps to match
/// the service's omit-rather-than-zero-fill behaviour.
#[must_use]
pub fn vector_write_charges(
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    key_info: &TableKeyInfo,
    allocating: &[String],
) -> Vec<(String, f64)> {
    use extenddb_core::vector_capacity::{
        ProjectedAttributes, in_vector_index, projected_entry_changed,
        search_schema_partition_moved, vector_write_request_bytes,
    };

    let base_keys: Vec<&str> = key_info
        .base_key_schema
        .iter()
        .map(|k| k.attribute_name.as_str())
        .collect();

    let mut charges = Vec::new();
    for vi in &key_info.vector_indexes {
        if allocating.contains(&vi.index_name) {
            continue;
        }
        let search_attrs: Vec<&str> = vi
            .search_schema
            .iter()
            .map(|e| e.attribute_name.as_str())
            .collect();
        // INCLUDE is keys + search schema + the named extras, which the
        // KeysOnly variant's attribute lists express by unioning the extras
        // into the always-projected set.
        let include_extras: Vec<&str> = match vi.projection.projection_type {
            extenddb_core::types::ProjectionType::Include => vi
                .projection
                .non_key_attributes
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(String::as_str)
                .collect(),
            _ => Vec::new(),
        };
        let keys_union: Vec<&str> = base_keys
            .iter()
            .copied()
            .chain(include_extras.iter().copied())
            .collect();
        let projected = match vi.projection.projection_type {
            extenddb_core::types::ProjectionType::All => ProjectedAttributes::All,
            extenddb_core::types::ProjectionType::KeysOnly
            | extenddb_core::types::ProjectionType::Include => ProjectedAttributes::KeysOnly {
                key_attributes: &keys_union,
                search_schema_attributes: &search_attrs,
            },
        };

        if !projected_entry_changed(old_item, new_item, &vi.vector_attribute_name, projected) {
            continue;
        }

        let vector_attr = vi.vector_attribute_name.as_str();
        let hash_attr = vi
            .search_schema
            .iter()
            .find(|e| e.element_type == extenddb_core::types::SearchSchemaElementType::Hash)
            .map(|e| e.attribute_name.as_str());
        // A delete, or a write that takes the item out of the index, charges
        // the old image; everything else the written one.
        let charged_image = match (new_item, old_item) {
            (Some(n), _) if in_vector_index(n, vector_attr, hash_attr) => n,
            (_, Some(o)) if in_vector_index(o, vector_attr, hash_attr) => o,
            _ => continue,
        };
        let mut bytes =
            vector_write_request_bytes(vi.dimensions, charged_image, vector_attr, projected);

        if search_schema_partition_moved(old_item, new_item, hash_attr) {
            bytes *= 2.0;
        }

        charges.push((vi.index_name.clone(), bytes));
    }
    charges
}

/// Write units for one index transition, or `None` when neither item projects
/// into the sparse index.
fn one_index_write_units(
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    charge_unchanged_projection: bool,
    index_key_schema: &[KeySchemaElement],
    base_keys: &[&str],
    projection: &Projection,
) -> Option<f64> {
    let old_projection = old_item
        .and_then(|item| sparse_index_projection(item, index_key_schema, base_keys, projection));
    let new_projection = new_item
        .and_then(|item| sparse_index_projection(item, index_key_schema, base_keys, projection));

    match (old_projection, new_projection) {
        (None, None) => None,
        (Some(projected), None) | (None, Some(projected)) => {
            Some(write_capacity_units(item_size_bytes(&projected)))
        }
        (Some(old_projected), Some(new_projected)) => {
            let same_key = old_item.zip(new_item).is_some_and(|(old, new)| {
                index_key_schema
                    .iter()
                    .all(|key| old.get(&key.attribute_name) == new.get(&key.attribute_name))
            });
            if same_key && !charge_unchanged_projection && old_projected == new_projected {
                return None;
            }

            let old_cu = write_capacity_units(item_size_bytes(&old_projected));
            let new_cu = write_capacity_units(item_size_bytes(&new_projected));
            Some(if same_key {
                old_cu.max(new_cu)
            } else {
                old_cu + new_cu
            })
        }
    }
}

/// Project an item into one index, or return `None` when the item is not a
/// member of the sparse index.
fn sparse_index_projection(
    item: &Item,
    index_key_schema: &[KeySchemaElement],
    base_keys: &[&str],
    projection: &Projection,
) -> Option<Item> {
    if index_key_schema
        .iter()
        .any(|key| !item.contains_key(&key.attribute_name))
    {
        return None;
    }
    Some(project_index_item(
        item,
        index_key_schema,
        base_keys,
        projection,
    ))
}

/// Build the subset of `item` that an index materializes, per its projection.
fn project_index_item(
    item: &Item,
    index_key_schema: &[KeySchemaElement],
    base_keys: &[&str],
    projection: &Projection,
) -> Item {
    match projection.projection_type {
        // ALL projects the entire item.
        ProjectionType::All => item.clone(),
        // KEYS_ONLY and INCLUDE always project index keys + base table keys.
        ProjectionType::KeysOnly | ProjectionType::Include => {
            let mut out = Item::new();
            for ks in index_key_schema {
                if let Some(v) = item.get(&ks.attribute_name) {
                    out.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            for k in base_keys {
                if let Some(v) = item.get(*k) {
                    out.insert((*k).to_owned(), v.clone());
                }
            }
            if projection.projection_type == ProjectionType::Include
                && let Some(non_key) = &projection.non_key_attributes
            {
                for a in non_key {
                    if let Some(v) = item.get(a) {
                        out.insert(a.clone(), v.clone());
                    }
                }
            }
            out
        }
    }
}

/// Build a `Vec<ConsumedCapacity>` for a batch/transaction read, or `None` if not requested.
/// One entry per distinct table name with real CU values.
#[must_use]
pub fn batch_read_capacity<'a>(
    rcc: ReturnConsumedCapacity,
    table_cus: impl Iterator<Item = (&'a str, f64)>,
) -> Option<Vec<ConsumedCapacity>> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(
                table_cus
                    .map(|(t, cu)| ConsumedCapacity::read(t, cu, indexes))
                    .collect(),
            )
        }
    }
}

/// Build a `Vec<ConsumedCapacity>` for a batch/transaction write, or `None` if not requested.
/// One entry per distinct table name with real CU values (base-table aggregate only).
#[must_use]
pub fn batch_write_capacity<'a>(
    rcc: ReturnConsumedCapacity,
    table_cus: impl Iterator<Item = (&'a str, f64)>,
) -> Option<Vec<ConsumedCapacity>> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(
                table_cus
                    .map(|(t, cu)| ConsumedCapacity::write(t, cu, indexes))
                    .collect(),
            )
        }
    }
}

/// Build a `Vec<ConsumedCapacity>` for `TransactGetItems`, or `None` if not requested.
///
/// Transactions differ from single-item/batch reads: real DynamoDB emits the
/// granular `ReadCapacityUnits` sub-field, so this uses `ConsumedCapacity::transact_read`.
#[must_use]
pub fn transact_read_capacity<'a>(
    rcc: ReturnConsumedCapacity,
    table_cus: impl Iterator<Item = (&'a str, f64)>,
) -> Option<Vec<ConsumedCapacity>> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(
                table_cus
                    .map(|(t, cu)| ConsumedCapacity::transact_read(t, cu, indexes))
                    .collect(),
            )
        }
    }
}

/// Write units, or the `VectorWriteRequestBytes` of a vector index, per index
/// name.
pub type IndexUnits = std::collections::HashMap<String, f64>;

/// Sum the index writes of a transaction's members per table: the units of
/// each global and local index, and the bytes of each vector index
/// ([`vector_write_charges`]). `allocating` names, per table, the vector
/// indexes that allocate resources, which are charged nothing.
///
/// Each member is `(table name, table metadata, old image, new image)`; a
/// member that wrote nothing adds nothing: a `Delete` of a missing item has no
/// image, and a `ConditionCheck` has the same item as both images.
#[must_use]
pub fn transact_index_units<'a, S: std::hash::BuildHasher>(
    members: impl Iterator<
        Item = (
            &'a str,
            &'a TableKeyInfo,
            Option<&'a Item>,
            Option<&'a Item>,
        ),
    >,
    allocating: &std::collections::HashMap<&str, Vec<String>, S>,
) -> std::collections::HashMap<&'a str, (IndexUnits, IndexUnits, IndexUnits)> {
    let mut per_table: std::collections::HashMap<&str, (IndexUnits, IndexUnits, IndexUnits)> =
        std::collections::HashMap::new();
    for (table, key_info, old, new) in members {
        let (gsi, lsi) = index_write_units(old, new, false, key_info);
        let (global, local, vector) = per_table.entry(table).or_default();
        for (name, cu) in gsi {
            *global.entry(name).or_default() += cu;
        }
        for (name, cu) in lsi {
            *local.entry(name).or_default() += cu;
        }
        let allocating = allocating.get(table).map(Vec::as_slice).unwrap_or_default();
        for (name, bytes) in vector_write_charges(old, new, key_info, allocating) {
            *vector.entry(name).or_default() += bytes;
        }
    }
    per_table
}

/// Build a `Vec<ConsumedCapacity>` for `TransactWriteItems`, or `None` if not requested.
///
/// Transactions differ from single-item/batch writes: real DynamoDB emits the
/// granular `WriteCapacityUnits` sub-field, so this uses `ConsumedCapacity::transact_write`.
/// Each table's vector index bytes are attached under `INDEXES` only.
#[must_use]
pub fn transact_write_capacity<'a>(
    rcc: ReturnConsumedCapacity,
    table_cus: impl Iterator<Item = (&'a str, f64, IndexUnits, IndexUnits, IndexUnits)>,
) -> Option<Vec<ConsumedCapacity>> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(
                table_cus
                    .map(|(t, cu, gsi, lsi, vector)| {
                        ConsumedCapacity::transact_write(t, cu, gsi, lsi, indexes)
                            .with_vector_writes(vector, indexes)
                    })
                    .collect(),
            )
        }
    }
}

/// Compute read capacity units for a single item: `ceil(item_size / 4096)`.
///
/// `strongly_consistent`: if `true`, returns full RCU; if `false` (eventually
/// consistent, the `DynamoDB` default), returns half. Minimum 1.0 RCU for
/// strongly consistent, 0.5 RCU for eventually consistent (matches real
/// `DynamoDB`, which charges a minimum of 1 RCU even for missing items).
#[must_use]
#[allow(clippy::cast_precision_loss)] // max 400KB item / 4KB = 100, fits in f64 exactly
pub fn read_capacity_units(item_size_bytes: usize, strongly_consistent: bool) -> f64 {
    let kb4 = item_size_bytes.div_ceil(4096);
    let full = if kb4 == 0 { 1.0 } else { kb4 as f64 };
    if strongly_consistent {
        full
    } else {
        full * 0.5
    }
}

/// Compute write capacity units for a single item: `ceil(item_size / 1024)`.
/// Minimum 1 WCU even for small items.
#[must_use]
#[allow(clippy::cast_precision_loss)] // max 400KB item / 1KB = 400, fits in f64 exactly
pub fn write_capacity_units(item_size_bytes: usize) -> f64 {
    let kb1 = item_size_bytes.div_ceil(1024);
    if kb1 == 0 { 1.0 } else { kb1 as f64 }
}

/// The size a read or a write of `item` is billed by on a table with
/// `vector_indexes`, given its [`item_size_bytes`] `stored_bytes`. It is
/// `stored_bytes`, with each attribute a vector index covers counted as its
/// name plus
/// [`BYTES_PER_DIMENSION`](extenddb_core::vector_capacity::BYTES_PER_DIMENSION)
/// bytes per dimension of that index, whatever value it holds.
///
/// Measured in us-east-1 on 15 Dec 2026, with vector numbers stored in more and
/// in fewer than 4 bytes each. A `PutItem` of 1,024 bytes at this size costs
/// 1 write unit and one of 1,025 bytes 2, also when it replaces an item. A
/// consistent `GetItem` of 4,096 bytes costs 1 read unit and one of 4,097
/// bytes 2. The callers bill this size for `UpdateItem` (the larger of the
/// old and the new item), `DeleteItem`, a `BatchWriteItem` put (the larger of
/// the new and the replaced item) and delete, every member of
/// `TransactWriteItems` (the larger of the item before and the item after it),
/// `Query`, `Scan`, `BatchGetItem`, `TransactGetItems`, a failed `PartiQL`
/// write and the table read behind a `PartiQL` read of an LSI. The measured
/// values are lists of numbers and an S value of 2,000
/// bytes stored before the index was created. That S counts 12 bytes under a
/// three-dimension index. `DynamoDB` refuses a write of another type under
/// the attribute. The 400 KB item limit, the 1 MB page of a `Query` or `Scan`,
/// a `Query` or `Scan` of a secondary index and the units of a GSI or LSI copy
/// keep [`item_size_bytes`].
#[must_use]
pub fn billed_item_bytes(
    item: &Item,
    stored_bytes: usize,
    vector_indexes: &[VectorIndexKeyInfo],
) -> usize {
    let mut bytes = stored_bytes;
    for (i, index) in vector_indexes.iter().enumerate() {
        let name = &index.vector_attribute_name;
        // An attribute that two indexes cover counts once.
        let counted = vector_indexes[..i]
            .iter()
            .any(|seen| &seen.vector_attribute_name == name);
        if let (false, Some(value)) = (counted, item.get(name)) {
            // Dimensions is at most 4096, so the product is a small whole number.
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let vector_bytes = (f64::from(index.dimensions)
                * extenddb_core::vector_capacity::BYTES_PER_DIMENSION)
                as usize;
            bytes = bytes - attribute_value_size(value) + vector_bytes;
        }
    }
    bytes
}

/// Build `ItemCollectionMetrics` for a write operation, or `None` if not requested
/// or the table has no LSI (only tables with LSIs have item collections).
///
/// `key_schema` is used to extract the partition key name; `item_or_key` is the
/// item or key from which to extract the PK value.
#[must_use]
pub fn item_metrics(
    ricm: ReturnItemCollectionMetrics,
    key_schema: &[KeySchemaElement],
    item_or_key: &Item,
    has_lsi: bool,
) -> Option<ItemCollectionMetrics> {
    if ricm == ReturnItemCollectionMetrics::None || !has_lsi {
        return None;
    }
    // The partition key is the HASH key (first element by convention).
    let pk = key_schema
        .iter()
        .find(|ks| ks.key_type == extenddb_core::types::KeyType::Hash)?;
    let pk_value = item_or_key.get(&pk.attribute_name)?;
    Some(ItemCollectionMetrics::stub(&pk.attribute_name, pk_value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{AttributeValue, KeyType};

    fn key(name: &str) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: name.to_owned(),
            key_type: KeyType::Hash,
        }
    }

    fn item(pk: &str, index_key: Option<&str>) -> Item {
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S(pk.to_owned()));
        if let Some(value) = index_key {
            item.insert("gsi_pk".to_owned(), AttributeValue::S(value.to_owned()));
        }
        item
    }

    fn index(
        name: &str,
        kind: extenddb_core::types::IndexType,
        attr: &str,
    ) -> extenddb_core::types::IndexInfo {
        extenddb_core::types::IndexInfo {
            index_name: name.to_owned(),
            index_id: format!("id-{name}"),
            index_type: kind,
            key_schema: vec![key(attr)],
            projection: keys_only(),
        }
    }

    fn indexed_table(name: &str) -> TableKeyInfo {
        let mut info = TableKeyInfo {
            table_name: name.to_owned(),
            account_id: "123456789012".to_owned(),
            table_id: format!("id-{name}"),
            key_schema: vec![key("pk")],
            base_key_schema: vec![key("pk")],
            attribute_definitions: vec![],
            has_lsi: true,
            global_secondary_indexes: vec![],
            local_secondary_indexes: vec![],
            stream_specification: None,
            vector_indexes: vec![],
            creation_date_time: 0.0,
        };
        info.global_secondary_indexes.push(index(
            "gsi",
            extenddb_core::types::IndexType::Gsi,
            "gsi_pk",
        ));
        info.local_secondary_indexes.push(index(
            "lsi",
            extenddb_core::types::IndexType::Lsi,
            "lsi_pk",
        ));
        info
    }

    /// A transaction sums its members' index units per table and index: an
    /// entry changing key costs a delete and an insert, a member that wrote
    /// nothing (a `Delete` of a missing item) costs nothing, and a second
    /// table keeps its own totals.
    #[test]
    fn a_transaction_sums_index_units_per_table() {
        let t1 = indexed_table("t1");
        let t2 = indexed_table("t2");
        let old = item("a", Some("old"));
        let new = item("a", Some("new"));
        let mut both = item("b", Some("x"));
        both.insert("lsi_pk".to_owned(), AttributeValue::S("l".to_owned()));
        let units = transact_index_units(
            [
                ("t1", &t1, Some(&old), Some(&new)), // key change: 2
                ("t1", &t1, None, Some(&both)),      // enters gsi and lsi: 1 and 1
                ("t1", &t1, None, None),             // Delete of a miss
                ("t1", &t1, Some(&both), None),      // leaves gsi and lsi: 1 and 1
                ("t2", &t2, Some(&new), None),       // leaves gsi: 1
            ]
            .into_iter(),
            &std::collections::HashMap::new(),
        );
        assert_eq!(units["t1"].0["gsi"], 4.0);
        assert_eq!(units["t1"].1["lsi"], 2.0);
        assert_eq!(units["t2"].0["gsi"], 1.0);
        assert!(units["t2"].1.is_empty());
        assert!(
            transact_index_units(std::iter::empty(), &std::collections::HashMap::new()).is_empty()
        );
    }

    /// An Update that leaves the index key and the projected entry alone is
    /// free, as it is for a single-item write.
    #[test]
    fn a_transaction_member_that_leaves_its_index_entry_alone_costs_nothing() {
        let t = indexed_table("t");
        let same = item("a", Some("k"));
        let units = transact_index_units(
            [("t", &t, Some(&same), Some(&same))].into_iter(),
            &std::collections::HashMap::new(),
        );
        assert!(units["t"].0.is_empty() && units["t"].1.is_empty() && units["t"].2.is_empty());
    }

    /// A transaction's vector index bytes are its members' charges summed per
    /// table and index, measured in us-east-1 on 2026-12-17: a `Put` of a new
    /// item and an `Update` of the vector of another, both in the index,
    /// report 2048. A member with no image (a `Delete` of a missing item) adds
    /// nothing. An index that allocates resources is charged nothing.
    #[test]
    fn a_transaction_sums_vector_bytes_per_index() {
        let mut t = indexed_table("t");
        t.vector_indexes
            .push(extenddb_core::types::VectorIndexKeyInfo {
                active: true,
                index_name: "vix".to_owned(),
                dimensions: 3,
                vector_attribute_name: "embedding".to_owned(),
                search_schema: vec![],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
            });
        let with_vector = |pk: &str, first: &str| {
            let mut item = item(pk, None);
            let numbers = [first, "0", "0"].map(|n| AttributeValue::N(n.to_owned()));
            item.insert("embedding".to_owned(), AttributeValue::L(numbers.to_vec()));
            item
        };
        let put = with_vector("p", "1");
        let (old, new) = (with_vector("u", "1"), with_vector("u", "0"));
        let members = [
            ("t", &t, None, Some(&put)),
            ("t", &t, Some(&old), Some(&new)),
            ("t", &t, None, None), // Delete of a missing item
        ];
        let units = transact_index_units(members.into_iter(), &std::collections::HashMap::new());
        assert_eq!(units["t"].2, IndexUnits::from([("vix".to_owned(), 2048.0)]));
        let allocating = std::collections::HashMap::from([("t", vec!["vix".to_owned()])]);
        let units = transact_index_units(members.into_iter(), &allocating);
        assert!(units["t"].2.is_empty());
    }

    fn keys_only() -> Projection {
        Projection {
            projection_type: ProjectionType::KeysOnly,
            non_key_attributes: None,
        }
    }

    fn vector_index(name: &str, attribute: &str, dimensions: u32) -> VectorIndexKeyInfo {
        VectorIndexKeyInfo {
            active: true,
            index_name: name.to_owned(),
            dimensions,
            vector_attribute_name: attribute.to_owned(),
            search_schema: vec![],
            projection: keys_only(),
        }
    }

    /// The billed sizes of the items measured in us-east-1 on 15 Dec 2026,
    /// beside the size `item_size_bytes` gives them.
    #[test]
    fn a_vector_attribute_is_billed_at_four_bytes_per_dimension() {
        let numbers = |n: usize, number: &str| {
            AttributeValue::L(vec![AttributeValue::N(number.to_owned()); n])
        };
        let s = |text: &str, n: usize| AttributeValue::S(text.repeat(n));
        let item_of = |members: Vec<(&str, AttributeValue)>| -> Item {
            members
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect()
        };
        let n38 = "12345678901234567890123456789012345678";
        let emb = [vector_index("vec-idx", "emb", 1024)];
        let vix = [vector_index("vix", "embedding", 3)];
        let twice = [
            vector_index("vix", "embedding", 3),
            vector_index("vkeys", "embedding", 3),
        ];
        let c3 = item_of(vec![
            ("pk", s("c3", 1)),
            ("embedding", numbers(3, n38)),
            ("pad", s("p", 996)),
        ]);
        let rows: [(&str, Item, &[VectorIndexKeyInfo], usize, usize); 7] = [
            (
                "numbers shorter than 4 bytes",
                item_of(vec![("pk", s("narrow", 1)), ("emb", numbers(1024, "0.1"))]),
                &emb,
                3086,
                4107,
            ),
            (
                "numbers longer than 4 bytes",
                item_of(vec![
                    ("pk", s("wide", 1)),
                    ("emb", numbers(1024, "0.111111111111111111")),
                ]),
                &emb,
                11276,
                4105,
            ),
            ("38-digit numbers", c3.clone(), &vix, 1078, 1024),
            (
                "two indexes on the attribute",
                c3.clone(),
                &twice,
                1078,
                1024,
            ),
            ("no vector index", c3, &[], 1078, 1078),
            (
                "an S under the index",
                item_of(vec![
                    ("pk", s("s", 1)),
                    ("embedding", s("e", 2000)),
                    ("pad", s("p", 4069)),
                ]),
                &vix,
                6084,
                4096,
            ),
            (
                "no covered attribute",
                item_of(vec![("pk", s("q4", 1)), ("pad", s("p", 6000))]),
                &emb,
                6007,
                6007,
            ),
        ];
        for (case, item, indexes, stored, billed) in rows {
            assert_eq!(item_size_bytes(&item), stored, "{case}");
            assert_eq!(billed_item_bytes(&item, stored, indexes), billed, "{case}");
        }
    }

    #[test]
    fn charges_deleted_sparse_index_projection() {
        let old = item("item", Some("old"));
        let new = item("item", None);
        let units = one_index_write_units(
            Some(&old),
            Some(&new),
            false,
            &[key("gsi_pk")],
            &["pk"],
            &keys_only(),
        );
        assert_eq!(units, Some(1.0));
    }

    #[test]
    fn changing_index_key_charges_delete_and_insert() {
        let old = item("item", Some("old"));
        let new = item("item", Some("new"));
        let units = one_index_write_units(
            Some(&old),
            Some(&new),
            false,
            &[key("gsi_pk")],
            &["pk"],
            &keys_only(),
        );
        assert_eq!(units, Some(2.0));
    }

    /// The flag itself, both ways: `false` (every production write path)
    /// skips an unchanged projected entry, `true` charges it. No production
    /// caller passes `true` any more; the arm is kept so the parameter's
    /// contract stays pinned.
    #[test]
    fn charge_unchanged_projection_flag_selects_skip_or_charge() {
        let mut old = item("item", Some("index"));
        old.insert("other".to_owned(), AttributeValue::S("old".to_owned()));
        let mut new = item("item", Some("index"));
        new.insert("other".to_owned(), AttributeValue::S("new".to_owned()));
        let key_schema = [key("gsi_pk")];
        let projection = keys_only();

        let update_units = one_index_write_units(
            Some(&old),
            Some(&new),
            false,
            &key_schema,
            &["pk"],
            &projection,
        );
        assert_eq!(update_units, None);

        let replacement_units = one_index_write_units(
            Some(&old),
            Some(&new),
            true,
            &key_schema,
            &["pk"],
            &projection,
        );
        assert_eq!(replacement_units, Some(1.0));
    }

    /// The vector charge of items in and out of a search schema, measured in
    /// us-east-1, each request twice with the same answer. On 2026-12-16 the
    /// index `schema` covers `embedding` (3 dimensions, `ALL`) with the search
    /// schema `tenant` HASH, and `color` `INLINE_FILTER` where a row says so.
    /// On 2026-12-17 a table has two indexes on `embedding`: `keys`
    /// (`KEYS_ONLY`, `tenant` HASH) and `incl` (`INCLUDE` of `note`, `region`
    /// HASH). Its rows with `blob` are charged the 1,024-byte floor, because
    /// neither index projects `blob`. An empty list of charges is an answer
    /// with no `VectorIndexes`.
    #[test]
    fn a_vector_index_charges_only_the_items_its_search_schema_takes() {
        use extenddb_core::types::SearchSchemaElementType::{self, Hash, InlineFilter};
        use extenddb_core::types::{SearchSchemaElement, VectorIndexKeyInfo};
        let s = |text: &str| AttributeValue::S(text.to_owned());
        let vector = |first: &str| {
            let numbers = [first, "0", "0"].map(|n| AttributeValue::N(n.to_owned()));
            AttributeValue::L(numbers.to_vec())
        };
        // An item with `pk` and the vector, then the `extra` attributes.
        let item = |pk: &str, extra: Vec<(&str, AttributeValue)>| {
            let mut item = Item::new();
            item.insert("pk".to_owned(), s(pk));
            item.insert("embedding".to_owned(), vector("1"));
            for (name, value) in extra {
                item.insert(name.to_owned(), value);
            }
            item
        };
        // `blob` puts the charge over the 1,024-byte floor, so the charge
        // tells the item with `tenant` (1,146 bytes) from the one without it
        // (1,138 bytes).
        let blob = ("blob", s(&"x".repeat(1100)));
        let t1 = ("tenant", s("t1"));
        let out = |pk: &str| Some(item(pk, vec![blob.clone()]));
        let inside = |pk: &str| Some(item(pk, vec![blob.clone(), t1.clone()]));
        let new_vector = item("upd-out-1", vec![blob.clone(), ("embedding", vector("0"))]);
        let noted = item("upd-oth-1", vec![blob.clone(), ("note", s("n"))]);
        let mut no_vector = item("hash-only-1", vec![t1.clone()]);
        no_vector.remove("embedding");
        let no_color = item("f-hash-1", vec![t1.clone()]);
        let no_tenant = item("f-filter-1", vec![("color", s("red"))]);
        let region = item("opt-x2-1", vec![("region", s("r1"))]);
        let new_vector_two = item("opt-x4-1", vec![blob.clone(), ("embedding", vector("0"))]);
        // In both indexes of the two-index table, with `blob`, which neither
        // index projects.
        let both = |pk: &str| item(pk, vec![blob.clone(), t1.clone(), ("region", s("r1"))]);
        let mut noted_two = both("p-k2-1");
        noted_two.insert("note".to_owned(), s("n"));
        let mut extra_two = both("p-k4-1");
        extra_two.insert("extra1".to_owned(), s("n"));
        // A vector index on `embedding`, 3 dimensions.
        let index = |name: &str,
                     schema: &[(&str, SearchSchemaElementType)],
                     projection_type: ProjectionType,
                     non_key: Option<&str>| VectorIndexKeyInfo {
            active: true,
            index_name: name.to_owned(),
            dimensions: 3,
            vector_attribute_name: "embedding".to_owned(),
            search_schema: schema
                .iter()
                .map(|&(attribute, element_type)| SearchSchemaElement {
                    attribute_name: attribute.to_owned(),
                    element_type,
                })
                .collect(),
            projection: Projection {
                projection_type,
                non_key_attributes: non_key.map(|name| vec![name.to_owned()]),
            },
        };
        #[rustfmt::skip]
        let (hash, filter, two) = (
            vec![index("schema", &[("tenant", Hash)], ProjectionType::All, None)],
            vec![index("schema", &[("tenant", Hash), ("color", InlineFilter)], ProjectionType::All, None)],
            vec![
                index("keys", &[("tenant", Hash)], ProjectionType::KeysOnly, None),
                index("incl", &[("region", Hash)], ProjectionType::Include, Some("note")),
            ],
        );
        // (what, indexes, old item, new item, charges). A write that drops
        // `tenant` is charged the old item.
        #[rustfmt::skip]
        let rows = [
            ("put, no tenant", &hash, None, Some(item("no-tenant-1", vec![])), vec![]),
            ("put, tenant", &hash, None, Some(item("with-tenant-1", vec![t1.clone()])), vec![("schema", 1024.0)]),
            ("update of the vector", &hash, out("upd-out-1"), Some(new_vector), vec![]),
            ("update of another attribute", &hash, out("upd-oth-1"), Some(noted), vec![]),
            ("delete", &hash, out("del-out-1"), None, vec![]),
            ("update adds tenant", &hash, out("upd-enter-1"), inside("upd-enter-1"), vec![("schema", 1146.0)]),
            ("update drops tenant", &hash, inside("upd-leave-1"), out("upd-leave-1"), vec![("schema", 1146.0)]),
            ("put, tenant and no vector", &hash, None, Some(no_vector), vec![]),
            ("put, tenant and no color", &filter, None, Some(no_color), vec![("schema", 1024.0)]),
            ("put, color and no tenant", &filter, None, Some(no_tenant), vec![]),
            ("two indexes, put with tenant", &two, None, Some(item("opt-x1-1", vec![t1.clone()])), vec![("keys", 1024.0)]),
            ("two indexes, put with region", &two, None, Some(region), vec![("incl", 1024.0)]),
            ("two indexes, put with neither", &two, None, Some(item("opt-x3-1", vec![])), vec![]),
            ("two indexes, update of the vector", &two, out("opt-x4-1"), Some(new_vector_two), vec![]),
            ("two indexes, put with tenant and blob", &two, None, Some(item("p-k1-1", vec![blob.clone(), t1.clone()])), vec![("keys", 1024.0)]),
            ("two indexes, update of the INCLUDE attribute", &two, Some(both("p-k2-1")), Some(noted_two), vec![("incl", 1024.0)]),
            ("two indexes, update of an attribute no index projects", &two, Some(both("p-k4-1")), Some(extra_two), vec![]),
        ];
        let mut wrong = Vec::new();
        for (what, indexes, old, new, expected) in rows {
            let mut info = indexed_table("t");
            info.vector_indexes.clone_from(indexes);
            let expected: Vec<(String, f64)> = expected
                .into_iter()
                .map(|(name, bytes)| (name.to_owned(), bytes))
                .collect();
            let charged = vector_write_charges(old.as_ref(), new.as_ref(), &info, &[]);
            if charged != expected {
                wrong.push(format!(
                    "{what}: charged {charged:?}, measured {expected:?}"
                ));
            }
            // While every index allocates resources, a write charges nothing.
            let allocating: Vec<String> = indexes.iter().map(|vi| vi.index_name.clone()).collect();
            let charged = vector_write_charges(old.as_ref(), new.as_ref(), &info, &allocating);
            if !charged.is_empty() {
                wrong.push(format!("{what}, while allocating: charged {charged:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}
