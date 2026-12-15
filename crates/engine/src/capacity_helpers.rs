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
/// comes from the cached `TableKeyInfo`.
#[must_use]
pub fn write_capacity_indexed(
    rcc: ReturnConsumedCapacity,
    table_name: &str,
    base_cu: f64,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    charge_unchanged_projection: bool,
    key_info: &TableKeyInfo,
) -> Option<ConsumedCapacity> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let (gsi, lsi) =
                index_write_units(old_item, new_item, charge_unchanged_projection, key_info);
            let breakdown = rcc == ReturnConsumedCapacity::Indexes;
            let vector = vector_write_charges(old_item, new_item, key_info);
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
/// the entry moves partition and is billed as a delete plus an insert. The
/// charged image is the written one, or the deleted one for a delete.
///
/// Returns an empty map when nothing is charged; callers pass the result to
/// [`ConsumedCapacity::with_vector_writes`], which omits empty maps to match
/// the service's omit-rather-than-zero-fill behaviour.
#[must_use]
pub fn vector_write_charges(
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    key_info: &TableKeyInfo,
) -> Vec<(String, f64)> {
    use extenddb_core::vector_capacity::{
        ProjectedAttributes, projected_entry_changed, search_schema_partition_moved,
        vector_write_request_bytes,
    };

    let base_keys: Vec<&str> = key_info
        .base_key_schema
        .iter()
        .map(|k| k.attribute_name.as_str())
        .collect();

    let mut charges = Vec::new();
    for vi in &key_info.vector_indexes {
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

        // Delete charges the removed image; everything else the written one.
        let charged_image = match (new_item, old_item) {
            (Some(n), _) if n.contains_key(&vi.vector_attribute_name) => n,
            (_, Some(o)) if o.contains_key(&vi.vector_attribute_name) => o,
            _ => continue,
        };
        let mut bytes = vector_write_request_bytes(
            vi.dimensions,
            charged_image,
            &vi.vector_attribute_name,
            projected,
        );

        let hash_attr = vi
            .search_schema
            .iter()
            .find(|e| e.element_type == extenddb_core::types::SearchSchemaElementType::Hash)
            .map(|e| e.attribute_name.as_str());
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

/// Write units per index name.
pub type IndexUnits = std::collections::HashMap<String, f64>;

/// Sum the index write units of a transaction's members per table.
///
/// Each member is `(table name, table metadata, old image, new image)`; a
/// member that wrote nothing (a `ConditionCheck`, a `Delete` of a missing item)
/// has no image and adds nothing.
#[must_use]
pub fn transact_index_units<'a>(
    members: impl Iterator<
        Item = (
            &'a str,
            &'a TableKeyInfo,
            Option<&'a Item>,
            Option<&'a Item>,
        ),
    >,
) -> std::collections::HashMap<&'a str, (IndexUnits, IndexUnits)> {
    let mut per_table: std::collections::HashMap<&str, (IndexUnits, IndexUnits)> =
        std::collections::HashMap::new();
    for (table, key_info, old, new) in members {
        let (gsi, lsi) = index_write_units(old, new, false, key_info);
        let (table_gsi, table_lsi) = per_table.entry(table).or_default();
        for (name, cu) in gsi {
            *table_gsi.entry(name).or_default() += cu;
        }
        for (name, cu) in lsi {
            *table_lsi.entry(name).or_default() += cu;
        }
    }
    per_table
}

/// Build a `Vec<ConsumedCapacity>` for `TransactWriteItems`, or `None` if not requested.
///
/// Transactions differ from single-item/batch writes: real DynamoDB emits the
/// granular `WriteCapacityUnits` sub-field, so this uses `ConsumedCapacity::transact_write`.
#[must_use]
pub fn transact_write_capacity<'a>(
    rcc: ReturnConsumedCapacity,
    table_cus: impl Iterator<Item = (&'a str, f64, IndexUnits, IndexUnits)>,
) -> Option<Vec<ConsumedCapacity>> {
    match rcc {
        ReturnConsumedCapacity::None => None,
        rcc => {
            CAPACITY_REQUEST_COUNT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let indexes = rcc == ReturnConsumedCapacity::Indexes;
            Some(
                table_cus
                    .map(|(t, cu, gsi, lsi)| {
                        ConsumedCapacity::transact_write(t, cu, gsi, lsi, indexes)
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
/// old and the new item), `DeleteItem`, a `BatchWriteItem` put, a `Put` of
/// `TransactWriteItems`, `Query`, `Scan`, `BatchGetItem`, `TransactGetItems`,
/// a failed `PartiQL` write and the table read behind a `PartiQL` read of an
/// LSI. A `BatchWriteItem` delete and the `Update`, `Delete` and
/// `ConditionCheck` members of `TransactWriteItems` bill the size of the key
/// (#1925). The measured values are lists of numbers and an S value of 2,000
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
    /// nothing (`ConditionCheck`, `Delete` of a missing item) costs nothing,
    /// and a second table keeps its own totals.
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
                ("t1", &t1, None, None),             // ConditionCheck or Delete of a miss
                ("t1", &t1, Some(&both), None),      // leaves gsi and lsi: 1 and 1
                ("t2", &t2, Some(&new), None),       // leaves gsi: 1
            ]
            .into_iter(),
        );
        assert_eq!(units["t1"].0["gsi"], 4.0);
        assert_eq!(units["t1"].1["lsi"], 2.0);
        assert_eq!(units["t2"].0["gsi"], 1.0);
        assert!(units["t2"].1.is_empty());
        assert!(transact_index_units(std::iter::empty()).is_empty());
    }

    /// An Update that leaves the index key and the projected entry alone is
    /// free, as it is for a single-item write.
    #[test]
    fn a_transaction_member_that_leaves_its_index_entry_alone_costs_nothing() {
        let t = indexed_table("t");
        let same = item("a", Some("k"));
        let units = transact_index_units([("t", &t, Some(&same), Some(&same))].into_iter());
        assert!(units["t"].0.is_empty() && units["t"].1.is_empty());
    }

    fn keys_only() -> Projection {
        Projection {
            projection_type: ProjectionType::KeysOnly,
            non_key_attributes: None,
        }
    }

    fn vector_index(name: &str, attribute: &str, dimensions: u32) -> VectorIndexKeyInfo {
        VectorIndexKeyInfo {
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
}
