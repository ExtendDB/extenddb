// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Per-DynamoDB-table data storage for the SQLite backend.
//!
//! Each virtual DynamoDB table maps to a SQLite table named `_ddb_<table_id>`;
//! each secondary index maps to `_ddb_<index_id>`. The full item is stored as
//! JSON `TEXT` in `item_data`; key columns exist only for lookup and ordering.
//!
//! # Key column types (design decision D2)
//!
//! - Partition key (`pk`): always `TEXT` via the shared `pk_to_text` (equality
//!   only) — identical to the PostgreSQL backend.
//! - Sort key, by attribute type:
//!   - `S` → `sk_s TEXT` (SQLite BINARY collation = DynamoDB UTF-8 byte order).
//!   - `N` → `sk_n TEXT` holding [`encode_orderable_number`], so lexicographic
//!     order equals numeric order with full 38-digit precision (never `REAL`).
//!   - `B` → `sk_b BLOB` (memcmp = DynamoDB unsigned byte order).
//!
//! The exact, full-precision value is always preserved in `item_data` JSON, so
//! reads lose nothing; the typed key columns are used only for
//! lookup/range/ordering.

use extenddb_core::types::{
    AttributeDefinition, Item, KeySchemaElement, KeyType, ScalarAttributeType,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::SortKeyValue;

use crate::number_key::encode_orderable_number;

mod data_engine;
mod ddl;
mod delete_item;
mod index;
mod put_item;
mod query;
mod query_scan;
mod transactions;
mod tx_helpers;
mod update_item;
pub(crate) mod vector_index;

pub(crate) use index::{insert_index_row_multi, item_has_index_keys, project_item_for_index};
// The GSI propagation worker's entry point; no worker runs in the browser build.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use index::{PendingApplyContext, apply_pending_context};

/// Quoted SQL identifier for a virtual DynamoDB table's data table.
pub(crate) fn data_table_name(table_id: &str) -> String {
    format!("\"_ddb_{table_id}\"")
}

/// Quoted SQL identifier for a GSI/LSI data table.
pub(crate) fn index_table_name(index_id: &str) -> String {
    format!("\"_ddb_{index_id}\"")
}

/// Quoted SQL identifier for a vector-index data table.
///
/// The name carries the base `table_id` as well as the `index_id` so every vector
/// table belonging to a DynamoDB table is discoverable from the table alone. That
/// is what lets `drop_data_table` clean them up: by the time it runs, the catalog
/// rows have already been cascade-deleted inside the same transaction, so the
/// index ids can no longer be read from `vector_indexes`.
///
/// One row per vector rather than a packed blob per partition. Measured
/// 2026-08-06: a packed blob reads 2 to 4x faster but makes every write
/// O(partition), since inserting one vector rewrites the whole blob (390 MB for
/// a 100k-vector partition at 1024 dimensions). Vector indexes are maintained on
/// every write to an indexed attribute, so that trade is not available.
pub(crate) fn vector_table_name(table_id: &str, index_id: &str) -> String {
    format!("\"_vidx_{table_id}_{index_id}\"")
}

/// `GLOB` pattern matching every vector data table of one DynamoDB table.
///
/// `GLOB` rather than `LIKE` because the pattern itself is full of underscores, and
/// in `LIKE` an underscore is a single-character wildcard: `_vidx_<id>_%` would match
/// far more than it appears to. It can only ever over-match, since a wildcard also
/// matches a literal underscore, and no other table could share the UUID, so `LIKE`
/// was safe in practice. It was not safe for the stated reason, though, and a comment
/// that justifies the wrong half is worse than none.
///
/// `GLOB` treats `_` literally and uses `*` for the wildcard, so the pattern means
/// what it reads. `table_id` is a server-generated UUID, which contains no `GLOB`
/// metacharacters either.
pub(crate) fn vector_table_glob_pattern(table_id: &str) -> String {
    format!("_vidx_{table_id}_*")
}

/// All RANGE key attributes in key-schema order, paired with their scalar type.
pub(crate) fn all_sort_key_info<'a>(
    key_schema: &'a [KeySchemaElement],
    attr_defs: &'a [AttributeDefinition],
) -> Vec<(&'a str, ScalarAttributeType)> {
    key_schema
        .iter()
        .filter(|ks| ks.key_type == KeyType::Range)
        .filter_map(|ks| {
            attr_defs
                .iter()
                .find(|ad| ad.attribute_name == ks.attribute_name)
                .map(|ad| (ks.attribute_name.as_str(), ad.attribute_type))
        })
        .collect()
}

/// Whether a backfill or a restore copies `item` into an index: the item holds
/// every key attribute of the index, each with a definition, of its declared
/// type and not empty. The service leaves any other item out of a GSI it
/// builds over existing items.
pub(crate) fn item_fits_index(
    item: &Item,
    index_ks: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> bool {
    use extenddb_core::validation::{IndexKeyRef, validate_index_keys};
    let index = IndexKeyRef {
        index_name: "",
        key_schema: index_ks,
    };
    let defined = index_ks.iter().all(|ks| {
        attr_defs
            .iter()
            .any(|ad| ad.attribute_name == ks.attribute_name)
    });
    defined
        && item_has_index_keys(item, index_ks)
        && validate_index_keys(item, &[index], attr_defs).is_ok()
}

/// Deserialize an `item_data` JSON text into an `Item`. The text is read
/// straight into the item, so a member name `$serde_json::private::RawValue`
/// stays a member (see `extenddb_core::plain_json`).
pub(crate) fn json_to_item(v: impl AsRef<str>) -> Result<Item, StorageError> {
    serde_json::from_str(v.as_ref()).map_err(|e| StorageError::Internal(e.to_string()))
}

/// A value bound to a sort-key column, already mapped to its SQLite storage
/// representation per D2.
#[derive(Debug, Clone)]
pub(crate) enum BoundValue {
    /// `TEXT` — used for `S` (raw string) and `N` (order-preserving encoding).
    Text(String),
    /// `BLOB` — used for `B`.
    Blob(Vec<u8>),
}

/// Map a parsed sort-key value to its SQLite storage representation (D2):
/// `S` → TEXT, `N` → order-preserving TEXT, `B` → BLOB.
pub(crate) fn sk_bound(sk: &SortKeyValue) -> BoundValue {
    match sk {
        SortKeyValue::S(s) => BoundValue::Text(s.clone()),
        SortKeyValue::N(n) => BoundValue::Text(encode_orderable_number(n)),
        SortKeyValue::B(b) => BoundValue::Blob(b.clone()),
    }
}

/// Bind a [`BoundValue`] onto a positional `sqlx` query.
macro_rules! bind_bound {
    ($query:expr, $bound:expr) => {
        match $bound {
            crate::data::BoundValue::Text(s) => $query.bind(s),
            crate::data::BoundValue::Blob(b) => $query.bind(b),
        }
    };
}

/// Bind `pk` then a sort-key value, then `fetch_optional` a single JSON column.
macro_rules! bind_sk_fetch_optional {
    ($sql:expr, $pk:expr, $sk:expr, $executor:expr) => {{
        let __q = sqlx::query_as::<_, (String,)>($sql).bind($pk);
        let __q = match crate::data::sk_bound($sk) {
            crate::data::BoundValue::Text(s) => __q.bind(s),
            crate::data::BoundValue::Blob(b) => __q.bind(b),
        };
        __q.fetch_optional($executor)
            .await
            .map_err(|e| extenddb_storage::error::StorageError::Internal(e.to_string()))
    }};
}

/// Bind `pk`, a sort-key value, then `item_json`, and `execute`.
macro_rules! bind_sk_execute {
    ($sql:expr, $pk:expr, $sk:expr, $item_json:expr, $executor:expr) => {{
        let __q = sqlx::query($sql).bind($pk);
        let __q = match crate::data::sk_bound($sk) {
            crate::data::BoundValue::Text(s) => __q.bind(s),
            crate::data::BoundValue::Blob(b) => __q.bind(b),
        };
        __q.bind($item_json)
            .execute($executor)
            .await
            .map_err(|e| extenddb_storage::error::StorageError::Internal(e.to_string()))
    }};
}

/// Bind `pk` then a sort-key value, and `execute` (no item payload).
macro_rules! bind_sk_only_execute {
    ($sql:expr, $pk:expr, $sk:expr, $executor:expr) => {{
        let __q = sqlx::query($sql).bind($pk);
        let __q = match crate::data::sk_bound($sk) {
            crate::data::BoundValue::Text(s) => __q.bind(s),
            crate::data::BoundValue::Blob(b) => __q.bind(b),
        };
        __q.execute($executor)
            .await
            .map_err(|e| extenddb_storage::error::StorageError::Internal(e.to_string()))
    }};
}

pub(crate) use {bind_bound, bind_sk_execute, bind_sk_fetch_optional, bind_sk_only_execute};

#[cfg(test)]
mod tests {
    use extenddb_core::types::AttributeValue;

    use super::*;

    #[test]
    fn item_fits_index_requires_every_key_of_the_declared_type_and_not_empty() {
        let key = |name: &str, key_type| KeySchemaElement {
            attribute_name: name.into(),
            key_type,
        };
        let def = |name: &str, attribute_type| AttributeDefinition {
            attribute_name: name.into(),
            attribute_type,
        };
        let index_ks = vec![key("g", KeyType::Hash), key("b", KeyType::Range)];
        let defs = vec![
            def("g", ScalarAttributeType::S),
            def("b", ScalarAttributeType::B),
        ];
        let mut item = Item::new();
        item.insert("g".into(), AttributeValue::S("a".into()));
        assert!(
            !item_fits_index(&item, &index_ks, &defs),
            "missing range key"
        );
        item.insert("b".into(), AttributeValue::N("1".into()));
        assert!(!item_fits_index(&item, &index_ks, &defs), "wrong type");
        item.insert("b".into(), AttributeValue::B(Vec::new()));
        assert!(!item_fits_index(&item, &index_ks, &defs), "empty binary");
        item.insert("b".into(), AttributeValue::B(vec![1]));
        assert!(item_fits_index(&item, &index_ks, &defs));
        item.insert("g".into(), AttributeValue::S(String::new()));
        assert!(!item_fits_index(&item, &index_ks, &defs), "empty string");
        item.insert("g".into(), AttributeValue::N("5".into()));
        assert!(!item_fits_index(&item, &index_ks, &defs), "number for S");
        item.insert("g".into(), AttributeValue::S("a".into()));
        assert!(item_fits_index(&item, &index_ks, &defs));
        assert!(
            !item_fits_index(&item, &index_ks, &defs[..1]),
            "no definition for b"
        );
    }
}
