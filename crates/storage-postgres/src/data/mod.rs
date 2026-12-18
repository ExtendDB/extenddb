// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Per-DynamoDB-table DDL and item CRUD for the `PostgreSQL` backend.
//!
//! Each Virtual `DynamoDB` table maps to a `PostgreSQL` table named `_ddb_<table_id>`.
//! Partition keys are stored as TEXT. Sort keys use typed columns (`sk_s`, `sk_n`, `sk_b`)
//! for correct ordering. The full item is stored as JSONB in `item_data`.

use extenddb_core::types::{AttributeDefinition, Item, KeySchemaElement, ScalarAttributeType};
use extenddb_storage::error::StorageError;

use crate::catalog_json::{from_catalog_json, to_catalog_json};

/// Prefix of every data relation this backend creates for a table: the base
/// table, its secondary indexes and its vector indexes. It keeps them apart
/// from the catalog's tables and the data database's queue tables, and it is
/// how `extenddb catalog-check` finds them.
pub(crate) const STORAGE_RELATION_PREFIX: &str = "_ddb_";

/// SQL table name for a Virtual `DynamoDB` table.
///
/// Uses the `_ddb_` prefix to avoid collisions with catalog metadata tables.
/// Named from the catalog's `table_id`, a server-generated UUID, so no client
/// input reaches this identifier.
#[must_use]
pub fn data_table_name(table_id: &str) -> String {
    format!("\"{STORAGE_RELATION_PREFIX}{table_id}\"")
}

/// SQL table name for a GSI/LSI data table.
#[must_use]
pub fn index_table_name(index_id: &str) -> String {
    format!("\"{STORAGE_RELATION_PREFIX}{index_id}\"")
}

/// SQL table name for a vector index's data table.
///
/// Named from the index id alone, like a GSI's, and deliberately not from both
/// ids. PostgreSQL truncates identifiers at 63 bytes, and two UUIDs plus a prefix
/// is 82: the longer form was silently cut, which made two indexes on one table
/// collide on 17 surviving characters of their ids.
///
/// The reason to want the table id in the name was to find these tables after
/// DeleteTable cascades the catalog rows away. Both delete paths instead collect
/// the ids before deleting the table row, which is what the GSI path already does
/// for the same reason.
///
/// The id is a server-generated UUID, so no client input reaches this identifier.
#[must_use]
pub fn vector_table_name(index_id: &str) -> String {
    format!("\"{STORAGE_RELATION_PREFIX}vec_{index_id}\"")
}

/// Look up all RANGE key attribute definitions from the key schema (preserving order).
pub(crate) fn all_sort_key_info<'a>(
    key_schema: &'a [KeySchemaElement],
    attr_defs: &'a [AttributeDefinition],
) -> Vec<(&'a str, ScalarAttributeType)> {
    key_schema
        .iter()
        .filter(|ks| ks.key_type == extenddb_core::types::KeyType::Range)
        .filter_map(|ks| {
            attr_defs
                .iter()
                .find(|ad| ad.attribute_name == ks.attribute_name)
                .map(|ad| (ks.attribute_name.as_str(), ad.attribute_type))
        })
        .collect()
}

/// Deserialize an `item_data` JSONB value into an `Item`.
///
/// Reverses [`item_to_json`]: every string in the stored tree is unescaped
/// before deserialization, so an item written with U+0000 anywhere in it comes
/// back byte-identical.
pub(crate) fn json_to_item(v: serde_json::Value) -> Result<Item, StorageError> {
    from_catalog_json(v)
}

/// Serialize an `Item` for an `item_data` JSONB column.
///
/// PostgreSQL `jsonb` rejects the `\u0000` escape, so every string in the tree
/// (attribute names, map keys, string values) goes through the order-preserving
/// escape from `extenddb_storage::util` before it reaches the column. Items
/// without U+0000 or U+0001 serialize to exactly what they did before.
pub(crate) fn item_to_json(item: &Item) -> Result<serde_json::Value, StorageError> {
    to_catalog_json(item)
}

/// Bind a `SortKeyValue` to a positional parameter in a sqlx query and execute it.
///
/// Reduces the repeated match-on-variant-and-bind pattern across query helpers.
macro_rules! bind_sk_fetch_optional {
    ($sql:expr, $pk:expr, $sk:expr, $executor:expr) => {
        match $sk {
            extenddb_storage::util::SortKeyValue::S(s) => {
                sqlx::query_as($sql)
                    .bind($pk)
                    .bind(s)
                    .fetch_optional($executor)
                    .await
            }
            extenddb_storage::util::SortKeyValue::N(n) => {
                sqlx::query_as($sql)
                    .bind($pk)
                    .bind(n)
                    .fetch_optional($executor)
                    .await
            }
            extenddb_storage::util::SortKeyValue::B(b) => {
                sqlx::query_as($sql)
                    .bind($pk)
                    .bind(b)
                    .fetch_optional($executor)
                    .await
            }
        }
        .map_err($crate::data::index::db_error)
    };
}

macro_rules! bind_sk_execute {
    ($sql:expr, $pk:expr, $sk:expr, $item_json:expr, $executor:expr) => {
        match $sk {
            extenddb_storage::util::SortKeyValue::S(s) => {
                sqlx::query($sql)
                    .bind($pk)
                    .bind(s)
                    .bind($item_json)
                    .execute($executor)
                    .await
            }
            extenddb_storage::util::SortKeyValue::N(n) => {
                sqlx::query($sql)
                    .bind($pk)
                    .bind(n)
                    .bind($item_json)
                    .execute($executor)
                    .await
            }
            extenddb_storage::util::SortKeyValue::B(b) => {
                sqlx::query($sql)
                    .bind($pk)
                    .bind(b)
                    .bind($item_json)
                    .execute($executor)
                    .await
            }
        }
        .map_err($crate::data::index::db_error)
    };
}

// Submodules declared after macros so they can use bind_sk_fetch_optional/bind_sk_execute.
pub(crate) mod catalog_check;
mod data_engine;
mod ddl;
mod delete_item;
pub(crate) mod gsi_build;
pub(crate) mod index;
pub(crate) mod key_text;
mod put_item;
mod query;
mod query_scan;
mod transactions;
mod tx_helpers;
#[cfg(test)]
mod tx_helpers_token_race_tests;
#[cfg(test)]
mod tx_helpers_token_tests;
#[cfg(test)]
mod tx_helpers_token_window_tests;
mod tx_token;
mod update_item;
pub mod vector_index;

pub(crate) use ddl::{
    LockHolders, SQLSTATE_LOCK_NOT_AVAILABLE, delete_pending_queue_rows, drop_table_relations,
    lock_not_available, lock_wait_failed, set_lock_timeout, storage_holders,
    table_storage_relations, undefined_table,
};
pub(crate) use index::{insert_index_rows_multi, project_item_for_index};
pub(crate) use tx_token::TOKEN_WINDOW_SECS;
