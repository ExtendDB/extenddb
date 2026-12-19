// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! GSI/LSI index operations for the `Cassandra` backend.
//!
//! Handles index metadata fetching, item projection for indexes, synchronous
//! index updates within batches, and async index enqueue for deferred
//! propagation.

use cdrs_tokio::query::BatchQueryBuilder;
use cdrs_tokio::query_values;
use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{
    AttributeDefinition, Item, KeySchemaElement, Projection, ProjectionType, ScalarAttributeType,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    SortKeyValue, composite_pk_to_text, parse_sk, sk_column, sk_column_n,
};
use std::sync::Arc;

use super::ddl::{all_sort_key_info, index_table_name};
use crate::cassandra_util::{CassandraSession, get_column, query_rows};

/// Metadata for a single index, used during write-path GSI/LSI sync.
#[derive(Clone)]
pub struct IndexMeta {
    pub index_name: String,
    pub index_id: String,
    pub index_type: String,
    pub key_schema: Vec<KeySchemaElement>,
    pub projection: Projection,
    /// Per-GSI propagation delay in milliseconds. `None` means use system
    /// default. `Some(0)` means synchronous.
    pub propagation_delay_ms: Option<i32>,
}

/// Build [`validation::IndexKeyRef`] views over the table's indexes for
/// secondary-index key validation on a written or updated item.
pub(crate) fn index_key_refs(
    indexes: &[IndexMeta],
) -> Vec<extenddb_core::validation::IndexKeyRef<'_>> {
    indexes
        .iter()
        .map(|idx| extenddb_core::validation::IndexKeyRef {
            index_name: &idx.index_name,
            key_schema: &idx.key_schema,
        })
        .collect()
}

/// Fetch all index metadata for a table from the catalog.
pub async fn fetch_indexes_for_table(
    table_id: &str,
    session: &Arc<CassandraSession>,
    catalog_keyspace: &str,
) -> Result<Vec<IndexMeta>, StorageError> {
    let query = format!(
        "SELECT index_name, index_id, index_type, key_schema, projection, propagation_delay_ms \
         FROM {catalog_keyspace}.indexes WHERE table_id = ?"
    );

    let rows = query_rows(
        session,
        &query,
        query_values!(table_id),
        "fetch_indexes_for_table",
    )
    .await?;

    rows.into_iter()
        .map(|row| {
            let index_name: String = get_column(&row, "index_name", "fetch_indexes_for_table")?;
            let index_id: String = get_column(&row, "index_id", "fetch_indexes_for_table")?;
            let index_type: String = get_column(&row, "index_type", "fetch_indexes_for_table")?;
            let key_schema_text: String =
                get_column(&row, "key_schema", "fetch_indexes_for_table")?;
            let projection_text: String =
                get_column(&row, "projection", "fetch_indexes_for_table")?;
            let propagation_delay_ms: Option<i32> =
                row.get_by_name("propagation_delay_ms").ok().flatten();

            let key_schema: Vec<KeySchemaElement> = serde_json::from_str(&key_schema_text)
                .map_err(|e| {
                    tracing::error!("fetch_indexes_for_table deserialize key_schema: {e}");
                    StorageError::Internal("Database error".to_owned())
                })?;

            let projection: Projection = serde_json::from_str(&projection_text).map_err(|e| {
                tracing::error!("fetch_indexes_for_table deserialize projection: {e}");
                StorageError::Internal("Database error".to_owned())
            })?;

            Ok(IndexMeta {
                index_name,
                index_id,
                index_type,
                key_schema,
                projection,
                propagation_delay_ms,
            })
        })
        .collect()
}

/// Fetch a single index by `table_id` and `index_name` (hot path for query routing).
///
/// Uses the `PRIMARY KEY ((table_id), index_name)` for efficient single-row lookup.
pub async fn fetch_index_by_name(
    table_id: &str,
    index_name: &str,
    session: &Arc<CassandraSession>,
    catalog_keyspace: &str,
) -> Result<IndexMeta, StorageError> {
    let query = format!(
        "SELECT index_id, index_type, key_schema, projection, propagation_delay_ms \
         FROM {catalog_keyspace}.indexes WHERE table_id = ? AND index_name = ?"
    );

    let rows = query_rows(
        session,
        &query,
        query_values!(table_id, index_name),
        "fetch_index_by_name",
    )
    .await?;

    let row = rows
        .into_iter()
        .next()
        .ok_or_else(|| StorageError::IndexNotFound(index_name.to_owned()))?;

    let index_id: String = get_column(&row, "index_id", "fetch_index_by_name")?;
    let index_type: String = get_column(&row, "index_type", "fetch_index_by_name")?;
    let key_schema_text: String = get_column(&row, "key_schema", "fetch_index_by_name")?;
    let projection_text: String = get_column(&row, "projection", "fetch_index_by_name")?;
    let propagation_delay_ms: Option<i32> = row.get_by_name("propagation_delay_ms").ok().flatten();

    let key_schema: Vec<KeySchemaElement> =
        serde_json::from_str(&key_schema_text).map_err(|e| {
            tracing::error!("fetch_index_by_name deserialize key_schema: {e}");
            StorageError::Internal("Database error".to_owned())
        })?;

    let projection: Projection = serde_json::from_str(&projection_text).map_err(|e| {
        tracing::error!("fetch_index_by_name deserialize projection: {e}");
        StorageError::Internal("Database error".to_owned())
    })?;

    Ok(IndexMeta {
        index_name: index_name.to_owned(),
        index_id,
        index_type,
        key_schema,
        projection,
        propagation_delay_ms,
    })
}

/// Project an item according to an index's projection configuration.
///
/// Returns the projected item containing only the attributes that should be
/// stored in the index table's `item_data` column.
pub(crate) fn project_item_for_index(
    item: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    projection: &Projection,
) -> Item {
    match projection.projection_type {
        ProjectionType::All => item.clone(),
        ProjectionType::KeysOnly => {
            let mut projected = Item::new();
            // Include base table keys + index keys
            for ks in base_ks.iter().chain(index_ks.iter()) {
                if let Some(v) = item.get(&ks.attribute_name) {
                    projected.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            projected
        }
        ProjectionType::Include => {
            // Base keys + index keys + non-key attributes
            let mut projected = Item::new();
            for ks in base_ks.iter().chain(index_ks.iter()) {
                if let Some(v) = item.get(&ks.attribute_name) {
                    projected.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            if let Some(ref attrs) = projection.non_key_attributes {
                for attr in attrs {
                    if let Some(v) = item.get(attr) {
                        projected.insert(attr.clone(), v.clone());
                    }
                }
            }
            projected
        }
    }
}

/// Check if an item has all the key attributes required by an index.
pub(crate) fn item_has_index_keys(item: &Item, index_ks: &[KeySchemaElement]) -> bool {
    index_ks
        .iter()
        .all(|ks| item.contains_key(&ks.attribute_name))
}

/// Whether two images of one base item map to the same index-table row.
///
/// The index row's primary key is the index key attributes followed by the
/// base key attributes, so the rows coincide exactly when every one of those
/// attributes has the same value in both images.
pub(crate) fn same_index_row(
    old: &Item,
    new: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
) -> bool {
    index_ks
        .iter()
        .chain(base_ks.iter())
        .all(|ks| old.get(&ks.attribute_name) == new.get(&ks.attribute_name))
}

/// Compute the effective propagation delay for an index.
///
/// Per-GSI setting overrides the system default. `Some(0)` = sync, `None` = use default.
pub(crate) fn effective_delay(idx: &IndexMeta, system_default: u64) -> u64 {
    match idx.propagation_delay_ms {
        Some(0) => 0,
        #[allow(clippy::cast_sign_loss)]
        Some(ms) if ms > 0 => ms as u64,
        Some(_) => system_default, // Negative values treated as "use system default".
        None => system_default,
    }
}

/// Synchronously update index tables for indexes with zero propagation delay.
///
/// Called within the same LOGGED BATCH as the base table write.
/// Only processes indexes where `effective_delay == 0`. Async indexes are
/// handled by async queue (Phase 2).
///
/// Adds parameterized statements to the batch builder. The statements take
/// the batch's write timestamp; [`sync_indexes_at`] gives them one of their own.
#[allow(clippy::too_many_arguments)]
pub fn sync_indexes(
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    base_key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    indexes: &[IndexMeta],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_default_delay: u64,
) -> Result<(), StorageError> {
    sync_indexes_at(
        batch,
        account_keyspace,
        base_key_schema,
        attr_defs,
        indexes,
        old_item,
        new_item,
        system_default_delay,
        None,
    )
}

/// [`sync_indexes`] with `stamp`, when set, as the write timestamp of each
/// index statement (`USING TIMESTAMP`). The other statements of the batch,
/// such as queue rows and stream records, then keep Cassandra's timestamp. A
/// batch with a timestamp of its own must pass `None`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sync_indexes_at(
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    base_key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    indexes: &[IndexMeta],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_default_delay: u64,
    stamp: Option<i64>,
) -> Result<(), StorageError> {
    for idx in indexes {
        if idx.index_type != "LSI" && effective_delay(idx, system_default_delay) != 0 {
            continue; // Async — handled after commit. LSIs are always synchronous.
        }
        let idx_table = index_table_name(&idx.index_id);
        let idx_sks = all_sort_key_info(&idx.key_schema, attr_defs);
        let base_sks = all_sort_key_info(base_key_schema, attr_defs);

        let old_indexed = old_item.filter(|old| item_has_index_keys(old, &idx.key_schema));
        let new_indexed = new_item.filter(|new| item_has_index_keys(new, &idx.key_schema));

        // Every statement in a batch shares the batch's write timestamp, and
        // a tombstone wins over a cell at the same timestamp, so deleting and
        // re-inserting one index row in the same batch leaves the row deleted.
        // When the old and new images address the same index row, the INSERT
        // alone rewrites every column of that row.
        let same_row = match (old_indexed, new_indexed) {
            (Some(old), Some(new)) => same_index_row(old, new, &idx.key_schema, base_key_schema),
            _ => false,
        };

        // Delete old index row if the old item had index keys
        if let Some(old) = old_indexed
            && !same_row
        {
            delete_index_row_multi(
                batch,
                account_keyspace,
                &idx_table,
                old,
                &idx.key_schema,
                base_key_schema,
                &idx_sks,
                &base_sks,
                stamp,
            )?;
        }

        // Insert new index row if the new item has index keys
        if let Some(new) = new_indexed {
            let projected =
                project_item_for_index(new, &idx.key_schema, base_key_schema, &idx.projection);
            insert_index_row_multi(
                batch,
                account_keyspace,
                &idx_table,
                new,
                &projected,
                &idx.key_schema,
                base_key_schema,
                &idx_sks,
                &base_sks,
                stamp,
            )?;
        }
    }
    Ok(())
}

/// Enqueue one `gsi_pending` row per async GSI into the in-progress logged
/// batch. Returns the number of rows enqueued.
///
/// Must be called before the batch is executed so the pending rows commit
/// atomically with the base write. LSIs and delay=0 GSIs are skipped (they are
/// handled synchronously by `sync_indexes`).
///
/// `index_stamp` is the write timestamp the worker gives the index rows when
/// it applies the entry: the base-row version this mutation produced (see
/// `data::version`), so entries for one item resolve in version order on the
/// index table whatever order the worker meets them in.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enqueue_async_indexes(
    session: &std::sync::Arc<crate::cassandra_util::CassandraSession>,
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    key_info: &extenddb_core::types::TableKeyInfo,
    indexes: &[IndexMeta],
    old_item: Option<&extenddb_core::types::Item>,
    new_item: Option<&extenddb_core::types::Item>,
    system_default_delay: u64,
    index_stamp: i64,
) -> Result<usize, StorageError> {
    queue_async_indexes(
        Some((session, true)),
        batch,
        account_keyspace,
        key_info,
        indexes,
        old_item,
        new_item,
        system_default_delay,
        index_stamp,
    )
    .await
}

/// How a delete's effects read the GSI queue's `last_ready_at`.
#[derive(Clone, Copy)]
pub(crate) enum QueueRead {
    /// Not at all: rows of the same size, to size the batches before any
    /// write (`size_async_indexes`).
    Size,
    /// After the delete changed the item (`enqueue_async_indexes`).
    AfterItemWrite,
    /// After the delete's only write, its hold or TTL claim
    /// (`enqueue_async_indexes_held`).
    AfterHold,
}

/// [`enqueue_async_indexes`] for a delete whose only write so far is its
/// hold or its TTL claim: a failed read of `last_ready_at` keeps its own
/// class, since the item has not changed and the delete releases the hold.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enqueue_async_indexes_held(
    session: &std::sync::Arc<crate::cassandra_util::CassandraSession>,
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    key_info: &extenddb_core::types::TableKeyInfo,
    indexes: &[IndexMeta],
    old_item: Option<&extenddb_core::types::Item>,
    new_item: Option<&extenddb_core::types::Item>,
    system_default_delay: u64,
    index_stamp: i64,
) -> Result<usize, StorageError> {
    queue_async_indexes(
        Some((session, false)),
        batch,
        account_keyspace,
        key_info,
        indexes,
        old_item,
        new_item,
        system_default_delay,
        index_stamp,
    )
    .await
}

/// [`enqueue_async_indexes`] without its read of `last_ready_at`, which it
/// takes as 0: rows of the same size, for a caller that sizes its batches
/// before it writes and builds the rows it runs after its write.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn size_async_indexes(
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    key_info: &extenddb_core::types::TableKeyInfo,
    indexes: &[IndexMeta],
    old_item: Option<&extenddb_core::types::Item>,
    new_item: Option<&extenddb_core::types::Item>,
    system_default_delay: u64,
    index_stamp: i64,
) -> Result<usize, StorageError> {
    queue_async_indexes(
        None,
        batch,
        account_keyspace,
        key_info,
        indexes,
        old_item,
        new_item,
        system_default_delay,
        index_stamp,
    )
    .await
}

/// The queue rows of [`enqueue_async_indexes`], reading `last_ready_at`
/// through the session when given, and answering a failed read as an error
/// after a write (`cassandra_util::written`) when its flag is set.
#[allow(clippy::too_many_arguments)]
async fn queue_async_indexes(
    session: Option<(
        &std::sync::Arc<crate::cassandra_util::CassandraSession>,
        bool,
    )>,
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    key_info: &extenddb_core::types::TableKeyInfo,
    indexes: &[IndexMeta],
    old_item: Option<&extenddb_core::types::Item>,
    new_item: Option<&extenddb_core::types::Item>,
    system_default_delay: u64,
    index_stamp: i64,
) -> Result<usize, StorageError> {
    use crate::gsi_queue::{GsiApplyContext, GsiIndexDef, jitter_delay_ms, partition_for};
    use extenddb_storage::util::composite_pk_to_text;

    let mut enqueued = 0usize;

    for idx in indexes {
        if idx.index_type == "LSI" {
            continue;
        }
        let delay = effective_delay(idx, system_default_delay);
        if delay == 0 {
            continue;
        }

        let context = GsiApplyContext {
            base_key_schema: key_info.key_schema.clone(),
            attribute_definitions: key_info.attribute_definitions.clone(),
            index: GsiIndexDef {
                index_id: idx.index_id.clone(),
                key_schema: idx.key_schema.clone(),
                projection: idx.projection.clone(),
            },
            index_stamp: Some(index_stamp),
        };

        let context_json =
            serde_json::to_string(&context).map_err(|e| StorageError::Internal(e.to_string()))?;
        let old_json = old_item
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let new_json = new_item
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let base_item = new_item.or(old_item);
        let worker_partition = match base_item {
            Some(item) => partition_for(&composite_pk_to_text(item, &key_info.key_schema)?),
            None => 0,
        };

        // Read last_ready_at for this partition (O(1) static column lookup).
        let last_ready_at = if let Some((session, item_written)) = session {
            use cdrs_tokio::query_values;
            use cdrs_tokio::types::IntoRustByName as _;
            let cql = format!(
                "SELECT last_ready_at FROM {account_keyspace}.gsi_pending \
                 WHERE worker_partition = ? LIMIT 1"
            );
            let rows = crate::cassandra_util::query_rows::<StorageError>(
                session,
                &cql,
                query_values!(worker_partition),
                "enqueue_async_indexes",
            )
            .await
            .and_then(|rows| {
                crate::test_hooks::read_after_write_error(account_keyspace).map_or(Ok(rows), Err)
            })
            // An unclaimed write and a delete within the batch budget commit
            // their base row through a lightweight transaction before this
            // read, so a failed read answers as an error after a write (#1702).
            // A claimed write reads after its TTL claim and before its batch,
            // so it also answers so, although the item has not changed. A delete
            // whose only write is its hold or its TTL claim reads through
            // `enqueue_async_indexes_held` and keeps the read's class, and a
            // delete sizes its rows before any write with `size_async_indexes`.
            .map_err(|error| {
                if item_written {
                    crate::cassandra_util::written(error)
                } else {
                    error
                }
            })?;
            rows.into_iter()
                .next()
                .and_then(|row| row.get_by_name("last_ready_at").ok().flatten())
                .unwrap_or(0)
        } else {
            0
        };

        let now_ms = crate::cassandra_util::now_millis();
        #[allow(clippy::cast_possible_wrap)]
        let jittered_ms = now_ms + jitter_delay_ms(delay) as i64;
        // Clamp: ready_at must be >= last_ready_at + 1 to preserve causal ordering
        // across concurrent ExtendDB instances. last_ready_at is updated atomically
        // in the same logged batch via the INSERT (static columns can be set in INSERT).
        let ready_at_ms = jittered_ms.max(last_ready_at + 1);

        // Include last_ready_at in the INSERT — Cassandra allows setting static columns
        // directly in an INSERT, avoiding a separate UPDATE that would create a ghost row.
        let insert_cql = format!(
            "INSERT INTO {account_keyspace}.gsi_pending \
             (worker_partition, last_ready_at, ready_at, id, table_id, old_item, new_item, index_context) \
             VALUES (?, ?, ?, now(), ?, ?, ?, ?)"
        );
        let insert_qv = cdrs_tokio::query::QueryValues::SimpleValues(vec![
            cdrs_tokio::types::value::Value::from(worker_partition),
            cdrs_tokio::types::value::Value::from(ready_at_ms),
            cdrs_tokio::types::value::Value::from(ready_at_ms),
            cdrs_tokio::types::value::Value::from(key_info.table_id.as_str()),
            match old_json {
                Some(ref s) => cdrs_tokio::types::value::Value::from(s.as_str()),
                None => cdrs_tokio::types::value::Value::NotSet,
            },
            match new_json {
                Some(ref s) => cdrs_tokio::types::value::Value::from(s.as_str()),
                None => cdrs_tokio::types::value::Value::NotSet,
            },
            cdrs_tokio::types::value::Value::from(context_json.as_str()),
        ]);

        let old = std::mem::take(batch);
        *batch = old.add_query(insert_cql, insert_qv);

        enqueued += 1;
    }

    Ok(enqueued)
}

/// Delete a row from an index table using index keys and base table keys.
///
/// Adds a parameterized DELETE statement to the batch. Cassandra requires ALL
/// PRIMARY KEY columns for DELETE. `stamp`, when set, is the statement's own
/// write timestamp (`USING TIMESTAMP`); a batch that carries a timestamp of
/// its own must pass `None`, since Cassandra refuses a batch with both.
#[allow(clippy::too_many_arguments)]
pub(crate) fn delete_index_row_multi(
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    idx_table: &str,
    item: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    idx_sks: &[(&str, ScalarAttributeType)],
    base_sks: &[(&str, ScalarAttributeType)],
    stamp: Option<i64>,
) -> Result<(), StorageError> {
    let idx_pk_text = composite_pk_to_text(item, index_ks)?;
    let base_pk_text = composite_pk_to_text(item, base_ks)?;

    let mut where_cols = vec!["pk = ?".to_owned()];
    let mut values: Vec<cdrs_tokio::types::value::Value> =
        vec![cdrs_tokio::types::value::Value::from(idx_pk_text.as_str())];

    // Index sort keys (clustering)
    for (i, &(sk_name, sk_type)) in idx_sks.iter().enumerate() {
        let col = if i == 0 {
            sk_column(sk_type).to_owned()
        } else {
            sk_column_n(i, sk_type)
        };
        where_cols.push(format!("{col} = ?"));
        if let Some(sk_val) = item.get(sk_name) {
            let sk = parse_sk(sk_val, sk_type)?;
            values.push(sk_to_value(&sk));
        } else {
            values.push(cdrs_tokio::types::value::Value::NotSet);
        }
    }

    // Base partition key (clustering)
    where_cols.push("base_pk = ?".to_owned());
    values.push(cdrs_tokio::types::value::Value::from(base_pk_text.as_str()));

    // Base sort keys (clustering)
    for (i, &(sk_name, sk_type)) in base_sks.iter().enumerate() {
        let col = if i == 0 {
            format!("base_{}", sk_column(sk_type))
        } else {
            format!("base_{}", sk_column_n(i, sk_type))
        };
        where_cols.push(format!("{col} = ?"));
        if let Some(sk_val) = item.get(sk_name) {
            let sk = parse_sk(sk_val, sk_type)?;
            values.push(sk_to_value(&sk));
        } else {
            values.push(cdrs_tokio::types::value::Value::NotSet);
        }
    }

    let using = if let Some(stamp) = stamp {
        values.insert(0, cdrs_tokio::types::value::Value::from(stamp));
        " USING TIMESTAMP ?"
    } else {
        ""
    };
    let cql = format!(
        "DELETE FROM {}.{}{} WHERE {}",
        account_keyspace,
        idx_table,
        using,
        where_cols.join(" AND ")
    );
    let qv = cdrs_tokio::query::QueryValues::SimpleValues(values);
    let old = std::mem::take(batch);
    *batch = old.add_query(cql, qv);
    Ok(())
}

/// Insert a row into an index table with multi-part key support.
///
/// Adds a parameterized INSERT statement to the batch. `stamp` is the
/// statement's own write timestamp, as for [`delete_index_row_multi`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_index_row_multi(
    batch: &mut BatchQueryBuilder,
    account_keyspace: &str,
    idx_table: &str,
    item: &Item,
    projected: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    idx_sks: &[(&str, ScalarAttributeType)],
    base_sks: &[(&str, ScalarAttributeType)],
    stamp: Option<i64>,
) -> Result<(), StorageError> {
    let idx_pk_text = composite_pk_to_text(item, index_ks)?;
    let base_pk_text = composite_pk_to_text(item, base_ks)?;

    let item_json =
        serde_json::to_string(projected).map_err(|e| StorageError::Internal(e.to_string()))?;

    let mut cols = vec!["pk".to_owned()];
    let mut values: Vec<cdrs_tokio::types::value::Value> =
        vec![cdrs_tokio::types::value::Value::from(idx_pk_text.as_str())];

    // Index SK values
    for (i, &(sk_name, sk_type)) in idx_sks.iter().enumerate() {
        cols.push(sk_column_n(i, sk_type));
        if let Some(sk_val) = item.get(sk_name) {
            values.push(sk_to_value(&parse_sk(sk_val, sk_type)?));
        } else {
            values.push(cdrs_tokio::types::value::Value::NotSet);
        }
    }

    // Base keys
    cols.push("base_pk".to_owned());
    values.push(cdrs_tokio::types::value::Value::from(base_pk_text.as_str()));

    for (i, &(sk_name, sk_type)) in base_sks.iter().enumerate() {
        let col = if i == 0 {
            format!("base_{}", sk_column(sk_type))
        } else {
            format!("base_{}", sk_column_n(i, sk_type))
        };
        cols.push(col);
        if let Some(sk_val) = item.get(sk_name) {
            values.push(sk_to_value(&parse_sk(sk_val, sk_type)?));
        } else {
            values.push(cdrs_tokio::types::value::Value::NotSet);
        }
    }

    cols.push("item_data".to_owned());
    values.push(item_json.as_str().into());

    let placeholders = vec!["?"; cols.len()].join(", ");
    let using = if let Some(stamp) = stamp {
        values.push(cdrs_tokio::types::value::Value::from(stamp));
        " USING TIMESTAMP ?"
    } else {
        ""
    };
    let cql = format!(
        "INSERT INTO {}.{} ({}) VALUES ({}){}",
        account_keyspace,
        idx_table,
        cols.join(", "),
        placeholders,
        using
    );
    let qv = cdrs_tokio::query::QueryValues::SimpleValues(values);
    let old = std::mem::take(batch);
    *batch = old.add_query(cql, qv);
    Ok(())
}

/// Convert a `SortKeyValue` to a `cdrs_tokio` bound `Value`.
pub(crate) fn sk_to_value(sk: &SortKeyValue) -> cdrs_tokio::types::value::Value {
    match sk {
        SortKeyValue::S(s) => s.as_str().into(),
        SortKeyValue::N(n) => super::decimal_to_value(n),
        SortKeyValue::B(b) => {
            cdrs_tokio::types::value::Value::from(cdrs_tokio::types::blob::Blob::new(b.clone()))
        }
    }
}

/// Delete index metadata and drop index data tables for a given table.
///
/// Called by:
/// - `process_control_plane_transitions` when table is DELETING → deleted
/// - `update_table` when GSI is deleted via `UpdateTable` API
///
/// Returns list of index IDs that were deleted (for caller logging/tracking).
pub(crate) async fn delete_indexes_for_table(
    session: &Arc<CassandraSession>,
    catalog_keyspace: &str,
    account_keyspace: &str,
    table_id: &str,
    engine: &crate::CassandraEngine,
) -> Result<Vec<String>, StorageError> {
    // Collect index IDs
    let index_query = format!("SELECT index_id FROM {catalog_keyspace}.indexes WHERE table_id = ?");

    let rows = query_rows(
        session,
        &index_query,
        query_values!(table_id),
        "delete_indexes_for_table",
    )
    .await?;

    let mut index_ids = Vec::new();
    for row in rows {
        let index_id: String = get_column(&row, "index_id", "delete_indexes_for_table")?;
        index_ids.push(index_id);
    }

    // Delete index metadata from catalog
    let delete_query = format!("DELETE FROM {catalog_keyspace}.indexes WHERE table_id = ?");

    crate::cassandra_util::execute(
        session,
        &delete_query,
        query_values!(table_id),
        "delete_indexes_for_table",
    )
    .await?;

    // Drop index data tables
    for index_id in &index_ids {
        engine
            .drop_index_data_table(account_keyspace, index_id)
            .await?;
    }

    Ok(index_ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{AttributeValue, KeyType, ProjectionType};

    #[test]
    fn test_project_item_keys_only() {
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S("test".to_owned()));
        item.insert("sk".to_owned(), AttributeValue::N("123".to_owned()));
        item.insert("data".to_owned(), AttributeValue::S("value".to_owned()));

        let base_ks = vec![
            KeySchemaElement {
                attribute_name: "pk".to_owned(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".to_owned(),
                key_type: KeyType::Range,
            },
        ];

        let index_ks = vec![KeySchemaElement {
            attribute_name: "gsi_pk".to_owned(),
            key_type: KeyType::Hash,
        }];

        let projection = Projection {
            projection_type: ProjectionType::KeysOnly,
            non_key_attributes: None,
        };

        item.insert(
            "gsi_pk".to_owned(),
            AttributeValue::S("gsi_value".to_owned()),
        );

        let projected = project_item_for_index(&item, &index_ks, &base_ks, &projection);

        assert_eq!(projected.len(), 3);
        assert!(projected.contains_key("pk"));
        assert!(projected.contains_key("sk"));
        assert!(projected.contains_key("gsi_pk"));
        assert!(!projected.contains_key("data"));
    }

    #[test]
    fn test_item_has_index_keys() {
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S("test".to_owned()));
        item.insert("gsi_pk".to_owned(), AttributeValue::S("value".to_owned()));

        let index_ks = vec![KeySchemaElement {
            attribute_name: "gsi_pk".to_owned(),
            key_type: KeyType::Hash,
        }];

        assert!(item_has_index_keys(&item, &index_ks));

        let missing_ks = vec![KeySchemaElement {
            attribute_name: "missing".to_owned(),
            key_type: KeyType::Hash,
        }];

        assert!(!item_has_index_keys(&item, &missing_ks));
    }

    #[test]
    fn test_effective_delay() {
        let idx = IndexMeta {
            index_name: "test".to_owned(),
            index_id: "id".to_owned(),
            index_type: "GSI".to_owned(),
            key_schema: vec![],
            projection: Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            },
            propagation_delay_ms: Some(0),
        };

        assert_eq!(effective_delay(&idx, 1000), 0);

        let idx_with_delay = IndexMeta {
            propagation_delay_ms: Some(500),
            ..idx.clone()
        };
        assert_eq!(effective_delay(&idx_with_delay, 1000), 500);

        let idx_default = IndexMeta {
            propagation_delay_ms: None,
            ..idx
        };
        assert_eq!(effective_delay(&idx_default, 1000), 1000);
    }
}
