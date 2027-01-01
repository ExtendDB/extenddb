// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! GSI/LSI index maintenance for the SQLite backend.
//!
//! Synchronous indexes (LSIs and zero-delay GSIs) are reconciled in the base
//! write transaction. Async GSIs are deferred via the `gsi_pending` queue —
//! **one self-describing row per index**: each row snapshots the base key
//! schema, attribute definitions, and its single target index definition, so
//! the worker applies with zero catalog reads. Each row carries its index's own
//! (jittered) propagation delay, and `ready_at` is kept monotonic within the
//! base key's `worker_partition` so jitter cannot reorder updates to one item.
//! Index key columns follow D2 — `N` keys are stored as the order-preserving
//! TEXT encoding, `S` as TEXT, `B` as BLOB — via [`sk_bound`].

use extenddb_core::types::{
    AttributeDefinition, Item, KeySchemaElement, Projection, ProjectionType, ScalarAttributeType,
    TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{composite_pk_to_text, parse_sk, sk_column, sk_column_n};
use serde::{Deserialize, Serialize};

use super::{BoundValue, all_sort_key_info, index_table_name, sk_bound};

/// Number of partitions a base key can hash to. Updates to one base item share
/// a partition; `ready_at` is clamped monotonic within a partition so the
/// single drain worker (which orders by `id`) applies them in order. More
/// partitions reduce false serialization between unrelated keys; there is no
/// concurrency cost because SQLite has a single writer.
const NUM_PARTITIONS: u64 = 16;

/// Stable partition for a base-table key (FNV-1a, mapped to a partition). A
/// local hash keeps the mapping fixed for a key across builds (`std`'s hasher
/// is not guaranteed stable).
fn partition_for(base_pk_text: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325; // FNV-1a offset basis
    for byte in base_pk_text.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3); // FNV prime
    }
    (hash % NUM_PARTITIONS) as i64
}

/// The delay a write must use for its base item. At a system delay of 0 a write
/// applies index rows inline, which would run ahead of rows an earlier positive
/// delay queued for the same base item, and the worker would later apply the older
/// image over the newer one. While the table has a queued row for the same base
/// key, answer 1 so the write queues behind it (the monotonic `ready_at` clamp
/// keeps the order). Rows for other keys and other tables do not matter.
// shortcut: SQLite's `instr` narrows the partition's queued rows to those whose
// JSON holds the key's attribute text, and Rust confirms each one, so the cost is
// a text scan of the partition's rows with no JSON parse for rows of other keys.
// Revisit with a base-key column on `gsi_pending` if queues of tens of thousands
// of rows at delay 0 turn out to be common.
pub(crate) async fn delay_behind_queue(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    table_id: &str,
    base_key_schema: &[KeySchemaElement],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_delay: u64,
) -> Result<u64, StorageError> {
    let Some(item) = new_item.or(old_item) else {
        return Ok(system_delay);
    };
    if system_delay != 0 {
        return Ok(system_delay);
    }
    let partition = partition_for(&composite_pk_to_text(item, base_key_schema)?);
    // `sql` is built from constant text only; the key text is bound. A queued row for
    // this key holds each key attribute exactly as serialized here.
    let mut sql = String::from(
        "SELECT old_item, new_item FROM gsi_pending WHERE table_id = ? AND worker_partition = ?",
    );
    let mut fragments = Vec::with_capacity(base_key_schema.len());
    for ks in base_key_schema {
        if let Some(value) = item.get(&ks.attribute_name) {
            sql.push_str(" AND instr(COALESCE(new_item, old_item), ?) > 0");
            fragments.push(format!(
                "{}:{}",
                serde_json::to_string(&ks.attribute_name)
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
                serde_json::to_string(value).map_err(|e| StorageError::Internal(e.to_string()))?
            ));
        }
    }
    let mut query = sqlx::query_as(sqlx::AssertSqlSafe(sql))
        .bind(table_id)
        .bind(partition);
    for fragment in &fragments {
        query = query.bind(fragment);
    }
    let rows: Vec<(Option<String>, Option<String>)> = query
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::sqlite_util::map_sqlx_err)?;
    for json in rows.iter().filter_map(|(o, n)| n.as_ref().or(o.as_ref())) {
        let queued: Item =
            serde_json::from_str(json).map_err(|e| StorageError::Internal(e.to_string()))?;
        if base_key_schema
            .iter()
            .all(|ks| queued.get(&ks.attribute_name) == item.get(&ks.attribute_name))
        {
            return Ok(1);
        }
    }
    Ok(0)
}

/// Jittered propagation delay (ms), uniform in `[delay_ms / 2, delay_ms]`.
///
/// Simulates DynamoDB's eventual-consistency variability (a fixed delay is
/// perfectly predictable) while keeping the configured delay a meaningful lower
/// bound — jittering all the way to ~0 would make the delay almost meaningless.
/// `delay_ms <= 1` is returned unchanged. Callers only enqueue async indexes,
/// so `delay_ms >= 1`.
fn jitter_delay_ms(delay_ms: u64) -> u64 {
    if delay_ms <= 1 {
        delay_ms
    } else {
        use rand::Rng;
        rand::rng().random_range(delay_ms / 2 + 1..=delay_ms)
    }
}

/// A single target index definition, snapshotted at enqueue time. The
/// propagation delay is not stored — it is already encoded in the row's
/// `ready_at`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct GsiIndexDef {
    pub(crate) index_id: String,
    pub(crate) key_schema: Vec<KeySchemaElement>,
    pub(crate) projection: Projection,
}

/// Self-describing apply context serialized into `gsi_pending.index_context`.
/// One per row → exactly one target index, so the worker needs no catalog read.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct GsiApplyContext {
    pub(crate) base_key_schema: Vec<KeySchemaElement>,
    pub(crate) attribute_definitions: Vec<AttributeDefinition>,
    pub(crate) index: GsiIndexDef,
}

/// What one `gsi_pending` row asks the worker to do: maintain a GSI, or maintain a
/// vector index. One queue serves both so that updates to a single base item stay
/// ordered across index kinds, which two queues drained independently could not
/// guarantee.
///
/// `untagged` is load-bearing, not stylistic. A GSI context serializes to exactly
/// the bytes it did before this enum existed, so rows already on disk from an
/// earlier version still deserialize, and rows written now are still readable by
/// one. That matters more than it looks: an unparseable `index_context` is treated
/// as a poison row and *dropped*, so a tagged representation would silently discard
/// every in-flight GSI update across an upgrade.
///
/// The variants are unambiguous by shape rather than by tag: a GSI context requires
/// `index` and a vector context requires `vector`, and no writer emits the other's
/// field, so for any context this code produces exactly one variant matches.
/// `pending_context_tests` pins both directions, including a verbatim legacy payload.
///
/// To be exact rather than reassuring: a hand-corrupted payload carrying BOTH fields
/// would match `Gsi`, because untagged tries variants in declaration order and
/// ignores unknown fields. That is unreachable from any serializer here, and a
/// genuinely malformed context is already dropped as a poison row, so it is a
/// property of the representation worth knowing rather than a case to defend.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum PendingApplyContext {
    Gsi(GsiApplyContext),
    Vector(extenddb_storage::vector_lifecycle::VectorApplyContext),
}

impl PendingApplyContext {
    /// The base table's key schema, which both kinds carry and the queue needs in
    /// order to place the row in its base key's partition.
    fn base_key_schema(&self) -> &[KeySchemaElement] {
        match self {
            Self::Gsi(c) => &c.base_key_schema,
            Self::Vector(c) => &c.base_key_schema,
        }
    }
}

/// Apply one claimed row to whichever index kind it describes.
///
/// Both arms tolerate a data table that no longer exists, so a base table or index
/// dropped while a row was in flight is applied-as-skip rather than logged and
/// dropped as unprocessable.
// The GSI propagation worker's apply path; wasm32 runs no worker.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn apply_pending_context(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    context: &PendingApplyContext,
) -> Result<(), StorageError> {
    match context {
        PendingApplyContext::Gsi(c) => apply_claimed_row(tx, old_item, new_item, c).await,
        PendingApplyContext::Vector(c) => {
            super::vector_index::apply_vector_context(tx, old_item, new_item, c).await
        }
    }
}

/// Metadata for a single index, used on the write path and by the GSI worker.
pub(crate) struct IndexMeta {
    pub(super) index_id: String,
    pub(super) index_name: String,
    pub(super) index_type: String,
    pub(super) key_schema: Vec<KeySchemaElement>,
    pub(super) projection: Projection,
    /// Per-GSI propagation delay (ms). `None` = use system default; `Some(0)` =
    /// synchronous.
    pub(super) propagation_delay_ms: Option<i64>,
    /// The table's attribute definitions, read with the index rows rather than
    /// taken from the cached `TableKeyInfo`. An UpdateTable that adds a GSI adds
    /// its key attributes' definitions too, and the engine drops its cached key
    /// info only when the UpdateTable returns, so a write in between would build
    /// the index row without the columns of a sort key it does not know the type
    /// of.
    pub(super) attribute_definitions: Vec<AttributeDefinition>,
}

/// The table's attribute definitions as of the write's index read, falling back
/// to the cached set when the table has no secondary index to have carried them.
pub(crate) fn fresh_attr_defs<'a>(
    indexes: &'a [IndexMeta],
    cached: &'a [AttributeDefinition],
) -> &'a [AttributeDefinition] {
    indexes.first().map_or(cached, |i| &i.attribute_definitions)
}

/// Fetch all index metadata for a table from the catalog.
pub(crate) async fn fetch_indexes_for_table(
    table_id: &str,
    pool: &sqlx::SqlitePool,
) -> Result<Vec<IndexMeta>, StorageError> {
    type Row = (String, String, String, String, String, Option<i64>, String);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT i.index_id, i.index_name, i.index_type, i.key_schema, i.projection, \
                i.propagation_delay_ms, t.attribute_definitions \
         FROM indexes i JOIN tables t ON t.table_id = i.table_id WHERE i.table_id = ?",
    )
    .bind(table_id)
    .fetch_all(pool)
    .await
    .map_err(crate::sqlite_util::map_sqlx_err)?;

    rows.into_iter()
        .map(|(index_id, index_name, index_type, ks, proj, delay, ad)| {
            Ok(IndexMeta {
                index_id,
                index_name,
                index_type,
                key_schema: serde_json::from_str(&ks)
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
                projection: serde_json::from_str(&proj)
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
                propagation_delay_ms: delay,
                attribute_definitions: serde_json::from_str(&ad)
                    .map_err(|e| StorageError::Internal(e.to_string()))?,
            })
        })
        .collect()
}

/// Effective GSI propagation delay (ms): per-GSI override, else system default.
/// `Some(0)` forces synchronous; negative is treated as "use system default".
pub(crate) fn effective_delay(idx: &IndexMeta, system_default: u64) -> u64 {
    match idx.propagation_delay_ms {
        Some(0) => 0,
        Some(ms) if ms > 0 => ms as u64,
        _ => system_default,
    }
}

/// Enqueue async GSI propagation for a write: **one self-describing
/// `gsi_pending` row per async index**, each honoring its own effective delay.
///
/// Returns the number of rows enqueued so callers can skip waking the worker
/// when nothing was queued. Must run inside the base write transaction so the
/// pending rows commit atomically with the item mutation.
pub(crate) async fn enqueue_async_indexes(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    key_info: &TableKeyInfo,
    indexes: &[IndexMeta],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_default_delay: u64,
) -> Result<usize, StorageError> {
    let system_default_delay = delay_behind_queue(
        tx,
        &key_info.table_id,
        &key_info.key_schema,
        old_item,
        new_item,
        system_default_delay,
    )
    .await?;
    let mut enqueued = 0usize;
    for idx in indexes {
        if idx.index_type == "LSI" {
            continue; // LSIs are always synchronous.
        }
        let delay = effective_delay(idx, system_default_delay);
        if delay == 0 {
            continue; // Synchronous GSI — handled in-txn by sync_indexes.
        }
        let context = GsiApplyContext {
            base_key_schema: key_info.key_schema.clone(),
            attribute_definitions: idx.attribute_definitions.clone(),
            index: GsiIndexDef {
                index_id: idx.index_id.clone(),
                key_schema: idx.key_schema.clone(),
                projection: idx.projection.clone(),
            },
        };
        enqueue_pending_row(
            tx,
            &key_info.table_id,
            old_item,
            new_item,
            delay,
            &PendingApplyContext::Gsi(context),
        )
        .await?;
        enqueued += 1;
    }
    Ok(enqueued)
}

/// Insert one self-describing `gsi_pending` row inside the base write transaction
/// (zero crash window). Shared by the GSI and vector write paths, which is what puts
/// both index kinds in one totally ordered queue.
///
/// `delay_ms` is the effective delay; a jitter in `[delay/2, delay]` is applied.
/// `ready_at` is clamped to `max(now + jitter, MAX(ready_at) in the base key's
/// partition)` so a later write that draws a smaller jitter can never become
/// eligible before an earlier one — preserving per-key FIFO when the worker drains
/// the partition in `id` order.
pub(crate) async fn enqueue_pending_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    table_id: &str,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    delay_ms: u64,
    context: &PendingApplyContext,
) -> Result<(), StorageError> {
    let old_json = old_item
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let new_json = new_item
        .map(serde_json::to_string)
        .transpose()
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    let context_json =
        serde_json::to_string(context).map_err(|e| StorageError::Internal(e.to_string()))?;

    // Route all updates for one base item to a single partition (per-key FIFO).
    // The base key is immutable: `new_item` carries it for puts/updates,
    // `old_item` for deletes. Both context kinds describe the same base table, so
    // a GSI row and a vector row for one item hash to the same partition and stay
    // mutually ordered.
    let worker_partition = match new_item.or(old_item) {
        Some(item) => partition_for(&composite_pk_to_text(item, context.base_key_schema())?),
        None => 0,
    };

    // ready_at as RFC 3339 so it compares correctly (lexically) against the
    // worker's RFC 3339 `now` cutoff and against other rows' ready_at.
    let jittered = jitter_delay_ms(delay_ms);
    let candidate = crate::sqlite_util::format_timestamp(
        time::OffsetDateTime::now_utc()
            + time::Duration::milliseconds(i64::try_from(jittered).unwrap_or(i64::MAX)),
    );
    // Monotonic clamp within the partition (RFC 3339 strings sort lexically).
    let part_max: Option<String> =
        sqlx::query_scalar("SELECT MAX(ready_at) FROM gsi_pending WHERE worker_partition = ?")
            .bind(worker_partition)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::sqlite_util::map_sqlx_err)?;
    let ready_at = match part_max {
        Some(prev) if prev > candidate => prev,
        _ => candidate,
    };

    sqlx::query(
        "INSERT INTO gsi_pending \
         (table_id, worker_partition, old_item, new_item, index_context, ready_at) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(table_id)
    .bind(worker_partition)
    .bind(&old_json)
    .bind(&new_json)
    .bind(&context_json)
    .bind(&ready_at)
    .execute(&mut **tx)
    .await
    .map_err(crate::sqlite_util::map_sqlx_err)?;
    Ok(())
}

/// Project an item according to an index's projection configuration.
pub(crate) fn project_item_for_index(
    item: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    projection: &Projection,
) -> Item {
    match projection.projection_type {
        ProjectionType::All => item.clone(),
        ProjectionType::KeysOnly | ProjectionType::Include => {
            let mut projected = Item::new();
            for ks in base_ks.iter().chain(index_ks.iter()) {
                if let Some(v) = item.get(&ks.attribute_name) {
                    projected.insert(ks.attribute_name.clone(), v.clone());
                }
            }
            if projection.projection_type == ProjectionType::Include
                && let Some(attrs) = &projection.non_key_attributes
            {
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

/// Whether an item carries every key attribute an index requires.
pub(crate) fn item_has_index_keys(item: &Item, index_ks: &[KeySchemaElement]) -> bool {
    index_ks
        .iter()
        .all(|ks| item.contains_key(&ks.attribute_name))
}

/// Synchronously reconcile index tables for a base-item change — but only for
/// indexes that are synchronous: LSIs (always) and GSIs whose effective delay
/// is 0. GSIs with a non-zero delay are deferred via `gsi_pending` and applied
/// by the worker, so they are skipped here.
pub(crate) async fn sync_indexes(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    base_key_schema: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
    indexes: &[IndexMeta],
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    system_default_delay: u64,
) -> Result<(), StorageError> {
    let system_default_delay = match indexes.first() {
        Some(idx) => {
            let table_id: String =
                sqlx::query_scalar("SELECT table_id FROM indexes WHERE index_id = ?")
                    .bind(&idx.index_id)
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(crate::sqlite_util::map_sqlx_err)?;
            delay_behind_queue(
                tx,
                &table_id,
                base_key_schema,
                old_item,
                new_item,
                system_default_delay,
            )
            .await?
        }
        None => system_default_delay,
    };
    let base_sks = all_sort_key_info(base_key_schema, attr_defs);
    for idx in indexes {
        if idx.index_type != "LSI" && effective_delay(idx, system_default_delay) != 0 {
            continue; // Async GSI — applied later by the propagation worker.
        }
        let idx_table = index_table_name(&idx.index_id);
        // The index's key types come from the write's own catalog read; see
        // `IndexMeta::attribute_definitions`.
        let idx_sks = all_sort_key_info(&idx.key_schema, &idx.attribute_definitions);

        if let Some(old) = old_item
            && item_has_index_keys(old, &idx.key_schema)
        {
            delete_index_row_multi(tx, &idx_table, old, base_key_schema, &base_sks).await?;
        }

        if let Some(new) = new_item
            && item_has_index_keys(new, &idx.key_schema)
        {
            let projected =
                project_item_for_index(new, &idx.key_schema, base_key_schema, &idx.projection);
            insert_index_row_multi(
                tx,
                &idx_table,
                new,
                &projected,
                &idx.key_schema,
                base_key_schema,
                &idx_sks,
                &base_sks,
            )
            .await?;
        }
    }
    Ok(())
}

/// Delete an index row identified by its base-table key columns.
pub(crate) async fn delete_index_row_multi(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    idx_table: &str,
    item: &Item,
    base_ks: &[KeySchemaElement],
    base_sks: &[(&str, ScalarAttributeType)],
) -> Result<(), StorageError> {
    let base_pk_text = composite_pk_to_text(item, base_ks)?;

    let mut where_parts = vec!["base_pk = ?".to_owned()];
    for (i, &(_, sk_type)) in base_sks.iter().enumerate() {
        where_parts.push(format!("base_{} = ?", sk_column_n(i, sk_type)));
    }
    let sql = format!(
        "DELETE FROM {idx_table} WHERE {}",
        where_parts.join(" AND ")
    );

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(base_pk_text);
    for &(sk_name, sk_type) in base_sks {
        // Bind a value for every placeholder, mirroring insert_index_row_multi:
        // a missing sort-key attribute binds an empty string rather than
        // skipping the bind (which would desynchronise placeholders and binds).
        let bound = match item.get(sk_name) {
            Some(v) => sk_bound(&parse_sk(v, sk_type)?),
            None => BoundValue::Text(String::new()),
        };
        query = super::bind_bound!(query, bound);
    }
    query
        .execute(&mut **tx)
        .await
        .map_err(crate::sqlite_util::map_sqlx_err)?;
    Ok(())
}

/// Insert (or replace) an index row for a base item.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_index_row_multi(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    idx_table: &str,
    item: &Item,
    projected: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
    idx_sks: &[(&str, ScalarAttributeType)],
    base_sks: &[(&str, ScalarAttributeType)],
) -> Result<(), StorageError> {
    let idx_pk_text = composite_pk_to_text(item, index_ks)?;
    let base_pk_text = composite_pk_to_text(item, base_ks)?;
    let item_json =
        serde_json::to_string(projected).map_err(|e| StorageError::Internal(e.to_string()))?;

    // Columns and the matching bound values, in column order.
    let mut cols = vec!["pk".to_owned()];
    let mut values: Vec<BoundValue> = vec![BoundValue::Text(idx_pk_text)];

    for (i, &(sk_name, sk_type)) in idx_sks.iter().enumerate() {
        cols.push(sk_column_n(i, sk_type));
        if let Some(v) = item.get(sk_name) {
            values.push(sk_bound(&parse_sk(v, sk_type)?));
        } else {
            values.push(BoundValue::Text(String::new()));
        }
    }

    cols.push("base_pk".to_owned());
    values.push(BoundValue::Text(base_pk_text));

    for (i, &(sk_name, sk_type)) in base_sks.iter().enumerate() {
        cols.push(format!("base_{}", sk_column_n(i, sk_type)));
        if let Some(v) = item.get(sk_name) {
            values.push(sk_bound(&parse_sk(v, sk_type)?));
        } else {
            values.push(BoundValue::Text(String::new()));
        }
    }

    cols.push("item_data".to_owned());
    values.push(BoundValue::Text(item_json));

    let placeholders = vec!["?"; cols.len()].join(", ");
    let sql = format!(
        "INSERT OR REPLACE INTO {idx_table} ({}) VALUES ({placeholders})",
        cols.join(", ")
    );

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for v in values {
        query = super::bind_bound!(query, v);
    }
    query
        .execute(&mut **tx)
        .await
        .map_err(crate::sqlite_util::map_sqlx_err)?;
    Ok(())
}

/// Helper: derive the sort-key column name used by an index data table for the
/// Nth index sort key. Exposed for query routing.
#[allow(dead_code)]
pub(crate) fn index_sk_column(index: usize, sk_type: ScalarAttributeType) -> String {
    if index == 0 {
        sk_column(sk_type).to_owned()
    } else {
        sk_column_n(index, sk_type)
    }
}

/// True if a storage error is a "missing table" error (the `_ddb_*` index table
/// or a `_vidx_*` vector table was dropped, e.g. the base table was deleted
/// while a `gsi_pending` row was in flight). Such rows are benignly skipped.
// Used only by the worker's apply path (`apply_pending_context`).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn is_no_such_table(e: &StorageError) -> bool {
    matches!(e, StorageError::Internal(msg) if msg.contains("no such table"))
}

/// Apply one claimed `gsi_pending` row to its single target index, within the
/// worker's transaction, using the row's self-describing `index_context` — no
/// catalog read. A missing index data table (the base table was deleted while
/// the row was in flight) is skipped benignly.
// Used only by the worker's apply path (`apply_pending_context`).
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn apply_claimed_row(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    old_item: Option<&Item>,
    new_item: Option<&Item>,
    context: &GsiApplyContext,
) -> Result<(), StorageError> {
    let base_sks = all_sort_key_info(&context.base_key_schema, &context.attribute_definitions);
    let idx = &context.index;
    let idx_table = index_table_name(&idx.index_id);
    let idx_sks = all_sort_key_info(&idx.key_schema, &context.attribute_definitions);

    if let Some(old) = old_item
        && item_has_index_keys(old, &idx.key_schema)
    {
        delete_index_row_multi(tx, &idx_table, old, &context.base_key_schema, &base_sks)
            .await
            .or_else(|e| if is_no_such_table(&e) { Ok(()) } else { Err(e) })?;
    }
    if let Some(new) = new_item
        && item_has_index_keys(new, &idx.key_schema)
    {
        let projected = project_item_for_index(
            new,
            &idx.key_schema,
            &context.base_key_schema,
            &idx.projection,
        );
        insert_index_row_multi(
            tx,
            &idx_table,
            new,
            &projected,
            &idx.key_schema,
            &context.base_key_schema,
            &idx_sks,
            &base_sks,
        )
        .await
        .or_else(|e| if is_no_such_table(&e) { Ok(()) } else { Err(e) })?;
    }
    Ok(())
}

#[cfg(test)]
mod pending_context_tests {
    use super::{GsiApplyContext, GsiIndexDef, PendingApplyContext};
    use extenddb_core::types::{
        AttributeDefinition, KeySchemaElement, KeyType, Projection, ProjectionType,
        ScalarAttributeType,
    };
    use extenddb_storage::vector_lifecycle::{VectorApplyContext, VectorIndexMeta};

    /// A context written by a build that predates vector rows, verbatim. It must
    /// still deserialize.
    ///
    /// This is the test that protects an upgrade. A row whose `index_context` fails
    /// to parse is treated as poison and DROPPED, so if the representation had
    /// changed incompatibly, every GSI update in flight at the moment of the upgrade
    /// would have been discarded silently, with the item written and its index never
    /// catching up.
    const LEGACY_GSI_CONTEXT: &str = r#"{
        "base_key_schema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "attribute_definitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "index": {
            "index_id": "idx-1",
            "key_schema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "projection": {"ProjectionType": "ALL"}
        }
    }"#;

    fn base_ks() -> Vec<KeySchemaElement> {
        vec![KeySchemaElement {
            attribute_name: "pk".to_owned(),
            key_type: KeyType::Hash,
        }]
    }

    fn base_ad() -> Vec<AttributeDefinition> {
        vec![AttributeDefinition {
            attribute_name: "pk".to_owned(),
            attribute_type: ScalarAttributeType::S,
        }]
    }

    fn gsi_context() -> GsiApplyContext {
        GsiApplyContext {
            base_key_schema: base_ks(),
            attribute_definitions: base_ad(),
            index: GsiIndexDef {
                index_id: "idx-1".to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "gsipk".to_owned(),
                    key_type: KeyType::Hash,
                }],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
            },
        }
    }

    fn vector_context() -> VectorApplyContext {
        VectorApplyContext {
            base_key_schema: base_ks(),
            attribute_definitions: base_ad(),
            table_id: "t-1".to_owned(),
            vector: VectorIndexMeta {
                index_id: "vidx-1".to_owned(),
                dimensions: 2,
                vector_attribute_name: "emb".to_owned(),
                projection: Projection {
                    projection_type: ProjectionType::KeysOnly,
                    non_key_attributes: None,
                },
                hash_attribute_name: Some("tenant".to_owned()),
                search_schema_attribute_names: vec!["tenant".to_owned()],
            },
        }
    }

    #[test]
    fn a_legacy_gsi_context_still_deserializes_as_a_gsi_row() {
        let parsed: PendingApplyContext =
            serde_json::from_str(LEGACY_GSI_CONTEXT).expect("legacy context must still parse");
        match parsed {
            PendingApplyContext::Gsi(c) => assert_eq!(c.index.index_id, "idx-1"),
            PendingApplyContext::Vector(_) => {
                panic!("a legacy GSI context must not be read as a vector row")
            }
        }
    }

    /// The bytes a GSI row writes today are the bytes it wrote before the enum
    /// existed, so a row written by this build is still readable by the previous
    /// one. `untagged` is what buys this, and this test is what keeps it.
    #[test]
    fn wrapping_a_gsi_context_does_not_change_its_serialized_form() {
        let bare = serde_json::to_string(&gsi_context()).expect("bare");
        let wrapped =
            serde_json::to_string(&PendingApplyContext::Gsi(gsi_context())).expect("wrapped");
        assert_eq!(
            bare, wrapped,
            "the queue's on-disk format must not change for GSI rows"
        );
    }

    /// A vector context round-trips and carries no GSI discriminant field.
    ///
    /// Note what this does NOT guard: it still passes if `untagged` is removed, so it
    /// is not the protection for on-disk compatibility. The two tests above are, and
    /// both fail without `untagged`. This one pins the shape contract that makes the
    /// discrimination possible in the first place.
    #[test]
    fn a_vector_context_round_trips_and_carries_no_gsi_discriminant() {
        let json = serde_json::to_string(&PendingApplyContext::Vector(vector_context()))
            .expect("serialize");
        assert!(
            !json.contains("\"index\":"),
            "a vector context must not carry the GSI discriminant field: {json}"
        );
        let parsed: PendingApplyContext = serde_json::from_str(&json).expect("deserialize");
        match parsed {
            PendingApplyContext::Vector(c) => {
                assert_eq!(c.vector.index_id, "vidx-1");
                assert_eq!(c.table_id, "t-1");
                assert_eq!(c.vector.dimensions, 2);
                assert_eq!(c.vector.hash_attribute_name.as_deref(), Some("tenant"));
                assert_eq!(c.vector.search_schema_attribute_names, ["tenant"]);
                assert_eq!(
                    c.vector.projection.projection_type,
                    ProjectionType::KeysOnly
                );
            }
            PendingApplyContext::Gsi(_) => panic!("a vector context must not be read as a GSI row"),
        }
    }

    /// A GSI row and a vector row for the SAME base item must land in the same queue
    /// partition, which is what makes them mutually ordered.
    ///
    /// This is the claim that reusing one queue buys ordering ACROSS index kinds, and
    /// it holds only because both contexts hash the same base key rather than
    /// anything index-specific. Asserted on the partition because the partition is the
    /// mechanism: two kinds hashing differently would land in separate partitions,
    /// each monotonic on its own, leaving the relative order of a GSI and a vector
    /// update to one item unconstrained.
    ///
    /// Driven through the real `enqueue_pending_row` rather than a test shim, so it is
    /// the production path being measured.
    #[tokio::test]
    async fn a_gsi_row_and_a_vector_row_for_one_item_share_a_partition() {
        let engine = crate::SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;

        let the_item: extenddb_core::types::Item =
            serde_json::from_str(r#"{"pk":{"S":"shared-key"},"emb":{"L":[{"N":"1"}]}}"#)
                .expect("item");
        let mut tx = engine.pool.begin_with("BEGIN IMMEDIATE").await.expect("tx");
        for context in [
            PendingApplyContext::Gsi(gsi_context()),
            PendingApplyContext::Vector(vector_context()),
        ] {
            super::enqueue_pending_row(&mut tx, "t-1", None, Some(&the_item), 60_000, &context)
                .await
                .expect("enqueue");
        }
        tx.commit().await.expect("commit");

        let partitions: Vec<(i64,)> =
            sqlx::query_as("SELECT DISTINCT worker_partition FROM gsi_pending")
                .fetch_all(&engine.pool)
                .await
                .expect("partitions");
        assert_eq!(
            partitions.len(),
            1,
            "a GSI row and a vector row for one base item must share a partition, or \
             their relative order is unconstrained"
        );
        let (depth,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM gsi_pending")
            .fetch_one(&engine.pool)
            .await
            .expect("depth");
        assert_eq!(
            depth, 2,
            "both kinds must have enqueued, so one partition is not an artefact of a \
             missing row"
        );
    }

    /// A catalog with no delay row applies index rows in the write. The service
    /// shows a new item in an index read sent right after the write for most
    /// writes; no positive delay comes close.
    #[tokio::test]
    async fn a_catalog_with_no_delay_row_applies_index_rows_in_the_write() {
        use extenddb_storage::{DataEngine, TableEngine};
        let engine = crate::SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')",
        )
        .execute(&engine.pool)
        .await
        .expect("control-plane delay");
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ('123456789012', 'a')")
            .execute(&engine.pool)
            .await
            .expect("account");
        let (rows,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM settings \
             WHERE key IN ('index_propagation_delay_ms', 'gsi_propagation_delay_ms')",
        )
        .fetch_one(&engine.pool)
        .await
        .expect("count delay rows");
        assert_eq!(rows, 0, "a fresh catalog must hold no delay row");
        assert_eq!(engine.index_propagation_delay().await, 0);

        let input: extenddb_core::types::CreateTableInput =
            serde_json::from_value(serde_json::json!({
                "TableName": "t",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "g", "AttributeType": "S"}
                ],
                "BillingMode": "PAY_PER_REQUEST",
                "GlobalSecondaryIndexes": [{
                    "IndexName": "byg",
                    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }]
            }))
            .expect("input");
        engine
            .create_table_impl("123456789012", input, false)
            .await
            .expect("create table");
        let key_info = engine
            .table_key_info("123456789012", "t")
            .await
            .expect("key info");
        let item: extenddb_core::types::Item =
            serde_json::from_str(r#"{"pk":{"S":"a"},"g":{"S":"x"}}"#).expect("item");
        engine
            .put_item(
                &key_info,
                item,
                false,
                None,
                &extenddb_core::expression::ExpressionMaps::default(),
                None,
            )
            .await
            .expect("put");

        let (queued,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM gsi_pending")
            .fetch_one(&engine.pool)
            .await
            .expect("queue depth");
        assert_eq!(queued, 0, "the put must not queue the index row");
        let (index_id,): (String,) = sqlx::query_as("SELECT index_id FROM indexes")
            .fetch_one(&engine.pool)
            .await
            .expect("index id");
        let (applied,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM {}",
            super::index_table_name(&index_id)
        )))
        .fetch_one(&engine.pool)
        .await
        .expect("index rows");
        assert_eq!(applied, 1, "the index row must exist when the put returns");
    }

    /// A catalog created before the rename must keep honouring its operator's value.
    ///
    /// This is the compatibility property the whole fallback exists for, and the cost
    /// of getting it wrong is not cosmetic: no catalog migration rewrites the old row
    /// yet, though one could. Reading past it would silently reset a configured delay
    /// to the default, so the seeded value differs from the default.
    #[tokio::test]
    async fn a_pre_rename_catalog_still_honours_its_configured_delay() {
        let engine = crate::SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;

        // Reshape the catalog to look as it did before the rename: the legacy key
        // only, carrying a deliberately non-default value.
        sqlx::query("DELETE FROM settings WHERE key = 'index_propagation_delay_ms'")
            .execute(&engine.pool)
            .await
            .expect("drop canonical row");
        sqlx::query("INSERT INTO settings (key, value) VALUES ('gsi_propagation_delay_ms', '25')")
            .execute(&engine.pool)
            .await
            .expect("seed legacy row");

        assert_eq!(
            engine.index_propagation_delay().await,
            25,
            "a value set under the pre-rename key must still be honoured, or an \
             operator's delay silently becomes the default"
        );
    }

    /// With both rows present the canonical one wins, deterministically.
    ///
    /// Reachable if an operator sets the legacy key on a build that predates the
    /// canonicalising write path and then upgrades. Without the explicit ordering the
    /// winner would be whichever row SQLite happened to return first.
    #[tokio::test]
    async fn the_canonical_key_wins_when_both_are_present() {
        let engine = crate::SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;

        sqlx::query(
            "INSERT OR REPLACE INTO settings (key, value) \
             VALUES ('index_propagation_delay_ms', '7'), ('gsi_propagation_delay_ms', '999')",
        )
        .execute(&engine.pool)
        .await
        .expect("seed both rows");

        assert_eq!(
            engine.index_propagation_delay().await,
            7,
            "the canonical key must take precedence over the deprecated alias"
        );
    }
}
