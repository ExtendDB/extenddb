// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Removal of the GSIs of a table that DeleteTable removed while a GSI
//! Create of it ran.
//!
//! DeleteTable reads the index rows of the table once, drops the tables it
//! read, deletes the index rows of the table id and then the `tables` row. A
//! GSI Create whose row lands after that read leaves what DeleteTable did not
//! read: the index row (when it lands after the index rows' delete), the
//! index data table and the propagation hold. The GSI backfill recovery
//! removes them.
//!
//! A table is gone when no `tables` row holds its id. CreateTable writes that
//! row with a lightweight transaction before any request can name the table,
//! DeleteTable removes it with one, and a table id is never used again, so a
//! `LOCAL_QUORUM` read that finds no row of the id reads a table removed for
//! good: its replicas overlap those of the commit.

use std::collections::HashMap;

use extenddb_storage::error::StorageError;

use crate::engine::CassandraEngine;

/// Whether a `tables` row holds `table_id`.
pub(crate) async fn base_table_exists(
    engine: &CassandraEngine,
    table_id: &str,
) -> Result<bool, StorageError> {
    let row = crate::cassandra_util::query_optional::<StorageError>(
        &engine.session,
        &format!(
            "SELECT account_id FROM {}.tables WHERE table_id = ? ALLOW FILTERING",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(table_id),
        "index_cleanup_base",
    )
    .await?;
    Ok(row.is_some())
}

/// Delete the row of the CREATING index `index_name` of `table_id` while it
/// names `index_id`. A lightweight transaction, so it is ordered with the
/// heartbeats and claims of a backfill of the same row. `true` when it
/// applied.
pub(crate) async fn delete_index_row(
    engine: &CassandraEngine,
    table_id: &str,
    index_name: &str,
    index_id: &str,
) -> Result<bool, StorageError> {
    crate::cassandra_util::apply_lwt::<StorageError>(
        &engine.session,
        &format!(
            "DELETE FROM {}.indexes WHERE table_id = ? AND index_name = ? \
             IF index_id = ? AND index_status = 'CREATING'",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(table_id, index_name, index_id),
        "index_cleanup_row",
    )
    .await
}

/// Whether the row of the index `index_name` of `table_id` names `index_id`,
/// read at `LOCAL_SERIAL` so a lightweight transaction that committed on the
/// row is seen.
async fn index_row_present(
    engine: &CassandraEngine,
    table_id: &str,
    index_name: &str,
    index_id: &str,
) -> Result<bool, StorageError> {
    use cdrs_tokio::types::IntoRustByName as _;
    let rows = crate::cassandra_util::query_rows_serial::<StorageError>(
        &engine.session,
        &format!(
            "SELECT index_id FROM {}.indexes WHERE table_id = ? AND index_name = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(table_id, index_name),
        "index_cleanup_present",
    )
    .await?;
    Ok(rows.iter().any(|row| {
        let id: Option<String> = row.get_by_name("index_id").ok().flatten();
        id.is_some_and(|id| id == index_id)
    }))
}

/// Drop the data table of `index_id` in `account_ks` and release its
/// propagation hold. Each failure is logged and the next step runs.
async fn remove_index_data(
    engine: &CassandraEngine,
    account_ks: &str,
    table_id: &str,
    index_id: &str,
) {
    if let Err(e) = engine.drop_index_data_table(account_ks, index_id).await {
        tracing::warn!("index_cleanup: drop index table {index_id} of table {table_id}: {e}");
    }
    if let Err(e) = crate::propagation_hold::release_propagation_hold(
        &engine.session_arc(),
        account_ks,
        table_id,
        index_id,
    )
    .await
    {
        tracing::warn!("index_cleanup: release hold {index_id} of table {table_id}: {e}");
    }
}

/// After a backfill that did not switch its index to ACTIVE: when the base
/// table or the index row is gone, remove the index data table, the hold and
/// the row. A read that fails leaves everything, for a later pass.
///
/// `true` when the caller keeps the hold: the table and the row are there,
/// but the base data table is gone. A DeleteTable has dropped the tables and
/// not yet deleted the rows; once it has, the hold sweep of a later pass
/// removes the index data table and the hold.
pub(crate) async fn remove_if_dropped(
    engine: &CassandraEngine,
    account_ks: &str,
    table_id: &str,
    index_name: &str,
    index_id: &str,
) -> bool {
    let base = base_table_exists(engine, table_id).await;
    let row = index_row_present(engine, table_id, index_name, index_id).await;
    let (Ok(base), Ok(row)) = (base, row) else {
        return false;
    };
    if base && row {
        return matches!(
            base_data_table_exists(engine, account_ks, table_id).await,
            Ok(false)
        );
    }
    remove_index_data(engine, account_ks, table_id, index_id).await;
    if row && let Err(e) = delete_index_row(engine, table_id, index_name, index_id).await {
        tracing::warn!("index_cleanup: delete index row {index_name} of table {table_id}: {e}");
    }
    false
}

/// Whether the keyspace `account_ks` holds the base data table of
/// `table_id`.
async fn base_data_table_exists(
    engine: &CassandraEngine,
    account_ks: &str,
    table_id: &str,
) -> Result<bool, StorageError> {
    let rows = crate::cassandra_util::system_read::<StorageError>(
        &engine.session,
        "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?",
        cdrs_tokio::query_values!(account_ks, crate::data::ddl::data_table_name(table_id)),
        "index_cleanup_base_table",
    )
    .await?;
    Ok(!rows.is_empty())
}

/// Remove the index data table and the propagation hold of each hold in
/// `account_ks` whose table is gone.
pub(crate) async fn remove_holds_of_dropped_tables(engine: &CassandraEngine, account_ks: &str) {
    use cdrs_tokio::types::IntoRustByName as _;
    let rows = match crate::cassandra_util::query_rows::<StorageError>(
        &engine.session,
        &format!("SELECT table_id, index_id FROM {account_ks}.index_propagation_holds"),
        cdrs_tokio::query_values!(),
        "index_cleanup_holds",
    )
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!("index_cleanup: read the holds of {account_ks}: {e}");
            return;
        }
    };
    let mut exists: HashMap<String, bool> = HashMap::new();
    for row in rows {
        let table_id: Option<String> = row.get_by_name("table_id").ok().flatten();
        let index_id: Option<String> = row.get_by_name("index_id").ok().flatten();
        let (Some(table_id), Some(index_id)) = (table_id, index_id) else {
            continue;
        };
        let live = match exists.get(&table_id) {
            Some(live) => *live,
            None => match base_table_exists(engine, &table_id).await {
                Ok(live) => *exists.entry(table_id.clone()).or_insert(live),
                Err(e) => {
                    tracing::warn!("index_cleanup: read table {table_id}: {e}");
                    continue;
                }
            },
        };
        if !live {
            remove_index_data(engine, account_ks, &table_id, &index_id).await;
        }
    }
}
