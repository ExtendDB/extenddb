// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The attribute definitions an `UpdateTable` that changes indexes stores.

use extenddb_core::types::{AttributeDefinition, KeySchemaElement, SearchSchemaElement};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::effective_attribute_definitions_with_vector_indexes;

fn internal(e: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(e.to_string())
}

/// Merge `requested` into the table's stored `AttributeDefinitions` and prune
/// them to the attributes still in use, counting the key schema of every
/// surviving secondary index and the search schema of every surviving vector
/// index, then store the result when it changed.
///
/// Called inside a transaction that holds the engine write lock, after the
/// request's index rows were inserted and deleted, so the rows read here are
/// the surviving set and the stored definitions include any earlier write of
/// the same request. Returns the set the table now holds, which index builds
/// take their key definitions from.
pub(crate) async fn store_attribute_definitions(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    account_id: &str,
    table_name: &str,
    table_id: &str,
    requested: &[AttributeDefinition],
) -> Result<Vec<AttributeDefinition>, StorageError> {
    let (ks_json, ad_json): (String, String) = sqlx::query_as(
        "SELECT key_schema, attribute_definitions FROM tables \
         WHERE account_id = ? AND table_name = ?",
    )
    .bind(account_id)
    .bind(table_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    let table_key_schema: Vec<KeySchemaElement> =
        serde_json::from_str(&ks_json).map_err(internal)?;
    let stored: Vec<AttributeDefinition> = serde_json::from_str(&ad_json).map_err(internal)?;

    let index_rows: Vec<(String,)> =
        sqlx::query_as("SELECT key_schema FROM indexes WHERE table_id = ?")
            .bind(table_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
    let index_key_schemas = index_rows
        .iter()
        .map(|(text,)| serde_json::from_str::<Vec<KeySchemaElement>>(text).map_err(internal))
        .collect::<Result<Vec<_>, _>>()?;
    let vector_rows: Vec<(Option<String>,)> =
        sqlx::query_as("SELECT search_schema FROM vector_indexes WHERE table_id = ?")
            .bind(table_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
    let search_schemas = vector_rows
        .iter()
        .filter_map(|(text,)| text.as_deref())
        .map(|text| serde_json::from_str::<Vec<SearchSchemaElement>>(text).map_err(internal))
        .collect::<Result<Vec<_>, _>>()?;

    let effective = effective_attribute_definitions_with_vector_indexes(
        &stored,
        requested,
        &table_key_schema,
        &index_key_schemas,
        &search_schemas,
    );
    if effective != stored {
        sqlx::query(
            "UPDATE tables SET attribute_definitions = ? WHERE account_id = ? AND table_name = ?",
        )
        .bind(serde_json::to_string(&effective).map_err(internal)?)
        .bind(account_id)
        .bind(table_name)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    }
    Ok(effective)
}

/// Drop the definitions that only a vector index whose build failed after the
/// catalog commit named, once its row is gone.
///
/// The caller still holds the engine write lock. Best effort: the request has
/// already failed, so a failure here is logged and the definitions stay as the
/// committed request left them.
pub(crate) async fn prune_after_failed_build(
    pool: &sqlx::SqlitePool,
    account_id: &str,
    table_name: &str,
    table_id: &str,
) {
    let result = async {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.map_err(internal)?;
        store_attribute_definitions(&mut tx, account_id, table_name, table_id, &[]).await?;
        tx.commit().await.map_err(internal)
    }
    .await;
    if let Err(e) = result {
        tracing::error!(
            "could not prune the attribute definitions of '{table_name}' after a failed vector \
             index build: {e}"
        );
    }
}
