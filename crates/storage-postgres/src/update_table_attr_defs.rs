// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The attribute definitions an `UpdateTable` that changes indexes stores.

use extenddb_core::types::{AttributeDefinition, KeySchemaElement, SearchSchemaElement};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::effective_attribute_definitions_with_vector_indexes;

use crate::catalog_json::{from_catalog_json, to_catalog_json};

fn internal(e: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(e.to_string())
}

/// Merge `requested` into the table's stored `AttributeDefinitions` and prune
/// them to the attributes still in use, counting the key schema of every
/// surviving secondary index and the search schema of every surviving vector
/// index, then store the result when it changed.
///
/// Reads the table row `FOR UPDATE`. Called from `UpdateTable`, the request's
/// transaction already holds that lock, and the call comes after the request's
/// index rows were inserted and deleted, so the rows read here are the
/// surviving set and the stored definitions include any earlier write of the
/// same request. Called from [`prune_after_failed_build`], no transaction holds
/// the lock yet, so this read takes it and waits for a concurrent `UpdateTable`
/// on the table to commit. Returns the set the table now holds.
pub(crate) async fn store_attribute_definitions(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    table_name: &str,
    table_id: &str,
    requested: &[AttributeDefinition],
) -> Result<Vec<AttributeDefinition>, StorageError> {
    let (ks_value, ad_value): (serde_json::Value, serde_json::Value) = sqlx::query_as(
        "SELECT key_schema, attribute_definitions FROM tables \
         WHERE account_id = $1 AND table_name = $2 FOR UPDATE",
    )
    .bind(account_id)
    .bind(table_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    let table_key_schema: Vec<KeySchemaElement> = from_catalog_json(ks_value)?;
    let stored: Vec<AttributeDefinition> = from_catalog_json(ad_value)?;

    let index_rows: Vec<(serde_json::Value,)> =
        sqlx::query_as("SELECT key_schema FROM indexes WHERE table_id = $1")
            .bind(table_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
    let index_key_schemas = index_rows
        .into_iter()
        .map(|(value,)| from_catalog_json::<Vec<KeySchemaElement>>(value))
        .collect::<Result<Vec<_>, _>>()?;
    let vector_rows: Vec<(Option<serde_json::Value>,)> =
        sqlx::query_as("SELECT search_schema FROM vector_indexes WHERE table_id = $1")
            .bind(table_id)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
    let search_schemas = vector_rows
        .into_iter()
        .filter_map(|(value,)| value)
        .map(from_catalog_json::<Vec<SearchSchemaElement>>)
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
            "UPDATE tables SET attribute_definitions = $1 \
             WHERE account_id = $2 AND table_name = $3",
        )
        .bind(to_catalog_json(&effective)?)
        .bind(account_id)
        .bind(table_name)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    }
    Ok(effective)
}

/// Drop the definitions that only a vector index whose build failed to start
/// after the catalog commit named, once its row is gone.
///
/// Best effort: the request has already failed, so a failure here is logged
/// and the definitions stay as the committed request left them.
pub(crate) async fn prune_after_failed_build(
    pool: &sqlx::PgPool,
    account_id: &str,
    table_name: &str,
    table_id: &str,
) {
    let result = async {
        let mut tx = pool.begin().await.map_err(internal)?;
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
