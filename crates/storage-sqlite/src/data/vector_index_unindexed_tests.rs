// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An item whose stored vector attribute is not a vector of the index.
//!
//! An item written before its table had a vector index can hold any value
//! under the attribute the index names. Core serves an update to such an item
//! when the update changes nothing, so the write path reaches the index with
//! the stored value: inline in the write transaction at
//! `index_propagation_delay_ms = 0`, and through the propagation worker's
//! `apply_vector_context` otherwise. Both leave the item out of the index and
//! succeed, for a value that cannot be read as a vector and for a list with
//! the wrong number of components. Every test builds its own in-memory engine.

use extenddb_core::types::{
    AttributeDefinition, Item, KeySchemaElement, KeyType, ScalarAttributeType,
};
use extenddb_storage::vector_lifecycle::VectorApplyContext;

use super::vector_index::{
    apply_vector_context, fetch_vector_indexes_for_table, maintain_vector_indexes,
};
use super::{data_table_name, vector_table_name};
use crate::SqliteEngine;

const INDEX: &str = "vix";
const VECTOR: &str = r#"{"L":[{"N":"1"},{"N":"0"},{"N":"0"}]}"#;
/// Stored values the three-dimension index cannot hold: two that are not a
/// list of numbers and two lists with the wrong number of components.
const NOT_VECTORS: [(&str, &str); 4] = [
    ("string", r#"{"S":"not a vector"}"#),
    ("null", r#"{"NULL":true}"#),
    ("short", r#"{"L":[{"N":"1"},{"N":"2"}]}"#),
    ("empty", r#"{"L":[]}"#),
];

fn key_schema() -> Vec<KeySchemaElement> {
    vec![KeySchemaElement {
        attribute_name: "pk".to_owned(),
        key_type: KeyType::Hash,
    }]
}

fn attribute_definitions() -> Vec<AttributeDefinition> {
    vec![AttributeDefinition {
        attribute_name: "pk".to_owned(),
        attribute_type: ScalarAttributeType::S,
    }]
}

fn item(pk: &str, emb: &str) -> Item {
    serde_json::from_str(&format!(
        r#"{{"pk":{{"S":"{pk}"}},"emb":{emb},"extra":{{"S":"x"}}}}"#
    ))
    .expect("item")
}

/// An engine with the table `table_id`, its base and vector data tables, and
/// the catalog rows of an ACTIVE three-dimension index on `emb`.
async fn engine(table_id: &str) -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    let (ks, ad) = (key_schema(), attribute_definitions());
    let mut tx = engine.pool.begin_with("BEGIN IMMEDIATE").await.expect("tx");
    SqliteEngine::create_data_table(&mut tx, table_id, &ks, &ad)
        .await
        .expect("base table");
    SqliteEngine::create_vector_data_table(&mut tx, table_id, INDEX, &ks, &ad)
        .await
        .expect("vector table");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ('a', 'a')")
        .execute(&mut *tx)
        .await
        .expect("account row");
    sqlx::query(
        "INSERT INTO tables (account_id, table_name, key_schema, attribute_definitions, \
         billing_mode, table_status, creation_date_time, table_arn, table_id) \
         VALUES ('a', 't', '[]', '[]', 'PAY_PER_REQUEST', 'ACTIVE', 'now', 'arn', ?)",
    )
    .bind(table_id)
    .execute(&mut *tx)
    .await
    .expect("table row");
    sqlx::query(
        "INSERT INTO vector_indexes (table_id, index_name, index_id, dimensions, \
         distance_function, vector_attribute, search_schema, projection, index_status, \
         backfilling) \
         VALUES (?, ?, ?, 3, 'COSINE', ?, NULL, ?, 'ACTIVE', NULL)",
    )
    .bind(table_id)
    .bind(INDEX)
    .bind(INDEX)
    .bind(r#"{"AttributeName":"emb"}"#)
    .bind(r#"{"ProjectionType":"ALL"}"#)
    .execute(&mut *tx)
    .await
    .expect("index row");
    tx.commit().await.expect("commit");
    engine
}

/// Store `item` in the base table as a write before the index would have.
async fn seed(engine: &SqliteEngine, table_id: &str, item: &Item) {
    let pk = match item.get("pk") {
        Some(extenddb_core::types::AttributeValue::S(pk)) => pk.clone(),
        other => panic!("pk: {other:?}"),
    };
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (pk, item_data) VALUES (?, ?)",
        data_table_name(table_id)
    )))
    .bind(pk)
    .bind(serde_json::to_string(item).expect("item json"))
    .execute(&engine.pool)
    .await
    .expect("seed base row");
}

async fn vector_rows(engine: &SqliteEngine, table_id: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {}",
        vector_table_name(table_id, INDEX)
    )))
    .fetch_one(&engine.pool)
    .await
    .expect("count vector rows")
}

/// The write path at `index_propagation_delay_ms = 0`: maintenance in the
/// write transaction.
async fn apply_inline(
    engine: &SqliteEngine,
    table_id: &str,
    old: Option<&Item>,
    new: Option<&Item>,
) -> Result<(), extenddb_storage::error::StorageError> {
    let mut tx = engine.pool.begin_with("BEGIN IMMEDIATE").await.expect("tx");
    let enqueued = maintain_vector_indexes(
        &mut tx,
        table_id,
        &key_schema(),
        &attribute_definitions(),
        old,
        new,
        0,
    )
    .await?;
    assert_eq!(enqueued, 0, "delay 0 applies inline and enqueues nothing");
    tx.commit().await.expect("commit");
    Ok(())
}

/// The propagation worker's apply of one queued row, from the context the
/// write path snapshots.
async fn apply_queued(
    engine: &SqliteEngine,
    table_id: &str,
    old: Option<&Item>,
    new: Option<&Item>,
) -> Result<(), extenddb_storage::error::StorageError> {
    let mut tx = engine.pool.begin_with("BEGIN IMMEDIATE").await.expect("tx");
    let vector = fetch_vector_indexes_for_table(&mut tx, table_id)
        .await
        .expect("metas")
        .pop()
        .expect("the index");
    let context = VectorApplyContext {
        base_key_schema: key_schema(),
        attribute_definitions: attribute_definitions(),
        table_id: table_id.to_owned(),
        vector,
    };
    apply_vector_context(&mut tx, old, new, &context).await?;
    tx.commit().await.expect("commit");
    Ok(())
}

/// An update that changes nothing, applied inline, succeeds for every stored
/// value the index cannot hold and writes no vector row; a stored vector on
/// the same table is indexed, so the index is live.
#[tokio::test]
async fn an_inline_update_of_a_stored_non_vector_succeeds_and_leaves_it_unindexed() {
    let table_id = "t-inline";
    let engine = engine(table_id).await;
    for (kind, value) in NOT_VECTORS {
        let stored = item(kind, value);
        seed(&engine, table_id, &stored).await;
        apply_inline(&engine, table_id, Some(&stored), Some(&stored))
            .await
            .unwrap_or_else(|e| panic!("{kind}: {e:?}"));
        assert_eq!(vector_rows(&engine, table_id).await, 0, "{kind}");
    }
    let good = item("vector", VECTOR);
    seed(&engine, table_id, &good).await;
    apply_inline(&engine, table_id, Some(&good), Some(&good))
        .await
        .expect("a stored vector");
    assert_eq!(vector_rows(&engine, table_id).await, 1);
}

/// The same update applied by the propagation worker succeeds and writes no
/// vector row.
#[tokio::test]
async fn a_queued_update_of_a_stored_non_vector_succeeds_and_leaves_it_unindexed() {
    let table_id = "t-queued";
    let engine = engine(table_id).await;
    for (kind, value) in NOT_VECTORS {
        let stored = item(kind, value);
        seed(&engine, table_id, &stored).await;
        apply_queued(&engine, table_id, Some(&stored), Some(&stored))
            .await
            .unwrap_or_else(|e| panic!("{kind}: {e:?}"));
        assert_eq!(vector_rows(&engine, table_id).await, 0, "{kind}");
    }
    let good = item("vector", VECTOR);
    seed(&engine, table_id, &good).await;
    apply_queued(&engine, table_id, Some(&good), Some(&good))
        .await
        .expect("a stored vector");
    assert_eq!(vector_rows(&engine, table_id).await, 1);
}

/// An indexed item whose new image holds a value the index cannot hold loses
/// its vector row, on both paths: the delete of the old row commits with the
/// skipped insert.
#[tokio::test]
async fn an_indexed_item_given_a_non_vector_leaves_no_row() {
    let table_id = "t-replaced";
    let engine = engine(table_id).await;
    for (kind, value) in NOT_VECTORS {
        for queued in [false, true] {
            let pk = format!("{kind}-{queued}");
            let good = item(&pk, VECTOR);
            let bad = item(&pk, value);
            seed(&engine, table_id, &good).await;
            apply_inline(&engine, table_id, None, Some(&good))
                .await
                .expect("index the vector");
            assert_eq!(vector_rows(&engine, table_id).await, 1, "{pk} indexed");
            let applied = if queued {
                apply_queued(&engine, table_id, Some(&good), Some(&bad)).await
            } else {
                apply_inline(&engine, table_id, Some(&good), Some(&bad)).await
            };
            applied.unwrap_or_else(|e| panic!("{pk}: {e:?}"));
            assert_eq!(vector_rows(&engine, table_id).await, 0, "{pk} removed");
        }
    }
}
