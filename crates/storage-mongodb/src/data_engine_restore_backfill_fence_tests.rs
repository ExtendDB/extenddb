// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of the fence on a backfill batch that runs late: a
//! restore batch for an index that is ACTIVE or gone writes no row, and a
//! batch held after its read while the index goes ACTIVE and a client moves
//! every item's index key writes no row for an old key. The held batch runs
//! for a GSI and an LSI on the restore (bulk) path, and for a GSI on the live
//! (per-row) path, whose per-item claim on the base document fences it.
//!
//! The hold ([`super::hold`]) stops the batch after it has read its base
//! documents, where a server that a pause or a slow network delays holds
//! them. Same environment as the sibling `tests` module.

use std::time::Duration;

use bson::{Document, doc};
use extenddb_core::types::{AttributeValue, KeySchemaElement, KeyType, Projection, TableKeyInfo};

use super::tests::{
    BATCH, ITEMS, catalog_index, engine, finish, indexed_items, load_base, rows, run_batch, table,
};
use super::{HoldPoint, hold};
use crate::MongoEngine;
use crate::data::{data_collection_name, document_to_item, item_to_document};
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

fn key(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    }
}

/// The index shapes of the restored table: a GSI on `g` and `n`, and an LSI
/// on the table's `pk` and `n`, with the rows each holds for the base items.
fn shapes() -> [(&'static str, Vec<KeySchemaElement>, usize); 2] {
    let (_, gsi, _) = table();
    let lsi = vec![key("pk", KeyType::Hash), key("n", KeyType::Range)];
    // Every item but each fifth has `n`; each seventh has a `g` of the
    // wrong type, which the LSI does not key on.
    let lsi_rows = (0..ITEMS).filter(|i| !i.is_multiple_of(5)).count();
    [("gsi", gsi, indexed_items()), ("lsi", lsi, lsi_rows)]
}

async fn batch(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    idx_key_schema: &[KeySchemaElement],
    projection: &Projection,
    index_id: &str,
    mode: GsiBackfillMode,
) -> usize {
    let context = GsiBackfillContext {
        key_info: info,
        index_id,
        idx_key_schema,
        projection,
        mode,
    };
    let progress = engine
        .backfill_gsi_batch(&context, None, BATCH)
        .await
        .expect("backfill batch");
    assert!(progress.done);
    progress.scanned
}

/// Run a batch of `mode` into `index_id` in a task of its own.
fn spawn_batch(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    idx_key_schema: &[KeySchemaElement],
    projection: &Projection,
    index_id: &str,
    mode: GsiBackfillMode,
) -> tokio::task::JoinHandle<usize> {
    let (engine, info, idx_key_schema, projection, index_id) = (
        engine.clone(),
        info.clone(),
        idx_key_schema.to_vec(),
        projection.clone(),
        index_id.to_owned(),
    );
    tokio::spawn(async move {
        batch(
            &engine,
            &info,
            &idx_key_schema,
            &projection,
            &index_id,
            mode,
        )
        .await
    })
}

async fn reach(reached: tokio::sync::oneshot::Receiver<()>) {
    tokio::time::timeout(Duration::from_secs(30), reached)
        .await
        .expect("the batch reaches its hold")
        .expect("hold");
}

/// The worker's flip of a finished index to ACTIVE, with the filter and
/// update of `run_gsi_backfill_job` (ttl_worker.rs). Returns the number of
/// catalog documents it matched. It is a copy, so keep the two in step:
/// no test reads the worker's own update.
async fn flip(engine: &MongoEngine, index_id: &str) -> u64 {
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .update_one(
            doc! { "index_id": index_id, "index_status": "CREATING" },
            doc! {
                "$set": { "index_status": "ACTIVE" },
                "$unset": { "backfill_cursor": "" },
            },
        )
        .await
        .expect("flip")
        .matched_count
}

/// What a client's writes through the ACTIVE table leave: every item with
/// an index key moved to a new `g` and `n`, and each index holding the rows
/// of the moved items only (the live backfill computes them from the base).
async fn move_every_key(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    idx_key_schema: &[KeySchemaElement],
    projection: &Projection,
    index_id: &str,
) {
    let base = engine
        .data_db
        .collection::<Document>(&data_collection_name(&info.table_id));
    let docs: Vec<Document> = {
        use futures::TryStreamExt;
        base.find(doc! {})
            .await
            .expect("find base")
            .try_collect()
            .await
            .expect("collect base")
    };
    for stored in docs {
        let mut item = document_to_item(&stored).expect("item");
        if item.contains_key("n") {
            if let Some(AttributeValue::S(g)) = item.get("g") {
                item.insert("g".to_owned(), AttributeValue::S(format!("moved-{g}")));
            }
            item.insert("n".to_owned(), AttributeValue::N("7777".to_owned()));
        }
        let moved = item_to_document(&item, &info.key_schema, &info.attribute_definitions)
            .expect("document");
        base.replace_one(
            doc! { "_id": stored.get("_id").cloned().expect("_id") },
            moved,
        )
        .await
        .expect("move item");
    }
    engine
        .data_db
        .collection::<Document>(&data_collection_name(index_id))
        .delete_many(doc! {})
        .await
        .expect("clear index");
    batch(
        engine,
        info,
        idx_key_schema,
        projection,
        index_id,
        GsiBackfillMode::Live,
    )
    .await;
}

/// Rows of `index_id` whose key is not a moved one.
fn old_rows(rows: &[Document]) -> usize {
    rows.iter()
        .filter(|row| {
            let id = format!("{:?}", row.get("_id"));
            !id.contains("7777")
        })
        .count()
}

#[tokio::test]
async fn live_restore_backfill_batch_for_an_index_not_creating_writes_no_row() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, _, projection) = table();
    load_base(&engine, &info, false).await;
    for (shape, idx_key_schema, expected) in shapes() {
        let active = format!("fence-active-{shape}");
        catalog_index(&engine, &info, &active, "ACTIVE").await;
        let scanned = batch(
            &engine,
            &info,
            &idx_key_schema,
            &projection,
            &active,
            GsiBackfillMode::Restore,
        )
        .await;
        assert_eq!(scanned, ITEMS);
        assert!(
            rows(&engine, &active).await.is_empty(),
            "{shape}: a batch for an ACTIVE index writes no row"
        );

        let gone = format!("fence-gone-{shape}");
        batch(
            &engine,
            &info,
            &idx_key_schema,
            &projection,
            &gone,
            GsiBackfillMode::Restore,
        )
        .await;
        assert!(
            rows(&engine, &gone).await.is_empty(),
            "{shape}: a batch for an index with no catalog document writes no row"
        );

        let creating = format!("fence-creating-{shape}");
        run_batch(
            &engine,
            &info,
            &idx_key_schema,
            &projection,
            &creating,
            GsiBackfillMode::Restore,
        )
        .await;
        assert_eq!(
            rows(&engine, &creating).await.len(),
            expected,
            "{shape}: a batch for a CREATING index writes its rows"
        );
    }
    finish(engine).await;
}

/// Run a batch of `mode` into `index_id` that is held after its read; while
/// it is held, another run of the job writes every row, the index goes
/// ACTIVE and a client moves every item's key; then release it. Returns the
/// index's rows afterwards.
async fn held_batch_past_active(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    idx_key_schema: &[KeySchemaElement],
    projection: &Projection,
    index_id: &str,
    mode: GsiBackfillMode,
) -> Vec<Document> {
    if mode == GsiBackfillMode::Restore {
        catalog_index(engine, info, index_id, "CREATING").await;
    }
    let (reached, release) = hold::arm(index_id, HoldPoint::Read);
    let held = spawn_batch(engine, info, idx_key_schema, projection, index_id, mode);
    reach(reached).await;

    // The other server: the whole job, then the worker's flip to ACTIVE.
    batch(engine, info, idx_key_schema, projection, index_id, mode).await;
    if mode == GsiBackfillMode::Restore {
        assert_eq!(
            flip(engine, index_id).await,
            1,
            "the flip finds the index CREATING"
        );
    }
    move_every_key(engine, info, idx_key_schema, projection, index_id).await;

    release.send(()).expect("release");
    let scanned = tokio::time::timeout(Duration::from_secs(60), held)
        .await
        .expect("the held batch ends")
        .expect("held batch task");
    assert_eq!(scanned, ITEMS);
    rows(engine, index_id).await
}

#[tokio::test]
async fn live_restore_backfill_batch_held_past_active_writes_no_row_for_an_old_key() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, _, projection) = table();
    let mut found = Vec::new();
    for (shape, idx_key_schema, expected) in shapes() {
        // Each shape starts from the restored items, before any move.
        engine
            .data_db
            .collection::<Document>(&data_collection_name(&info.table_id))
            .delete_many(doc! {})
            .await
            .expect("clear base");
        load_base(&engine, &info, false).await;
        let index = format!("fence-held-{shape}");
        let left = held_batch_past_active(
            &engine,
            &info,
            &idx_key_schema,
            &projection,
            &index,
            GsiBackfillMode::Restore,
        )
        .await;
        found.push((shape, old_rows(&left), left.len(), expected));
    }
    // (shape, rows for an old key, rows, rows expected), both shapes at once.
    assert_eq!(
        found,
        vec![
            ("gsi", 0, indexed_items(), indexed_items()),
            ("lsi", 0, shapes()[1].2, shapes()[1].2)
        ],
        "the held restore batch wrote rows for keys the items no longer hold"
    );
    finish(engine).await;
}

#[tokio::test]
async fn live_backfill_batch_held_past_a_key_move_writes_no_row_for_an_old_key() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, false).await;
    let left = held_batch_past_active(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        "fence-held-live",
        GsiBackfillMode::Live,
    )
    .await;
    assert_eq!(
        old_rows(&left),
        0,
        "the held live batch wrote rows for keys the items no longer hold"
    );
    assert_eq!(left.len(), indexed_items());
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_flip_waits_for_a_fenced_batch_transaction() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, false).await;
    let index = "fence-flip-waits";
    catalog_index(&engine, &info, index, "CREATING").await;
    let (reached, release) = hold::arm(index, HoldPoint::Fenced);
    let held = spawn_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        index,
        GsiBackfillMode::Restore,
    );
    reach(reached).await;

    // The batch's transaction has inserted its rows and matched the fence,
    // and has not committed: the worker's flip waits for it.
    let flipping = {
        let engine = engine.clone();
        tokio::spawn(async move { flip(&engine, index).await })
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    let waited = !flipping.is_finished();
    let rows_while_held = rows(&engine, index).await.len();

    release.send(()).expect("release");
    let scanned = tokio::time::timeout(Duration::from_secs(60), held)
        .await
        .expect("the held batch ends")
        .expect("held batch task");
    let matched = tokio::time::timeout(Duration::from_secs(60), flipping)
        .await
        .expect("the flip ends")
        .expect("flip task");
    // (the flip waited, rows visible while held, scanned, flip matched, rows)
    assert_eq!(
        (
            waited,
            rows_while_held,
            scanned,
            matched,
            rows(&engine, index).await.len()
        ),
        (true, 0, ITEMS, 1, indexed_items()),
        "the flip waits for the fenced batch, whose rows land before the index is ACTIVE"
    );
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_batch_whose_rows_another_run_committed_runs_again() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, false).await;
    let index = "fence-rows-committed";
    catalog_index(&engine, &info, index, "CREATING").await;
    let (reached, release) = hold::arm(index, HoldPoint::Present);
    let held = spawn_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        index,
        GsiBackfillMode::Restore,
    );
    reach(reached).await;

    // The held transaction has read that no row is present. A second run of
    // the same batch commits every row before the held one inserts.
    let scanned = batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        index,
        GsiBackfillMode::Restore,
    )
    .await;
    assert_eq!(scanned, ITEMS);
    let first = rows(&engine, index).await;
    assert_eq!(first.len(), indexed_items());

    release.send(()).expect("release");
    let scanned = tokio::time::timeout(Duration::from_secs(60), held)
        .await
        .expect("the held batch ends")
        .expect("the held batch runs again and completes");
    assert_eq!(scanned, ITEMS);
    assert_eq!(
        rows(&engine, index).await,
        first,
        "the rerun leaves the same rows"
    );
    finish(engine).await;
}
