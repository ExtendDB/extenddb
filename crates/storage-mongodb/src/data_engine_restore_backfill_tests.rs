// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of a restore backfill batch: its rows go to the server
//! in one insert, they equal the rows the live backfill writes for the same
//! base items, and a second run of the batch (a resume after a restart, or a
//! second server's worker) leaves the same rows.
//!
//! They read the replica set URI from `EXTENDDB_TEST_MONGODB_URI` and skip
//! without it; `EXTENDDB_TEST_MONGODB_REQUIRED` turns the skip into a
//! failure. Each test works in databases of its own and drops them.

use std::sync::{Arc, Mutex};

use bson::{Document, doc};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, Item, KeySchemaElement, KeyType, Projection,
    ProjectionType, ScalarAttributeType, TableKeyInfo,
};
use futures::TryStreamExt;

use crate::MongoEngine;
use crate::data::{data_collection_name, item_to_document};
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

/// Base items per test; under one batch, so one call reads them all.
pub(super) const ITEMS: usize = 500;
pub(super) const BATCH: i64 = 1000;
/// The projected attribute of a big item: [`ITEMS`] of them hold between
/// one and two times the restore batch's byte bound.
const BIG_BYTES: usize = 64 * 1024;

/// Write commands the client sent, as (command name, collection).
pub(super) type Writes = Arc<Mutex<Vec<(String, String)>>>;

fn uri() -> Option<String> {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not; the \
         restore backfill tests must run, not skip"
    );
    uri
}

/// An engine on databases of its own, whose client records every write
/// command it sends.
pub(super) async fn engine() -> Option<(MongoEngine, Writes)> {
    let Some(uri) = uri() else {
        eprintln!("SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set");
        return None;
    };
    let writes: Writes = Arc::default();
    let sink = writes.clone();
    let mut options = crate::guarded_client_options(&uri, None, false)
        .await
        .expect("client options");
    options.command_event_handler = Some(mongodb::event::EventHandler::callback(
        move |event: mongodb::event::command::CommandEvent| {
            if let mongodb::event::command::CommandEvent::Started(started) = event
                && matches!(
                    started.command_name.as_str(),
                    "insert" | "update" | "delete" | "findAndModify"
                )
            {
                let coll = started
                    .command
                    .get_str(&started.command_name)
                    .unwrap_or_default()
                    .to_owned();
                sink.lock()
                    .expect("writes")
                    .push((started.command_name, coll));
            }
        },
    ));
    let client = mongodb::Client::with_options(options).expect("client");
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let engine = MongoEngine {
        client: client.clone(),
        catalog_db: client.database(&format!("r{}_cat", &tag[..12])),
        data_db: client.database(&format!("r{}_data", &tag[..12])),
        region: "us-east-1".to_owned(),
        gsi_cache: Arc::default(),
        tx_read_concern: mongodb::options::ReadConcern::snapshot(),
        backup_liveness: crate::backup_engine::BackupLiveness::default(),
    };
    Some((engine, writes))
}

pub(super) async fn finish(engine: MongoEngine) {
    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

fn key(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    }
}

fn def(name: &str, attribute_type: ScalarAttributeType) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type,
    }
}

/// A table keyed `pk` (S) and `sk` (N), with an index on `g` (S) and `n`
/// (N) projecting `a`.
pub(super) fn table() -> (TableKeyInfo, Vec<KeySchemaElement>, Projection) {
    let key_schema = vec![key("pk", KeyType::Hash), key("sk", KeyType::Range)];
    let info = TableKeyInfo {
        table_id: "restore-backfill-base".to_owned(),
        table_name: "restore-backfill-base".to_owned(),
        key_schema: key_schema.clone(),
        base_key_schema: key_schema,
        attribute_definitions: vec![
            def("pk", ScalarAttributeType::S),
            def("sk", ScalarAttributeType::N),
            def("g", ScalarAttributeType::S),
            def("n", ScalarAttributeType::N),
        ],
        ..Default::default()
    };
    let projection = Projection {
        projection_type: ProjectionType::Include,
        non_key_attributes: Some(vec!["a".to_owned()]),
    };
    (
        info,
        vec![key("g", KeyType::Hash), key("n", KeyType::Range)],
        projection,
    )
}

/// Item `i`: every fifth has no index key, every seventh an index key of
/// the wrong type; both are left out of the index.
fn item(i: usize) -> Item {
    let mut item = Item::new();
    item.insert("pk".to_owned(), AttributeValue::S(format!("p{}", i % 37)));
    item.insert("sk".to_owned(), AttributeValue::N(i.to_string()));
    item.insert("a".to_owned(), AttributeValue::S(format!("a{i}")));
    item.insert("b".to_owned(), AttributeValue::S(format!("b{i}")));
    if !i.is_multiple_of(5) {
        let g = if i.is_multiple_of(7) {
            AttributeValue::N(i.to_string())
        } else {
            AttributeValue::S(format!("g{}", i % 4))
        };
        item.insert("g".to_owned(), g);
        item.insert("n".to_owned(), AttributeValue::N(format!("{}.5", i % 11)));
    }
    item
}

/// The base collection, loaded with [`ITEMS`] items; with `big`, each
/// carries a projected attribute of [`BIG_BYTES`].
pub(super) async fn load_base(engine: &MongoEngine, info: &TableKeyInfo, big: bool) {
    let docs: Vec<Document> = (0..ITEMS)
        .map(|i| {
            let mut item = item(i);
            if big {
                item.insert("a".to_owned(), AttributeValue::S("x".repeat(BIG_BYTES)));
            }
            item_to_document(&item, &info.key_schema, &info.attribute_definitions)
        })
        .collect::<Result<_, _>>()
        .expect("base documents");
    engine
        .data_db
        .collection::<Document>(&data_collection_name(&info.table_id))
        .insert_many(docs)
        .await
        .expect("load base");
}

/// The catalog document of the restore index `index_id` of `info`'s table,
/// at `status`: a restore batch writes its rows only while it is CREATING.
pub(super) async fn catalog_index(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    index_id: &str,
    status: &str,
) {
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .update_one(
            doc! { "_id": { "table_id": &info.table_id, "index_name": index_id } },
            doc! { "$set": {
                "index_id": index_id,
                "index_status": status,
                "backfill_mode": "restore",
            } },
        )
        .upsert(true)
        .await
        .expect("catalog index");
}

/// One batch over the whole base collection into the index `index_id`; a
/// restore batch's index is CREATING in the catalog.
pub(super) async fn run_batch(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    idx_key_schema: &[KeySchemaElement],
    projection: &Projection,
    index_id: &str,
    mode: GsiBackfillMode,
) {
    if mode == GsiBackfillMode::Restore {
        catalog_index(engine, info, index_id, "CREATING").await;
    }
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
    assert_eq!(progress.scanned, ITEMS);
    assert!(progress.done);
}

pub(super) async fn rows(engine: &MongoEngine, index_id: &str) -> Vec<Document> {
    engine
        .data_db
        .collection::<Document>(&data_collection_name(index_id))
        .find(doc! {})
        .sort(doc! { "_id": 1 })
        .await
        .expect("find rows")
        .try_collect()
        .await
        .expect("collect rows")
}

pub(super) fn writes_to(writes: &Writes, coll: &str) -> Vec<String> {
    writes
        .lock()
        .expect("writes")
        .iter()
        .filter(|(_, c)| c == coll)
        .map(|(name, _)| name.clone())
        .collect()
}

/// Expected index rows: item `i` has a string `g` (not every fifth, not
/// every seventh).
pub(super) fn indexed_items() -> usize {
    (0..ITEMS)
        .filter(|i| !i.is_multiple_of(5) && !i.is_multiple_of(7))
        .count()
}

#[tokio::test]
async fn live_restore_backfill_batch_is_one_insert_with_the_live_paths_rows() {
    let Some((engine, writes)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, false).await;

    let restore_index = "restore-backfill-restore";
    run_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        restore_index,
        GsiBackfillMode::Restore,
    )
    .await;
    assert_eq!(
        writes_to(&writes, &data_collection_name(restore_index)),
        vec!["insert".to_owned()],
        "a restore batch writes its rows in one insert"
    );

    let live_index = "restore-backfill-live";
    run_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        live_index,
        GsiBackfillMode::Live,
    )
    .await;
    let restored = rows(&engine, restore_index).await;
    assert_eq!(restored.len(), indexed_items());
    assert_eq!(
        restored,
        rows(&engine, live_index).await,
        "the restore batch's rows equal the live backfill's"
    );
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_batch_run_again_leaves_the_same_rows() {
    let Some((engine, writes)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, false).await;
    let index = "restore-backfill-again";
    let coll_name = data_collection_name(index);
    let coll = engine.data_db.collection::<Document>(&coll_name);

    run_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        index,
        GsiBackfillMode::Restore,
    )
    .await;
    let first = rows(&engine, index).await;
    assert_eq!(first.len(), indexed_items());

    // What an interrupted earlier run can leave: some rows present and
    // some missing.
    let missing: Vec<_> = first[1..4]
        .iter()
        .map(|r| r.get("_id").cloned().expect("_id"))
        .collect();
    coll.delete_many(doc! { "_id": { "$in": missing } })
        .await
        .expect("remove rows");
    writes.lock().expect("writes").clear();

    run_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        index,
        GsiBackfillMode::Restore,
    )
    .await;
    assert_eq!(
        rows(&engine, index).await,
        first,
        "the second run leaves the first run's rows"
    );
    assert_eq!(
        writes_to(&writes, &coll_name),
        vec!["insert".to_owned()],
        "a rerun of a batch is one insert"
    );
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_batch_of_big_items_ends_at_the_byte_bound() {
    let Some((engine, writes)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, true).await;
    const {
        assert!(
            ITEMS * BIG_BYTES > super::BATCH_BYTES && ITEMS * BIG_BYTES < 2 * super::BATCH_BYTES
        )
    };

    let restore_index = "restore-backfill-big";
    catalog_index(&engine, &info, restore_index, "CREATING").await;
    let context = GsiBackfillContext {
        key_info: &info,
        index_id: restore_index,
        idx_key_schema: &idx_key_schema,
        projection: &projection,
        mode: GsiBackfillMode::Restore,
    };
    let mut scanned = Vec::new();
    let mut cursor = None;
    loop {
        let progress = engine
            .backfill_gsi_batch(&context, cursor.as_ref(), BATCH)
            .await
            .expect("backfill batch");
        scanned.push(progress.scanned);
        if progress.done {
            break;
        }
        cursor = progress.last_id;
        assert!(scanned.len() < 10, "no end after {scanned:?}");
    }
    assert_eq!(
        scanned.len(),
        2,
        "two batches of at most the byte bound: {scanned:?}"
    );
    assert_eq!(scanned.iter().sum::<usize>(), ITEMS);
    assert_eq!(
        writes_to(&writes, &data_collection_name(restore_index)),
        vec!["insert".to_owned(); 2],
        "one insert per batch"
    );

    let live_index = "restore-backfill-big-live";
    run_batch(
        &engine,
        &info,
        &idx_key_schema,
        &projection,
        live_index,
        GsiBackfillMode::Live,
    )
    .await;
    let restored = rows(&engine, restore_index).await;
    assert_eq!(restored.len(), indexed_items());
    assert_eq!(restored, rows(&engine, live_index).await);
    finish(engine).await;
}
