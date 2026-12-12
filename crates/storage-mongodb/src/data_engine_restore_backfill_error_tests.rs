// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of a restore backfill batch whose write fails: a write
//! concern error, on rows to insert or on a batch whose rows are all
//! present, and a refused row beside present rows each fail the batch, so
//! the worker keeps its cursor and runs the batch again. A base document
//! that does not decode fails the batch on the restore and the live path
//! alike.
//!
//! The write concern error is the server's own: a `w` of one more than the
//! replica set's member count applies the write and answers
//! `UnsatisfiableWriteConcern` beside any write errors, which needs no fail
//! point. The other write error is a
//! collection validator that refuses some rows. Same environment as the
//! sibling `tests` module.

use bson::{Document, RawDocumentBuf, doc};
use extenddb_storage::error::StorageError;

use super::tests::{
    BATCH, catalog_index, engine, finish, indexed_items, load_base, rows, run_batch, table,
    writes_to,
};
use crate::MongoEngine;
use crate::data::data_collection_name;
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

/// One restore batch over the whole base collection into `index_id`.
async fn restore_batch(engine: &MongoEngine, index_id: &str) -> Result<(), StorageError> {
    let (info, idx_key_schema, projection) = table();
    catalog_index(engine, &info, index_id, "CREATING").await;
    let context = GsiBackfillContext {
        key_info: &info,
        index_id,
        idx_key_schema: &idx_key_schema,
        projection: &projection,
        mode: GsiBackfillMode::Restore,
    };
    engine
        .backfill_gsi_batch(&context, None, BATCH)
        .await
        .map(|_| ())
}

/// `engine` with a data database that asks for one acknowledgment more than
/// the replica set has members, which the server can never satisfy.
async fn with_unsatisfiable_write_concern(engine: &MongoEngine) -> MongoEngine {
    let status = engine
        .client
        .database("admin")
        .run_command(doc! { "replSetGetStatus": 1 })
        .await
        .expect("replSetGetStatus");
    let members = status.get_array("members").expect("members").len();
    let concern = mongodb::options::WriteConcern::builder()
        .w(mongodb::options::Acknowledgment::Nodes(
            u32::try_from(members + 1).expect("member count"),
        ))
        .w_timeout(std::time::Duration::from_secs(1))
        .build();
    let data_db = engine.client.database_with_options(
        engine.data_db.name(),
        mongodb::options::DatabaseOptions::builder()
            .write_concern(concern)
            .build(),
    );
    MongoEngine {
        data_db,
        ..engine.clone()
    }
}

async fn restore_rows_of(engine: &MongoEngine, index_id: &str) -> Vec<Document> {
    let (info, idx_key_schema, projection) = table();
    run_batch(
        engine,
        &info,
        &idx_key_schema,
        &projection,
        index_id,
        GsiBackfillMode::Restore,
    )
    .await;
    rows(engine, index_id).await
}

#[tokio::test]
async fn live_restore_backfill_write_concern_error_fails_the_batch() {
    let Some((engine, writes)) = engine().await else {
        return;
    };
    let (info, _, _) = table();
    load_base(&engine, &info, false).await;
    let unsatisfiable = with_unsatisfiable_write_concern(&engine).await;

    // A first run: no row present, so the write concern error comes alone.
    let error = restore_batch(&unsatisfiable, "restore-backfill-wce-first").await;
    assert!(
        matches!(error, Err(StorageError::Internal(ref m)) if m.contains("Not enough data-bearing nodes")),
        "a write concern error alone fails the batch: {error:?}"
    );

    // A second run: every row present, so the batch inserts nothing, and
    // the commit of its fenced transaction answers the write concern error.
    let index = "restore-backfill-wce-again";
    let first = restore_rows_of(&engine, index).await;
    assert_eq!(first.len(), indexed_items());
    writes.lock().expect("writes").clear();
    let error = restore_batch(&unsatisfiable, index).await;
    assert!(
        matches!(error, Err(StorageError::Internal(ref m)) if m.contains("Not enough data-bearing nodes")),
        "a batch of present rows with a write concern error fails: {error:?}"
    );
    assert_eq!(
        writes_to(&writes, &data_collection_name(index)),
        Vec::<String>::new(),
        "present rows are not inserted again"
    );
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_refused_row_beside_present_rows_fails_the_batch() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, _, _) = table();
    load_base(&engine, &info, false).await;
    let index = "restore-backfill-mixed";
    let coll_name = data_collection_name(index);
    let first = restore_rows_of(&engine, index).await;

    // Remove the rows of index key `g1` and refuse them from now on: a second
    // run then finds the other rows present, inserts only these, and meets a
    // validation error.
    let coll = engine.data_db.collection::<Document>(&coll_name);
    let removed = coll
        .delete_many(doc! { "pk": "g1" })
        .await
        .expect("remove rows")
        .deleted_count;
    assert!(removed > 0);
    engine
        .data_db
        .run_command(doc! { "collMod": &coll_name, "validator": { "pk": { "$ne": "g1" } } })
        .await
        .expect("validator");

    let error = restore_batch(&engine, index).await;
    assert!(
        matches!(error, Err(StorageError::Internal(ref m)) if m.contains("121") || m.contains("validation")),
        "a refused row beside present rows fails the batch: {error:?}"
    );
    let left = rows(&engine, index).await;
    assert_eq!(left.len() as u64, first.len() as u64 - removed);
    finish(engine).await;
}

/// Write a base document whose `item_data` holds a string that is not
/// UTF-8, which the server stores as sent and the driver cannot decode.
async fn write_undecodable_base_document(engine: &MongoEngine) {
    let (info, _, _) = table();
    let mut bytes =
        bson::to_vec(&doc! { "_id": "undecodable", "item_data": { "s": "XX" } }).expect("encode");
    let at = bytes
        .windows(2)
        .position(|w| w == b"XX")
        .expect("placeholder");
    bytes[at] = 0xff;
    bytes[at + 1] = 0xfe;
    let raw = RawDocumentBuf::from_bytes(bytes).expect("framing");
    engine
        .data_db
        .collection::<RawDocumentBuf>(&data_collection_name(&info.table_id))
        .insert_one(raw)
        .await
        .expect("write the undecodable document");
}

#[tokio::test]
async fn live_backfill_batch_fails_on_a_base_document_that_does_not_decode() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, idx_key_schema, projection) = table();
    load_base(&engine, &info, false).await;
    write_undecodable_base_document(&engine).await;
    for (mode, index) in [
        (GsiBackfillMode::Restore, "undecodable-restore"),
        (GsiBackfillMode::Live, "undecodable-live"),
    ] {
        let context = GsiBackfillContext {
            key_info: &info,
            index_id: index,
            idx_key_schema: &idx_key_schema,
            projection: &projection,
            mode,
        };
        let result = engine.backfill_gsi_batch(&context, None, BATCH).await;
        assert!(
            matches!(result, Err(StorageError::Internal(ref m)) if m.contains("base document")),
            "{mode:?}: an undecodable base document fails the batch, so the index stays \
             CREATING rather than going ACTIVE without its row: {:?}",
            result.map(|p| (p.scanned, p.done))
        );
    }
    finish(engine).await;
}
