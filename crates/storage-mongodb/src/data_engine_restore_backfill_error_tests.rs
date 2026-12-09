// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of a restore backfill batch whose insert meets more
//! than duplicate keys: a write concern error, alone or with duplicates, and
//! a duplicate beside another write error each fail the batch, so the worker
//! keeps its cursor and runs the batch again. And the replace of a duplicate
//! does not re-create a row that is no longer there.
//!
//! The write concern error is the server's own: a `w` of one more than the
//! replica set's member count applies the write and answers
//! `UnsatisfiableWriteConcern` beside any write errors, which needs no fail
//! point. The other write error is a
//! collection validator that refuses some rows. Same environment as the
//! sibling `tests` module.

use bson::{Bson, Document, RawDocumentBuf, doc};
use extenddb_storage::error::StorageError;

use super::tests::{
    BATCH, engine, finish, indexed_items, load_base, rows, run_batch, table, writes_to,
};
use crate::MongoEngine;
use crate::data::data_collection_name;
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

/// One restore batch over the whole base collection into `index_id`.
async fn restore_batch(engine: &MongoEngine, index_id: &str) -> Result<(), StorageError> {
    let (info, idx_key_schema, projection) = table();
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

    // A second run: every row present, so the server answers duplicates and
    // the write concern error together. The batch fails at the insert: no
    // replace is sent (a replace would meet the same write concern, so the
    // error alone does not show where the batch stopped).
    let index = "restore-backfill-wce-again";
    let first = restore_rows_of(&engine, index).await;
    assert_eq!(first.len(), indexed_items());
    writes.lock().expect("writes").clear();
    let error = restore_batch(&unsatisfiable, index).await;
    assert!(
        matches!(error, Err(StorageError::Internal(ref m)) if m.contains("Not enough data-bearing nodes")),
        "duplicates with a write concern error fail the batch: {error:?}"
    );
    assert_eq!(
        writes_to(&writes, &data_collection_name(index)),
        vec!["insert".to_owned()],
        "the batch stops at the insert's write concern error"
    );
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_duplicate_beside_another_write_error_fails_the_batch() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let (info, _, _) = table();
    load_base(&engine, &info, false).await;
    let index = "restore-backfill-mixed";
    let coll_name = data_collection_name(index);
    let first = restore_rows_of(&engine, index).await;

    // Remove the rows of index key `g1` and refuse them from now on: a second
    // run then meets duplicates for the other rows and a validation error
    // for these.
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
        "a duplicate beside a validation error fails the batch: {error:?}"
    );
    let left = rows(&engine, index).await;
    assert_eq!(left.len() as u64, first.len() as u64 - removed);
    finish(engine).await;
}

#[tokio::test]
async fn live_restore_backfill_replace_does_not_re_create_a_removed_row() {
    let Some((engine, _)) = engine().await else {
        return;
    };
    let coll = engine
        .data_db
        .collection::<RawDocumentBuf>("restore-backfill-replace");
    let present = doc! { "_id": "present", "item_data": "new" };
    let removed = doc! { "_id": "removed", "item_data": "new" };
    engine
        .data_db
        .collection::<Document>("restore-backfill-replace")
        .insert_one(doc! { "_id": "present", "item_data": "old" })
        .await
        .expect("seed");
    let raw = |d: &Document| RawDocumentBuf::from_document(d).expect("raw");
    super::replace_present(
        &coll,
        &[raw(&present), raw(&removed)],
        &[Bson::from("present"), Bson::from("removed")],
        &[0, 1],
    )
    .await
    .expect("replace");
    let stored: Vec<Document> = rows_of(&engine, "restore-backfill-replace").await;
    assert_eq!(
        stored,
        vec![present],
        "the present row is replaced and the removed one stays out"
    );
    finish(engine).await;
}

async fn rows_of(engine: &MongoEngine, collection: &str) -> Vec<Document> {
    use futures::TryStreamExt;
    engine
        .data_db
        .collection::<Document>(collection)
        .find(doc! {})
        .sort(doc! { "_id": 1 })
        .await
        .expect("find")
        .try_collect()
        .await
        .expect("collect")
}
