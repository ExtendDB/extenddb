// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of a GSI backfill over items whose first attribute
//! name, in sorted order, begins with `$`.
//!
//! `item_data` holds an item's attribute names in sorted order, and `$` sorts
//! before every letter and digit. The live backfill claims each base item
//! with a filter that compares the stored `item_data` with the copy the batch
//! read. MongoDB reads a bare document value whose first name begins with `$`
//! as an operator document. When MongoDB cannot read the names as an
//! expression, such as `$abc`, the filter fails with "unknown operator".
//! When it can, the expression may not match the item, as `$eq` and `$ne`
//! show, and the item is left out of the index. The claim compares with
//! `$eq`, which takes the value as a literal.
//!
//! The claim must still match only the exact document the batch read: an
//! item that changed after the read is left to the write path, which keeps
//! the index in step with it.
//!
//! The tests run each batch in live mode, which claims each item, and in
//! restore mode, which writes its rows in bulk with no claim. A restore
//! batch writes its rows only while the catalog holds the index as a restore
//! index still CREATING, so the restore half first writes that catalog
//! document as a restore's CreateTable does. The restore half checks that
//! both modes index the same items; it does not reach the claim filter.
//!
//! They read the replica set URI from `EXTENDDB_TEST_MONGODB_URI` and skip
//! without it; `EXTENDDB_TEST_MONGODB_REQUIRED` turns the skip into a
//! failure. Each test works in databases of its own and drops them, also
//! when it fails.

use std::future::Future;
use std::panic::AssertUnwindSafe;

use bson::{Document, doc};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, Item, KeySchemaElement, KeyType, Projection,
    ProjectionType, ScalarAttributeType, TableKeyInfo,
};
use futures::{FutureExt, TryStreamExt};

use crate::MongoEngine;
use crate::data::{data_collection_name, document_to_item, item_to_document};
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

const ITEMS: usize = 3;
const BASE_TABLE: &str = "backfill-names-base";
const INDEX_ID: &str = "backfill-names-index";

/// Run `body` on an engine with databases of its own, and drop them after
/// it, also when it panics. Returns without running it when there is no
/// replica set and none is required.
async fn with_engine<F, Fut>(body: F)
where
    F: FnOnce(MongoEngine) -> Fut,
    Fut: Future<Output = ()>,
{
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not; the \
         backfill name tests must run, not skip"
    );
    let Some(uri) = uri else {
        eprintln!("SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set");
        return;
    };
    let base = MongoEngine::new(
        &uri,
        "us-east-1",
        None,
        mongodb::options::ReadConcern::snapshot(),
    )
    .await
    .expect("engine");
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let engine = MongoEngine {
        catalog_db: base.client.database(&format!("n{}_cat", &tag[..12])),
        data_db: base.client.database(&format!("n{}_data", &tag[..12])),
        ..base
    };
    let (catalog_db, data_db) = (engine.catalog_db.clone(), engine.data_db.clone());
    let outcome = AssertUnwindSafe(body(engine)).catch_unwind().await;
    catalog_db.drop().await.expect("drop catalog");
    data_db.drop().await.expect("drop data");
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

fn key(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    }
}

fn def(name: &str) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: ScalarAttributeType::S,
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

/// A table with string hash key `hash`, and the index keyed `idx_key_schema`
/// projecting ALL.
fn table(hash: &str, idx_key_schema: &[KeySchemaElement]) -> (TableKeyInfo, Projection) {
    let key_schema = vec![key(hash, KeyType::Hash)];
    let mut attribute_definitions = vec![def(hash)];
    attribute_definitions.extend(idx_key_schema.iter().map(|k| def(&k.attribute_name)));
    let info = TableKeyInfo {
        table_id: BASE_TABLE.to_owned(),
        table_name: BASE_TABLE.to_owned(),
        key_schema: key_schema.clone(),
        base_key_schema: key_schema,
        attribute_definitions,
        ..Default::default()
    };
    let projection = Projection {
        projection_type: ProjectionType::All,
        non_key_attributes: None,
    };
    (info, projection)
}

/// An attribute of every item: its name, the prefix of its value, and the
/// cycle of the number after the prefix.
type Attr<'a> = (&'a str, &'a str, usize);

/// Item `i`: the hash key `hash` = `k<i>`, and each `(name, prefix, cycle)`
/// = `<prefix><i % cycle>`, the values the live measurements used.
fn item(hash: &str, attrs: &[Attr<'_>], i: usize) -> Item {
    let mut item = Item::new();
    item.insert(hash.to_owned(), s(&format!("k{i}")));
    for (name, prefix, cycle) in attrs {
        item.insert((*name).to_owned(), s(&format!("{prefix}{}", i % cycle)));
    }
    item
}

fn base_coll(engine: &MongoEngine) -> mongodb::Collection<Document> {
    engine
        .data_db
        .collection::<Document>(&data_collection_name(BASE_TABLE))
}

/// The index rows as items, sorted by their `hash` key.
async fn index_rows(engine: &MongoEngine, hash: &str) -> Vec<Item> {
    let mut rows: Vec<Item> = engine
        .data_db
        .collection::<Document>(&data_collection_name(INDEX_ID))
        .find(doc! {})
        .await
        .expect("find index rows")
        .try_collect::<Vec<Document>>()
        .await
        .expect("collect index rows")
        .iter()
        .map(|row| document_to_item(row).expect("index row item"))
        .collect();
    rows.sort_by(|a, b| format!("{:?}", a.get(hash)).cmp(&format!("{:?}", b.get(hash))));
    rows
}

/// No claim guard is left on any base document.
async fn assert_no_guard(engine: &MongoEngine) {
    let guarded = base_coll(engine)
        .count_documents(doc! { "_backfill_guard": { "$exists": true } })
        .await
        .expect("count guarded");
    assert_eq!(guarded, 0, "a claim guard was left on a base document");
}

/// The catalog document a restore's CreateTable writes for the GSI
/// `INDEX_ID` keyed `idx_key_schema`: a restore index still CREATING, the
/// state in which a restore batch writes its rows.
async fn catalog_restore_index(
    engine: &MongoEngine,
    info: &TableKeyInfo,
    idx_key_schema: &[KeySchemaElement],
    projection: &Projection,
) {
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .insert_one(doc! {
            "_id": { "table_id": &info.table_id, "index_name": INDEX_ID },
            "index_id": INDEX_ID,
            "index_type": "GSI",
            "key_schema": bson::to_bson(idx_key_schema).expect("key schema"),
            "projection": bson::to_bson(projection).expect("projection"),
            "index_status": "CREATING",
            "provisioned_throughput": bson::Bson::Null,
            "backfill_mode": "restore",
        })
        .await
        .expect("catalog restore index");
}

/// The `restore_batches` count on the catalog document of `INDEX_ID`.
async fn restore_batches(engine: &MongoEngine) -> i64 {
    engine
        .catalog_db
        .collection::<Document>("indexes")
        .find_one(doc! { "index_id": INDEX_ID })
        .await
        .expect("find catalog index")
        .expect("catalog index")
        .get_i64("restore_batches")
        .expect("restore_batches")
}

/// Load [`ITEMS`] items into a table with hash key `hash`, run one backfill
/// batch in `mode` into an index keyed `idx_key_schema`, and check that every
/// item is in the index with all of its attributes.
async fn check(hash: &str, attrs: &[Attr<'_>], idx_key_schema: &[KeySchemaElement]) {
    for mode in [GsiBackfillMode::Live, GsiBackfillMode::Restore] {
        with_engine(|engine| async move {
            let (info, projection) = table(hash, idx_key_schema);
            if mode == GsiBackfillMode::Restore {
                catalog_restore_index(&engine, &info, idx_key_schema, &projection).await;
            }
            for i in 0..ITEMS {
                let document = item_to_document(
                    &item(hash, attrs, i),
                    &info.key_schema,
                    &info.attribute_definitions,
                )
                .expect("base document");
                base_coll(&engine)
                    .insert_one(document)
                    .await
                    .expect("insert base item");
            }
            let context = GsiBackfillContext {
                key_info: &info,
                index_id: INDEX_ID,
                idx_key_schema,
                projection: &projection,
                mode,
            };
            let progress = engine
                .backfill_gsi_batch(&context, None, 100)
                .await
                .expect("backfill batch");
            assert_eq!(progress.scanned, ITEMS);
            assert!(progress.done);

            let rows = index_rows(&engine, hash).await;
            let want: Vec<Item> = (0..ITEMS).map(|i| item(hash, attrs, i)).collect();
            assert_eq!(rows, want, "every base item has its index row ({mode:?})");
            assert_no_guard(&engine).await;
            if mode == GsiBackfillMode::Restore {
                assert_eq!(
                    restore_batches(&engine).await,
                    1,
                    "the batch passed the fence"
                );
            }
        })
        .await;
    }
}

#[tokio::test]
async fn live_backfill_indexes_an_index_key_named_with_a_leading_dollar() {
    check("pk", &[("$abc", "g", 2)], &[key("$abc", KeyType::Hash)]).await;
}

#[tokio::test]
async fn live_backfill_indexes_a_range_key_named_with_a_leading_dollar() {
    check(
        "pk",
        &[("h", "h", 1), ("$r", "r", ITEMS)],
        &[key("h", KeyType::Hash), key("$r", KeyType::Range)],
    )
    .await;
}

#[tokio::test]
async fn live_backfill_indexes_items_whose_other_attribute_has_a_leading_dollar() {
    check(
        "pk",
        &[("g", "g", 2), ("$x", "x", 1)],
        &[key("g", KeyType::Hash)],
    )
    .await;
}

/// Every name of the item is a query operator, so the bare filter ran as an
/// operator expression and left the item out of an index that went ACTIVE.
/// Measured on DynamoDB for this shape: the index on `$ne` holds all three
/// items (Scan Count 3; Query g0 returns k0 and k2, g1 returns k1).
#[tokio::test]
async fn live_backfill_indexes_items_whose_names_are_all_query_operators() {
    check("$eq", &[("$ne", "g", 2)], &[key("$ne", KeyType::Hash)]).await;
}

/// The batch read `read`, an item whose first name is `$abc`; the stored
/// item is then `stored`, a different document, before the claim. The claim
/// matches nothing, so no index row is written for the read image, and no
/// guard is left.
async fn check_claim_skips(read: Item, stored: impl FnOnce(&Document) -> Document) {
    with_engine(|engine| async move {
        let idx_key_schema = [key("$abc", KeyType::Hash)];
        let (info, projection) = table("pk", &idx_key_schema);
        let read_doc = item_to_document(&read, &info.key_schema, &info.attribute_definitions)
            .expect("read document");
        let stored_doc = stored(&read_doc);
        // `Document` equality ignores field order, so compare the encoded bytes.
        assert_ne!(
            bson::to_vec(&stored_doc).expect("encode stored"),
            bson::to_vec(&read_doc).expect("encode read"),
            "the stored document differs"
        );
        base_coll(&engine)
            .insert_one(stored_doc)
            .await
            .expect("insert stored item");

        let context = GsiBackfillContext {
            key_info: &info,
            index_id: INDEX_ID,
            idx_key_schema: &idx_key_schema,
            projection: &projection,
            mode: GsiBackfillMode::Live,
        };
        let idx_coll = engine
            .data_db
            .collection::<Document>(&data_collection_name(INDEX_ID));
        engine
            .backfill_gsi_item(&base_coll(&engine), &idx_coll, &context, &read_doc, &read)
            .await
            .expect("claim of a changed item");

        let rows = index_rows(&engine, "pk").await;
        assert!(
            rows.is_empty(),
            "an index row was written for the read image: {rows:?}"
        );
        assert_no_guard(&engine).await;
    })
    .await;
}

/// `read_doc` with its `item_data` replaced by `item`'s.
fn with_item_data(read_doc: &Document, item: &Item) -> Document {
    let (info, _) = table("pk", &[key("$abc", KeyType::Hash)]);
    let mut stored = read_doc.clone();
    let changed = item_to_document(item, &info.key_schema, &info.attribute_definitions)
        .expect("changed document");
    stored.insert(
        "item_data",
        changed.get("item_data").expect("item_data").clone(),
    );
    stored
}

/// The stored item's `$abc` value changed after the batch read.
#[tokio::test]
async fn live_backfill_claim_skips_an_item_that_changed_after_the_batch_read() {
    check_claim_skips(item("pk", &[("$abc", "old", 1)], 0), |read_doc| {
        with_item_data(read_doc, &item("pk", &[("$abc", "new", 1)], 0))
    })
    .await;
}

/// The stored item lost an attribute the batch read; its other names and
/// values are those the batch read.
#[tokio::test]
async fn live_backfill_claim_skips_an_item_that_lost_an_attribute_after_the_batch_read() {
    check_claim_skips(
        item("pk", &[("$abc", "g", 1), ("$x", "x", 1)], 0),
        |read_doc| with_item_data(read_doc, &item("pk", &[("$abc", "g", 1)], 0)),
    )
    .await;
}

/// The stored `item_data` holds the names and values the batch read, in
/// another order. The claim compares the whole document, so it matches
/// only the one the batch read.
#[tokio::test]
async fn live_backfill_claim_skips_an_item_whose_names_changed_order_after_the_batch_read() {
    check_claim_skips(
        item("pk", &[("$abc", "g", 1), ("$x", "x", 1)], 0),
        |read_doc| {
            let data = read_doc.get_document("item_data").expect("item_data");
            let mut reversed = Document::new();
            for (name, value) in data.iter().collect::<Vec<_>>().into_iter().rev() {
                reversed.insert(name.clone(), value.clone());
            }
            assert_ne!(
                data.keys().collect::<Vec<_>>(),
                reversed.keys().collect::<Vec<_>>(),
                "the order changed"
            );
            let mut stored = read_doc.clone();
            stored.insert("item_data", reversed);
            stored
        },
    )
    .await;
}
