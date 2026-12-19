// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A live MongoDB test of what one restore backfill batch holds: its base
//! documents encoded, decoded one at a time, so the batch's peak memory is
//! a small multiple of its encoded size even for items of many small maps,
//! whose decoded form is about forty times their encoded size.
//!
//! The crate's test binary counts, per thread, the bytes the thread has
//! allocated and not freed. A `#[tokio::test]` runs on one thread, the
//! driver's tasks included, so the peak of that count during a batch is the
//! batch's memory. Same environment as the sibling `tests` module.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use bson::Document;
use extenddb_core::types::{AttributeValue, Item};

use super::tests::{BATCH, catalog_index, engine, finish, table};
use crate::MongoEngine;
use crate::data::{data_collection_name, item_to_document};
use crate::data_engine::{GsiBackfillContext, GsiBackfillMode};

/// The system allocator, counting per thread.
struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn add(bytes: isize) {
    // `try_with`: the counters may be gone while a thread exits.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + bytes;
        live.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

// SAFETY: every call is forwarded to `System` unchanged; the counters are
// thread-local cells that allocate nothing.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add(layout.size() as isize);
        // SAFETY: forwarded with the caller's layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        add(-(layout.size() as isize));
        // SAFETY: `ptr` came from `System` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        add(new_size as isize - layout.size() as isize);
        // SAFETY: forwarded with the caller's pointer and layout.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// Base items, each with 3,000 small maps: about 173 KB encoded.
const MAP_ITEMS: usize = 60;
const MAPS: usize = 3_000;

fn map_item(i: usize) -> Item {
    let maps = (0..MAPS)
        .map(|j| {
            let inner: Item = [
                ("a".to_owned(), AttributeValue::N(j.to_string())),
                ("b".to_owned(), AttributeValue::S("xy".to_owned())),
            ]
            .into_iter()
            .collect();
            (format!("k{j:04}"), AttributeValue::M(inner))
        })
        .collect();
    [
        ("pk".to_owned(), AttributeValue::S(format!("p{}", i % 37))),
        ("sk".to_owned(), AttributeValue::N(i.to_string())),
        ("g".to_owned(), AttributeValue::S(format!("g{}", i % 4))),
        ("n".to_owned(), AttributeValue::N("1".to_owned())),
        ("a".to_owned(), AttributeValue::M(maps)),
    ]
    .into_iter()
    .collect()
}

/// `engine` on a client without a command event handler.
async fn quiet(engine: &MongoEngine) -> MongoEngine {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI").expect("uri");
    let options = crate::guarded_client_options(&uri, None, false)
        .await
        .expect("client options");
    let client = mongodb::Client::with_options(options).expect("client");
    MongoEngine {
        catalog_db: client.database(engine.catalog_db.name()),
        data_db: client.database(engine.data_db.name()),
        client,
        ..engine.clone()
    }
}

/// Load the base collection; the encoded bytes it holds.
async fn load_maps(engine: &MongoEngine) -> usize {
    let (info, _, _) = table();
    let docs: Vec<Document> = (0..MAP_ITEMS)
        .map(|i| item_to_document(&map_item(i), &info.key_schema, &info.attribute_definitions))
        .collect::<Result<_, _>>()
        .expect("base documents");
    let encoded = docs
        .iter()
        .map(|d| bson::to_vec(d).expect("encode").len())
        .sum();
    engine
        .data_db
        .collection::<Document>(&data_collection_name(&info.table_id))
        .insert_many(docs)
        .await
        .expect("load base");
    encoded
}

#[tokio::test]
async fn live_restore_backfill_batch_of_many_small_maps_holds_about_its_encoded_size() {
    // The fixture's client records each command's document, which decodes
    // every batch in full; this engine's client records nothing.
    let Some((recording, _)) = engine().await else {
        return;
    };
    let engine = quiet(&recording).await;
    let encoded = load_maps(&engine).await;
    assert!(encoded < super::BATCH_BYTES, "one batch: {encoded} bytes");
    // The index projects `a`, so each row carries the item's maps.
    let (info, idx_key_schema, projection) = table();
    catalog_index(&engine, &info, "restore-backfill-maps", "CREATING").await;
    let context = GsiBackfillContext {
        key_info: &info,
        index_id: "restore-backfill-maps",
        idx_key_schema: &idx_key_schema,
        projection: &projection,
        mode: GsiBackfillMode::Restore,
    };

    let start = LIVE.with(Cell::get);
    PEAK.with(|peak| peak.set(start));
    let progress = engine
        .backfill_gsi_batch(&context, None, BATCH)
        .await
        .expect("backfill batch");
    let peak = PEAK.with(Cell::get) - start;
    assert_eq!(progress.scanned, MAP_ITEMS);
    assert!(progress.done);

    // The encoded documents, the driver's reply and insert buffers, and
    // the encoded rows (each about as large), with one item's decoded forms
    // at a time: measured at 5.07 times the encoded batch, against 6.07
    // times with a second encoded copy of the batch held and 41 times with
    // the batch held decoded; a full batch of these items allocated 5.7
    // times its 16 MiB bound. The bound sits between the first two.
    assert!(
        peak * 2 < 11 * encoded as isize,
        "the batch peaked at {peak} bytes for {encoded} encoded bytes of base documents"
    );
    finish(engine).await;
}
