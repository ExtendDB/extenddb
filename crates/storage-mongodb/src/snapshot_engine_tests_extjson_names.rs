// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The snapshot stream over items whose attribute names or map keys are BSON
//! extended JSON keys, such as `$oid`. A store-backed CreateBackup reads the
//! table through this stream, and a document holding such a name read
//! through `bson::Document` failed, which failed the backup
//! (`crate::data::stored`).

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::AttributeValue;

use extenddb_storage::TableEngine;
use extenddb_storage::snapshot_conformance;

use super::tests::{ACCOUNT, fixture, hooks, uri};
use super::*;

const NAMES: [&str; 18] = [
    "$oid",
    "$numberLong",
    "$numberInt",
    "$numberDouble",
    "$numberDecimal",
    "$date",
    "$binary",
    "$regularExpression",
    "$minKey",
    "$maxKey",
    "$timestamp",
    "$code",
    "$symbol",
    "$undefined",
    "$uuid",
    "$dbPointer",
    "$scope",
    "$numberDecimalBytes",
];

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

/// Every item holding one of the names comes out of the stream as written.
#[tokio::test]
async fn the_stream_returns_items_named_with_extended_json_keys() {
    let Some(uri) = uri() else {
        eprintln!("SKIP the_stream_returns_items_named_with_extended_json_keys: no MongoDB");
        return;
    };
    let _hooks = hooks().await;
    let engine = fixture(&uri).await;
    engine
        .create_table(ACCOUNT, snapshot_conformance::table_input("names"))
        .await
        .expect("create");
    snapshot_conformance::wait_active(&*engine, ACCOUNT, "names", || async {
        let _ = extenddb_storage::WorkerStore::process_control_plane_transitions(&*engine).await;
    })
    .await;
    let key_info = engine
        .table_key_info(ACCOUNT, "names")
        .await
        .expect("key info");
    let mut written = Vec::new();
    for (i, name) in NAMES.iter().enumerate() {
        let item: Item = [
            ("pk".to_owned(), s(name)),
            ("sk".to_owned(), AttributeValue::N(i.to_string())),
            ((*name).to_owned(), s("x")),
            (
                "m".to_owned(),
                AttributeValue::M([((*name).to_owned(), s("y"))].into_iter().collect()),
            ),
            (
                "l".to_owned(),
                AttributeValue::L(vec![AttributeValue::M(
                    [((*name).to_owned(), AttributeValue::Bool(true))]
                        .into_iter()
                        .collect(),
                )]),
            ),
        ]
        .into_iter()
        .collect();
        extenddb_storage::DataEngine::put_item(
            &*engine,
            &key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("put");
        written.push(item);
    }
    let snapshot = engine
        .open_table_snapshot(ACCOUNT, "names")
        .await
        .expect("open");
    let results: Vec<Result<Item, StorageError>> =
        futures::StreamExt::collect(snapshot.items).await;
    let mut read: Vec<Item> = results.into_iter().map(|r| r.expect("an item")).collect();
    let pk = |i: &Item| format!("{:?}", i.get("pk"));
    read.sort_by_key(pk);
    written.sort_by_key(pk);
    assert_eq!(read, written);
}
