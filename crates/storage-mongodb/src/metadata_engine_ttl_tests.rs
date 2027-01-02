// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL sweep's candidate search on a live MongoDB replica set from
//! `EXTENDDB_TEST_MONGODB_URI`. Without the variable the test reports a skip
//! and passes, unless `EXTENDDB_TEST_MONGODB_REQUIRED` is set, as in CI. The
//! test uses its own catalog and data databases and drops them when it passes.
//!
//! The native `ADD` pipeline writes the `Decimal128` text of its sum, so
//! `1699999999.5 + 0.5` is stored as `1700000000.0`. Amazon DynamoDB stores
//! and returns that sum as `1700000000` (measured 2026-12-10), an integer
//! epoch, so the sweep treats the stored text as the integer it holds.

use std::collections::{BTreeSet, HashMap};

use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, Item, KeySchemaElement,
    KeyType, ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::{DataEngine, MetadataEngine, TableEngine};
use futures::TryStreamExt;
use mongodb::bson::{Document, doc};

use super::stored_ttl_epoch;

use crate::MongoEngine;
use crate::data::{data_collection_name, item_to_document, pk_filter};

const ACCOUNT: &str = "123456789012";
const TABLE: &str = "t_ttl_sweep";

fn uri() -> Option<String> {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not; the \
         MongoDB TTL sweep test must run, not skip"
    );
    uri
}

async fn engine(uri: &str) -> MongoEngine {
    let base = MongoEngine::new(
        uri,
        "us-east-1",
        None,
        mongodb::options::ReadConcern::snapshot(),
    )
    .await
    .expect("engine");
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let engine = MongoEngine {
        catalog_db: base.client.database(&format!("ttl{}_cat", &tag[..12])),
        data_db: base.client.database(&format!("ttl{}_data", &tag[..12])),
        ..base
    };
    engine
        .catalog_db
        .collection::<Document>("settings")
        .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
        .await
        .expect("settings");
    engine
}

async fn create_table(engine: &MongoEngine) -> TableKeyInfo {
    engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: TABLE.to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_owned(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
        )
        .await
        .expect("create the table");
    let key_info = engine
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    // No GSI, so an unconditional UpdateItem takes the native pipeline.
    engine.gsi_cache_set(&key_info.table_id, false);
    key_info
}

fn key(pk: &str) -> Item {
    Item::from([("pk".to_owned(), AttributeValue::S(pk.to_owned()))])
}

/// Store the item `pk` with the TTL attribute `attribute` holding the number
/// text `n` exactly as given, the way the native pipeline leaves it.
async fn store_raw(
    engine: &MongoEngine,
    key_info: &TableKeyInfo,
    pk: &str,
    attribute: &str,
    n: &str,
) {
    let mut item = key(pk);
    item.insert(attribute.to_owned(), AttributeValue::N("0".to_owned()));
    let mut document =
        item_to_document(&item, &key_info.key_schema, &key_info.attribute_definitions)
            .expect("document");
    document
        .get_document_mut("item_data")
        .expect("item_data")
        .insert(attribute, doc! { "N": n });
    document.insert("_v", 1_i64);
    engine
        .data_db
        .collection::<Document>(&data_collection_name(&key_info.table_id))
        .insert_one(document)
        .await
        .expect("insert");
}

async fn stored_n(
    engine: &MongoEngine,
    key_info: &TableKeyInfo,
    pk: &str,
    attribute: &str,
) -> String {
    let filter = pk_filter(
        &key(pk),
        &key_info.key_schema,
        &key_info.attribute_definitions,
    )
    .expect("filter");
    let document = engine
        .data_db
        .collection::<Document>(&data_collection_name(&key_info.table_id))
        .find_one(filter)
        .await
        .expect("read back")
        .expect("the item's document");
    document
        .get_document("item_data")
        .and_then(|d| d.get_document(attribute))
        .and_then(|v| v.get_str("N"))
        .expect("stored N text")
        .to_owned()
}

async fn expired(engine: &MongoEngine, attribute: &str, limit: usize) -> BTreeSet<String> {
    engine
        .find_expired_items_indexed(ACCOUNT, TABLE, attribute, limit)
        .await
        .expect("find expired items")
        .iter()
        .map(|item| match item.get("pk") {
            Some(AttributeValue::S(pk)) => pk.clone(),
            other => panic!("item without a string pk: {other:?}"),
        })
        .collect()
}

/// A TTL number stored with a `.0` fraction under an ordinary attribute
/// name is an expiry candidate. A number with a nonzero fraction stays out
/// of the candidates, as before, and a future `.0` number is not expired.
#[tokio::test]
async fn a_ttl_number_stored_with_a_zero_fraction_is_expired() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    let future = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs()
        + 86_400;

    // The issue's write: PutItem 1699999999.5, then ADD 0.5 on the native
    // pipeline, which stores the Decimal128 text of the sum.
    let mut item = key("add");
    item.insert(
        "ttl".to_owned(),
        AttributeValue::N("1699999999.5".to_owned()),
    );
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("put");
    let maps = ExpressionMaps::new(
        HashMap::new(),
        HashMap::from([(":h".to_owned(), AttributeValue::N("0.5".to_owned()))]),
    );
    let add = [UpdateAction::Add {
        path: vec![PathElement::Attribute("ttl".to_owned())],
        value: Expr::Placeholder(":h".to_owned()),
    }];
    engine
        .update_item(
            &key_info,
            &key("add"),
            &add,
            false,
            false,
            None,
            &maps,
            None,
        )
        .await
        .expect("add");
    assert_eq!(
        stored_n(&engine, &key_info, "add", "ttl").await,
        "1700000000.0",
        "the native pipeline's stored text, which the sweep must read"
    );

    for (pk, n) in [
        ("ttl-dot0", "1700000000.0".to_owned()),
        ("ttl-int", "1700000000".to_owned()),
        ("ttl-frac", "1700000000.5".to_owned()),
        ("ttl-future", format!("{future}.0")),
    ] {
        store_raw(&engine, &key_info, pk, "ttl", &n).await;
    }
    let want: BTreeSet<String> = ["add", "ttl-dot0", "ttl-int"].map(str::to_owned).into();
    assert_eq!(expired(&engine, "ttl", 100).await, want, "ordinary name");

    // The dotted name's candidates come in `_id` order, and its query
    // refuses any text with a fraction. Numbers with a fraction beyond the
    // 34 digits a Decimal128 holds, ahead of an expired item, are not
    // candidates and do not hide it.
    for pk in ["a-1", "a-2", "a-3"] {
        let n = "1700000000.0000000000000000000000000001";
        store_raw(&engine, &key_info, pk, "t.tl", n).await;
    }
    store_raw(&engine, &key_info, "a-4", "t.tl", "1700000000.5").await;
    store_raw(&engine, &key_info, "t.tl-int", "t.tl", "1700000000").await;
    let want: BTreeSet<String> = ["t.tl-int".to_owned()].into();
    assert_eq!(expired(&engine, "t.tl", 1).await, want, "dotted name");

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// The stored text the native `ADD` pipeline writes for an integer sum
/// reads as that integer; a nonzero fraction and a value past `i64` do not.
#[test]
fn a_stored_ttl_epoch_is_read_after_normalizing() {
    assert_eq!(stored_ttl_epoch("1700000000.0"), Some(1_700_000_000));
    assert_eq!(stored_ttl_epoch("1700000000.000"), Some(1_700_000_000));
    assert_eq!(stored_ttl_epoch("1700000000"), Some(1_700_000_000));
    assert_eq!(stored_ttl_epoch("1700000000.5"), None);
    assert_eq!(stored_ttl_epoch("99999999999999999999"), None);
    assert_eq!(stored_ttl_epoch("not a number"), None);
}

/// Store 250 items whose TTL text `n` sorts ahead of `expired_n` and is not
/// an expiry time the sweep takes, then the item `expired` at `expired_n`,
/// under the ordinary name `ttl` and under the dotted name `t.tl`. The sweep
/// of each name finds the expired item at a limit of 100. The dotted half
/// guards against a regression: the dotted query already refused these
/// shapes before this sweep read past them.
async fn expired_item_is_found_behind(n: &str, expired_n: &str) {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    for i in 0..250 {
        store_raw(&engine, &key_info, &format!("ahead-{i:03}"), "ttl", n).await;
        store_raw(&engine, &key_info, &format!("d-ahead-{i:03}"), "t.tl", n).await;
    }
    store_raw(&engine, &key_info, "expired", "ttl", expired_n).await;
    store_raw(&engine, &key_info, "d-expired", "t.tl", expired_n).await;

    let want: BTreeSet<String> = ["expired".to_owned()].into();
    assert_eq!(
        expired(&engine, "ttl", 100).await,
        want,
        "ordinary name, {n}"
    );
    let want: BTreeSet<String> = ["d-expired".to_owned()].into();
    assert_eq!(
        expired(&engine, "t.tl", 100).await,
        want,
        "dotted name, {n}"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// The issue's table: a fraction more than five years past sorts ahead of
/// `1700000000` as text and is not an integer epoch.
#[tokio::test]
async fn an_expired_item_behind_250_fractional_values_is_found() {
    expired_item_is_found_behind("1000000000.5", "1700000000").await;
}

/// An 11-digit future epoch that starts with `10` sorts ahead of a current
/// epoch as text.
#[tokio::test]
async fn an_expired_item_behind_250_future_11_digit_values_is_found() {
    expired_item_is_found_behind("10000000000", "1700000000").await;
}

/// A negative number sorts ahead of every positive one as text.
#[tokio::test]
async fn an_expired_item_behind_250_negative_values_is_found() {
    expired_item_is_found_behind("-1700000000", "1700000000").await;
}

/// A fraction past the 34 digits a `Decimal128` holds converts to an
/// integral value in range, so the MongoDB filter keeps it and the re-check
/// refuses it. The sweep reads past it to the expired item.
#[tokio::test]
async fn an_expired_item_behind_250_values_past_34_digits_is_found() {
    expired_item_is_found_behind("1700000000.0000000000000000000000000001", "1700000001").await;
}

/// The MongoDB filter itself, not the Rust re-check, refuses a value below
/// 1, past now, or with a fraction, and keeps an integral value in range: for
/// the ordinary name the `.0` text as well, and for the dotted name, whose
/// conversion to `long` refuses any fraction, the integer only.
#[tokio::test]
async fn the_candidate_filter_refuses_each_shape_in_mongodb() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    let shapes = [
        ("frac", "1000000000.5"),
        ("future11", "10000000000"),
        ("negative", "-1700000000"),
        ("zero", "0"),
        ("int", "1700000000"),
        ("dot0", "1700000000.0"),
    ];
    for (pk, n) in shapes {
        store_raw(&engine, &key_info, pk, "ttl", n).await;
        store_raw(&engine, &key_info, &format!("d-{pk}"), "t.tl", n).await;
    }
    let coll = engine
        .data_db
        .collection::<Document>(&data_collection_name(&key_info.table_id));
    for (attribute, want) in [("ttl", &["int", "dot0"][..]), ("t.tl", &["d-int"][..])] {
        let (filter, _) = super::ttl_candidate_query(attribute, 1_800_000_000);
        let docs: Vec<Document> = coll
            .find(filter)
            .await
            .expect("find")
            .try_collect()
            .await
            .expect("collect");
        let got: BTreeSet<String> = docs.iter().map(pk_of).collect();
        let want: BTreeSet<String> = want.iter().map(|pk| (*pk).to_owned()).collect();
        assert_eq!(
            got, want,
            "candidates the MongoDB filter returns, {attribute}"
        );
    }
    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

fn pk_of(document: &Document) -> String {
    document
        .get_document("item_data")
        .and_then(|i| i.get_document("pk"))
        .and_then(|p| p.get_str("S"))
        .expect("pk")
        .to_owned()
}

/// A TTL worker sweeps when it starts. The server starts a new set of
/// workers each time it registers again, and a worker that slept
/// `SCAN_INTERVAL` (60 s) first left an expired item for that long (#2612).
#[tokio::test]
async fn a_new_ttl_worker_deletes_an_expired_item_at_once() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = std::sync::Arc::new(engine(&uri).await);
    let key_info = create_table(&engine).await;
    engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("enable TTL");
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    store_raw(&engine, &key_info, "expired", "ttl", "1700000000").await;
    assert_eq!(
        expired(&engine, "ttl", 10).await.len(),
        1,
        "the item before the sweep"
    );

    let shutdown = extenddb_storage::CancellationToken::new();
    let worker = tokio::spawn(crate::ttl_worker::ttl_cleanup_worker(
        engine.clone(),
        std::sync::Arc::new(extenddb_core::metrics::MetricsCollector::new()),
        shutdown.clone(),
    ));
    // Well under the 60 s interval, so only a sweep at the start passes.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while !expired(&engine, "ttl", 10).await.is_empty() {
        assert!(
            std::time::Instant::now() < deadline,
            "the expired item is still there 20 s after the worker started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    shutdown.cancel();
    worker.await.expect("the worker ends at shutdown");

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

#[path = "metadata_engine_ttl_window_tests.rs"]
mod window_tests;

#[path = "metadata_engine_ttl_extjson_tests.rs"]
mod extjson_tests;
