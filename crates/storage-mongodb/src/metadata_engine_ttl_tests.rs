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

    // The dotted name's candidates come in `_id` order with a fetch of twice
    // the limit, and its query refuses any text with a fraction. Numbers
    // with a fraction beyond the 34 digits a Decimal128 holds, ahead of an
    // expired item, stay out of that fetch and do not hide it.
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
