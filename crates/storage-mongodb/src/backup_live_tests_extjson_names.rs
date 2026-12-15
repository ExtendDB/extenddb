// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB test of an in-catalog backup of items whose attribute names
//! or map keys are BSON extended JSON keys, such as `$oid`.
//!
//! `items`, which `extenddb backup migrate-legacy` reads, decodes each
//! document of the backup's `$out` copy, and a document holding such a name
//! read through `bson::Document` failed (`crate::data::stored`). The test
//! reads the replica set URI from `EXTENDDB_TEST_MONGODB_URI` and is
//! `#[ignore]`d, like the tests in the parent module.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    AttributeValue, BillingMode, CreateTableInput, Item, KeyType, ScalarAttributeType,
};
use extenddb_storage::{DataEngine, JobPermit, LegacyBackupReader, TableEngine};
use futures::{FutureExt, StreamExt};

use super::{ACCOUNT, Fixture, attr, key};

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

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_legacy_items_return_items_named_with_extended_json_keys() {
    let fixture = Fixture::new().await;
    let outcome = std::panic::AssertUnwindSafe(async {
        let fx = &fixture;
        fx.engine
            .create_table(
                ACCOUNT,
                CreateTableInput {
                    table_name: "ejson".to_owned(),
                    key_schema: vec![key("pk", KeyType::Hash)],
                    attribute_definitions: vec![attr("pk", ScalarAttributeType::S)],
                    billing_mode: Some(BillingMode::PayPerRequest),
                    ..Default::default()
                },
            )
            .await
            .expect("create the table");
        let key_info = fx
            .engine
            .table_key_info(ACCOUNT, "ejson")
            .await
            .expect("key info");
        let maps = ExpressionMaps::default();
        let mut written = Vec::new();
        for name in NAMES {
            let item: Item = [
                ("pk".to_owned(), s(name)),
                (name.to_owned(), s("x")),
                (
                    "m".to_owned(),
                    AttributeValue::M([(name.to_owned(), s("y"))].into_iter().collect()),
                ),
            ]
            .into_iter()
            .collect();
            fx.engine
                .put_item(&key_info, item.clone(), false, None, &maps, None)
                .await
                .expect("put");
            written.push(item);
        }
        let arn = fx
            .engine
            .create(ACCOUNT, "ejson", "b", JobPermit::detached())
            .await
            .expect("backup")
            .backup_arn;
        let mut read: Vec<Item> = fx
            .engine
            .items(ACCOUNT, &arn)
            .await
            .expect("items")
            .items
            .map(|item| item.expect("an item"))
            .collect()
            .await;
        let pk = |i: &Item| format!("{:?}", i.get("pk"));
        read.sort_by_key(pk);
        written.sort_by_key(pk);
        assert_eq!(read, written);
    })
    .catch_unwind()
    .await;
    fixture.finish_after(outcome).await;
}
