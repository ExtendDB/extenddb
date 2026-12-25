// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Two engines on one catalog, as two ExtendDB instances are: engine B's
//! index cache says a table has no indexes, engine A adds a GSI and backfills
//! it, and B then writes. Every write B makes must leave the index as a write
//! on A would. The tests run against a live MongoDB replica set from
//! `EXTENDDB_TEST_MONGODB_URI`; without it each test reports a skip and
//! passes, unless `EXTENDDB_TEST_MONGODB_REQUIRED` is set, as in CI. Each test
//! uses its own catalog and data databases and drops them when it passes.

use std::collections::HashMap;

use bson::{Bson, Document, doc};
use extenddb_core::expression::{ExpressionMaps, parse_condition, parse_update, tokenize};
use extenddb_core::types::{
    AttributeValue, CreateTableInput, Item, TableKeyInfo, UpdateTableInput,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, TableEngine};
use futures::TryStreamExt;

use super::index_recheck::index_rows_filter;
use crate::MongoEngine;
use crate::data::{data_collection_name, document_to_item};

const ACCOUNT: &str = "123456789012";
const TABLE: &str = "t_index_recheck";

#[path = "data_engine_index_recheck_precision_tests.rs"]
mod precision;

/// The replica set URI, or `None` to skip. With
/// `EXTENDDB_TEST_MONGODB_REQUIRED` set a missing URI is a failure.
fn uri() -> Option<String> {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not; the \
         MongoDB index recheck tests must run, not skip"
    );
    uri
}

/// Two engines on the same databases, each with its own index cache.
struct Pair {
    a: MongoEngine,
    b: MongoEngine,
}

impl Pair {
    async fn new() -> Option<Self> {
        let Some(uri) = uri() else {
            eprintln!(
                "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
                 to test against."
            );
            return None;
        };
        let tag = uuid::Uuid::new_v4().simple().to_string();
        let client = mongodb::Client::with_uri_str(uri).await.expect("client");
        let cat = format!("x{}_cat", &tag[..12]);
        let data = format!("x{}_data", &tag[..12]);
        let a = MongoEngine::for_test(&client, client.database(&cat), client.database(&data));
        let b = MongoEngine::for_test(&client, client.database(&cat), client.database(&data));
        a.catalog_db
            .collection::<Document>("settings")
            .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
            .await
            .expect("settings");
        Some(Self { a, b })
    }

    /// Put B's cache back to "no indexes" for the table.
    fn stale(&self, key_info: &TableKeyInfo) {
        self.b.gsi_cache_set(&key_info.table_id, false);
    }

    async fn finish(self) {
        self.a.catalog_db.drop().await.expect("drop the catalog");
        self.a.data_db.drop().await.expect("drop the data");
    }

    /// Create the table through A, with a string hash key `pk`.
    async fn create_table(&self) -> TableKeyInfo {
        self.create_table_with(serde_json::json!({
            "TableName": TABLE,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .await
    }

    /// Create a table through A from a CreateTable request body.
    async fn create_table_with(&self, input: serde_json::Value) -> TableKeyInfo {
        let input: CreateTableInput = serde_json::from_value(input).expect("create input");
        self.a.create_table(ACCOUNT, input).await.expect("create");
        self.a
            .table_key_info(ACCOUNT, TABLE)
            .await
            .expect("key info")
    }

    /// Add the GSI `gk-index` on `gk` through A and backfill it to ACTIVE,
    /// as A's backfill worker does.
    async fn add_index_on_a(&self) -> String {
        self.add_index_with(serde_json::json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gk-index",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .await
    }

    /// Add a GSI through A from an UpdateTable request body and backfill it
    /// to ACTIVE; returns its index id.
    async fn add_index_with(&self, input: serde_json::Value) -> String {
        let input: UpdateTableInput = serde_json::from_value(input).expect("update input");
        self.a.update_table(ACCOUNT, input).await.expect("update");
        let job = self
            .indexes()
            .find_one(doc! { "index_status": "CREATING" })
            .await
            .expect("read the job")
            .expect("the index row is CREATING");
        crate::ttl_worker::run_gsi_backfill_job(&self.a, &job)
            .await
            .expect("backfill");
        let index_id = job.get_str("index_id").expect("index_id").to_owned();
        let row = self.row(&index_id).await;
        assert_eq!(row.get_str("index_status"), Ok("ACTIVE"), "{row:?}");
        index_id
    }

    fn indexes(&self) -> mongodb::Collection<Document> {
        self.a.catalog_db.collection::<Document>("indexes")
    }

    async fn row(&self, index_id: &str) -> Document {
        self.indexes()
            .find_one(doc! { "index_id": index_id })
            .await
            .expect("read the row")
            .expect("the row")
    }

    /// The stored index entries, as documents.
    async fn raw_entries(&self, index_id: &str) -> Vec<Document> {
        self.a
            .data_db
            .collection::<Document>(&data_collection_name(index_id))
            .find(doc! {})
            .await
            .expect("read the index")
            .try_collect()
            .await
            .expect("entries")
    }

    /// The base items of the table, by `pk` (and `sk` when present).
    async fn base_items(&self, key_info: &TableKeyInfo) -> Vec<Item> {
        let docs: Vec<Document> = self
            .a
            .data_db
            .collection::<Document>(&data_collection_name(&key_info.table_id))
            .find(doc! {})
            .await
            .expect("read the table")
            .try_collect()
            .await
            .expect("items");
        docs.iter()
            .map(|d| document_to_item(d).expect("item"))
            .collect()
    }

    /// The index entries as (pk, gk) pairs, sorted.
    async fn entries(&self, index_id: &str) -> Vec<(String, String)> {
        let mut cursor = self
            .a
            .data_db
            .collection::<Document>(&data_collection_name(index_id))
            .find(doc! {})
            .await
            .expect("read the index");
        let mut out = Vec::new();
        while cursor.advance().await.expect("cursor") {
            let doc: Document = cursor.deserialize_current().expect("entry");
            let item = document_to_item(&doc).expect("entry item");
            out.push((text(&item, "pk"), text(&item, "gk")));
        }
        out.sort();
        out
    }
}

fn text(item: &Item, name: &str) -> String {
    match item.get(name) {
        Some(AttributeValue::S(s)) => s.clone(),
        other => format!("{other:?}"),
    }
}

fn item(pk: &str, gk: Option<&str>) -> Item {
    let mut it = Item::new();
    it.insert("pk".to_owned(), AttributeValue::S(pk.to_owned()));
    if let Some(gk) = gk {
        it.insert("gk".to_owned(), AttributeValue::S(gk.to_owned()));
    }
    it
}

fn maps(gk: &str) -> ExpressionMaps {
    let mut values = HashMap::new();
    // The tokenizer names a placeholder without its colon.
    values.insert("g".to_owned(), AttributeValue::S(gk.to_owned()));
    ExpressionMaps::new(HashMap::new(), values)
}

fn condition(text: &str) -> extenddb_core::expression::Expr {
    parse_condition(&tokenize(text).expect("tokens")).expect("condition")
}

/// Every write engine B makes through a cache that still says "no indexes",
/// after engine A added a GSI and backfilled it, leaves the index as A would:
/// an unconditional and a conditional put, a native update that creates an
/// item and one that moves an item to another index key, a conditional
/// update that creates an item and one that moves an item, a native update
/// that removes the index key, and an unconditional and a conditional
/// delete.
#[tokio::test]
async fn writes_through_a_stale_no_index_cache_maintain_a_new_index() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    for pk in [
        "pre",
        "moved",
        "moved-cond",
        "deleted",
        "deleted-cond",
        "removed",
    ] {
        pair.a
            .put_item(&ki, item(pk, Some("g1")), false, None, &none, None)
            .await
            .expect("seed through A");
    }
    // The first write reads the catalog and caches "no indexes"; the second
    // takes the cached path.
    for pk in ["warm1", "warm2"] {
        pair.b
            .put_item(&ki, item(pk, None), false, None, &none, None)
            .await
            .expect("warm B");
    }
    assert_eq!(
        pair.b.gsi_cache_get_fresh(&ki.table_id),
        Some(false),
        "precondition: B caches no indexes"
    );

    let index_id = pair.add_index_on_a().await;
    // Each write below starts from B's cache saying "no indexes", as every
    // write B accepts before its first recheck does: the first recheck marks
    // the table as indexed, so without the reset only the first write would
    // take a sessionless path.
    let set_g1 = parse_update(&tokenize("SET gk = :g").expect("tokens")).expect("update");
    let not_exists = condition("attribute_not_exists(pk)");
    let exists = condition("attribute_exists(pk)");

    pair.stale(&ki);
    pair.b
        .put_item(&ki, item("put", Some("g1")), false, None, &none, None)
        .await
        .expect("put");
    pair.stale(&ki);
    pair.b
        .put_item(
            &ki,
            item("put-cond", Some("g1")),
            false,
            Some(&not_exists),
            &none,
            None,
        )
        .await
        .expect("conditional put");
    pair.stale(&ki);
    pair.b
        .update_item(
            &ki,
            &item("upd-new", None),
            &set_g1,
            false,
            false,
            None,
            &maps("g1"),
            None,
        )
        .await
        .expect("native update creating an item");
    pair.stale(&ki);
    pair.b
        .update_item(
            &ki,
            &item("moved", None),
            &set_g1,
            false,
            false,
            None,
            &maps("g2"),
            None,
        )
        .await
        .expect("native update moving an item");
    pair.stale(&ki);
    pair.b
        .update_item(
            &ki,
            &item("upd-cond", None),
            &set_g1,
            false,
            false,
            Some(&not_exists),
            &maps("g1"),
            None,
        )
        .await
        .expect("conditional update creating an item");
    pair.stale(&ki);
    pair.b
        .update_item(
            &ki,
            &item("moved-cond", None),
            &set_g1,
            false,
            false,
            Some(&exists),
            &maps("g2"),
            None,
        )
        .await
        .expect("conditional update moving an item");
    pair.stale(&ki);
    let remove = parse_update(&tokenize("REMOVE gk").expect("tokens")).expect("update");
    pair.b
        .update_item(
            &ki,
            &item("removed", None),
            &remove,
            false,
            false,
            None,
            &none,
            None,
        )
        .await
        .expect("native update removing the index key");
    pair.stale(&ki);
    pair.b
        .delete_item(&ki, &item("deleted", None), false, None, &none, None)
        .await
        .expect("delete");
    pair.stale(&ki);
    pair.b
        .delete_item(
            &ki,
            &item("deleted-cond", None),
            false,
            Some(&exists),
            &none,
            None,
        )
        .await
        .expect("conditional delete");

    let want: Vec<(String, String)> = [
        ("moved", "g2"),
        ("moved-cond", "g2"),
        ("pre", "g1"),
        ("put", "g1"),
        ("put-cond", "g1"),
        ("upd-cond", "g1"),
        ("upd-new", "g1"),
    ]
    .iter()
    .map(|(p, g)| ((*p).to_owned(), (*g).to_owned()))
    .collect();
    assert_eq!(
        pair.entries(&index_id).await,
        want,
        "index entries after B's writes"
    );
    assert_eq!(
        pair.b.gsi_cache_get_fresh(&ki.table_id),
        Some(true),
        "B learned that the table has an index"
    );
    pair.finish().await;
}

/// The index rows filter selects exactly one table's rows, and not those of a
/// table whose id it prefixes or that prefixes it.
#[tokio::test]
async fn the_index_rows_filter_selects_one_tables_rows() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let indexes = pair.a.catalog_db.collection::<Document>("indexes");
    for (table_id, index_name) in [
        ("abc", "i1"),
        ("abc", "i2"),
        ("abc", ""),
        ("abcd", "i1"),
        ("ab", "zz"),
        ("abd", "a"),
    ] {
        indexes
            .insert_one(doc! { "_id": { "table_id": table_id, "index_name": index_name } })
            .await
            .expect("insert");
    }
    let mut cursor = indexes.find(index_rows_filter("abc")).await.expect("find");
    let mut names = Vec::new();
    while cursor.advance().await.expect("cursor") {
        let row: Document = cursor.deserialize_current().expect("row");
        let id = row.get_document("_id").expect("_id");
        assert_eq!(id.get("table_id"), Some(&Bson::String("abc".to_owned())));
        names.push(id.get_str("index_name").expect("name").to_owned());
    }
    names.sort();
    assert_eq!(names, ["", "i1", "i2"]);
    pair.finish().await;
}

/// On a table with a sort key, a native update through B's stale cache that
/// moves one item to another index key leaves the entries of the other items
/// under the same hash key.
#[tokio::test]
async fn a_move_on_a_table_with_a_sort_key_keeps_the_other_items_entries() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair
        .create_table_with(serde_json::json!({
            "TableName": TABLE,
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .await;
    let none = ExpressionMaps::default();
    let ck = |sk: &str, gk: Option<&str>| {
        let mut it = item("p", gk);
        it.insert("sk".to_owned(), AttributeValue::S(sk.to_owned()));
        it
    };
    for sk in ["s1", "s2"] {
        pair.a
            .put_item(&ki, ck(sk, Some("g1")), false, None, &none, None)
            .await
            .expect("seed");
    }
    pair.b
        .put_item(&ki, ck("warm", None), false, None, &none, None)
        .await
        .expect("warm");
    let index_id = pair.add_index_on_a().await;
    pair.stale(&ki);
    let set = parse_update(&tokenize("SET gk = :g").expect("tokens")).expect("update");
    pair.b
        .update_item(
            &ki,
            &ck("s1", None),
            &set,
            false,
            false,
            None,
            &maps("g2"),
            None,
        )
        .await
        .expect("move");
    let mut got: Vec<(String, String)> = pair
        .raw_entries(&index_id)
        .await
        .iter()
        .map(|d| {
            let it = document_to_item(d).expect("item");
            (text(&it, "sk"), text(&it, "gk"))
        })
        .collect();
    got.sort();
    assert_eq!(
        got,
        [("s1", "g2"), ("s2", "g1")].map(|(a, b)| (a.to_owned(), b.to_owned())),
        "entries after moving s1"
    );
    pair.finish().await;
}

/// A GSI with a sort key, added by A, while B's table key info and index
/// cache both predate it. Every write B makes, through a sessionless path
/// and through the transaction path, writes entries typed from the index row:
/// each carries its sort key, so a sort-key query finds it, and a later write
/// of the item replaces it rather than leaving it behind. `row_types` false
/// removes the types from the index row, as a row from an earlier release
/// lacks them, so the entries are typed from the table row instead.
async fn sort_key_gsi_through_stale_key_info(row_types: bool) {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let stale_ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    let gs = |pk: &str, gk: &str, n: &str| {
        let mut it = item(pk, Some(gk));
        it.insert("gs".to_owned(), AttributeValue::N(n.to_owned()));
        it
    };
    for pk in ["warm1", "warm2"] {
        pair.b
            .put_item(&stale_ki, item(pk, None), false, None, &none, None)
            .await
            .expect("warm B");
    }
    let index_id = pair
        .add_index_with(serde_json::json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "gk", "AttributeType": "S"},
                {"AttributeName": "gs", "AttributeType": "N"}
            ],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "gs-index",
                "KeySchema": [
                    {"AttributeName": "gk", "KeyType": "HASH"},
                    {"AttributeName": "gs", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .await;
    if row_types {
        // UpdateTable wrote the key types into the row.
        let stored: Vec<extenddb_core::types::AttributeDefinition> = bson::from_bson(
            pair.row(&index_id)
                .await
                .get("key_attribute_definitions")
                .cloned()
                .expect("the row carries key_attribute_definitions"),
        )
        .expect("key types");
        let mut stored: Vec<(String, String)> = stored
            .iter()
            .map(|d| (d.attribute_name.clone(), format!("{:?}", d.attribute_type)))
            .collect();
        stored.sort();
        assert_eq!(
            stored,
            [("gk", "S"), ("gs", "N")]
                .map(|(a, b)| (a.to_owned(), b.to_owned()))
                .to_vec()
        );
    } else {
        pair.indexes()
            .update_one(
                doc! { "index_id": &index_id },
                doc! { "$unset": { "key_attribute_definitions": "" } },
            )
            .await
            .expect("unset the row types");
    }
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("fresh key info");
    for (pk, n) in [("a1", "1"), ("a3", "3")] {
        pair.a
            .put_item(&fresh_ki, gs(pk, "g", n), false, None, &none, None)
            .await
            .expect("seed through A");
    }
    let not_exists = condition("attribute_not_exists(pk)");
    let set_gs = parse_update(&tokenize("SET gk = :g, gs = :n").expect("tokens")).expect("update");
    let maps_gs = |n: &str| {
        let mut values = HashMap::new();
        values.insert("g".to_owned(), AttributeValue::S("g".to_owned()));
        values.insert("n".to_owned(), AttributeValue::N(n.to_owned()));
        ExpressionMaps::new(HashMap::new(), values)
    };

    // Through the sessionless paths, each from a "no indexes" cache.
    pair.stale(&stale_ki);
    pair.b
        .put_item(&stale_ki, gs("b", "g", "2"), false, None, &none, None)
        .await
        .expect("put");
    pair.stale(&stale_ki);
    pair.b
        .update_item(
            &stale_ki,
            &item("c", None),
            &set_gs,
            false,
            false,
            None,
            &maps_gs("4"),
            None,
        )
        .await
        .expect("native update");
    pair.stale(&stale_ki);
    pair.b
        .put_item(
            &stale_ki,
            gs("d", "g", "5"),
            false,
            Some(&not_exists),
            &none,
            None,
        )
        .await
        .expect("conditional put");
    // The sessionless writes left entries that carry their sort key.
    let sk_n_of = |entries: &[Document]| -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = entries
            .iter()
            .filter_map(|e| {
                let it = document_to_item(e).expect("item");
                e.get("sk_n").map(|n| (text(&it, "pk"), n.to_string()))
            })
            .collect();
        out.sort();
        out
    };
    assert_eq!(
        sk_n_of(&pair.raw_entries(&index_id).await),
        [("a1", "1"), ("a3", "3"), ("b", "2"), ("c", "4"), ("d", "5")]
            .map(|(a, b)| (a.to_owned(), b.to_owned()))
            .to_vec(),
        "entries with their sort key after the sessionless writes"
    );
    // Through the transaction path: B's cache now says the table has an
    // index, but its key info still predates it.
    assert_eq!(pair.b.gsi_cache_get_fresh(&stale_ki.table_id), Some(true));
    pair.b
        .put_item(&stale_ki, gs("e", "g", "6"), false, None, &none, None)
        .await
        .expect("put on the transaction path");
    pair.b
        .put_item(&stale_ki, gs("a1", "g", "7"), false, None, &none, None)
        .await
        .expect("move a1 on the transaction path");
    pair.b
        .delete_item(&stale_ki, &item("a3", None), false, None, &none, None)
        .await
        .expect("delete a3 on the transaction path");
    // Rewrites of B's own window writes through A replace their entries.
    pair.a
        .put_item(&fresh_ki, gs("b", "g", "8"), false, None, &none, None)
        .await
        .expect("move b through A");
    pair.a
        .delete_item(&fresh_ki, &item("c", None), false, None, &none, None)
        .await
        .expect("delete c through A");

    let entries = pair.raw_entries(&index_id).await;
    let mut got: Vec<(String, String)> = Vec::new();
    for entry in &entries {
        let it = document_to_item(entry).expect("item");
        let Some(AttributeValue::N(n)) = it.get("gs") else {
            panic!("entry without gs: {entry:?}");
        };
        assert_eq!(
            entry.get("sk_n").map(ToString::to_string),
            Some(n.clone()),
            "the entry carries its sort key: {entry:?}"
        );
        got.push((text(&it, "pk"), n.clone()));
    }
    got.sort();
    let want: Vec<(String, String)> = [("a1", "7"), ("b", "8"), ("d", "5"), ("e", "6")]
        .map(|(a, b)| (a.to_owned(), b.to_owned()))
        .to_vec();
    assert_eq!(got, want, "entries of gs-index");
    pair.finish().await;
}

#[tokio::test]
async fn a_sort_key_gsi_is_typed_from_its_index_row() {
    sort_key_gsi_through_stale_key_info(true).await;
}

#[tokio::test]
async fn a_sort_key_gsi_without_row_types_is_typed_from_the_table_row() {
    sort_key_gsi_through_stale_key_info(false).await;
}

/// Index keys of the wrong type, or empty, written by B while its cache and
/// key info predate the index: every such write is accepted and the item is
/// left out of the index, as DynamoDB does in the first moments after
/// UpdateTable adds the index; none fails, and none is indexed under the
/// wrong type. Once B's cache knows of the index, B refuses such a write as A
/// does. Such items can be deleted.
#[tokio::test]
async fn wrong_typed_index_keys_in_the_window_are_stored_and_not_indexed() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    let with = |pk: &str, gk: AttributeValue| {
        let mut it = item(pk, None);
        it.insert("gk".to_owned(), gk);
        it
    };
    for pk in ["warm1", "warm2"] {
        pair.b
            .put_item(&ki, item(pk, None), false, None, &none, None)
            .await
            .expect("warm B");
    }
    pair.a
        .put_item(&ki, item("ok", Some("g1")), false, None, &none, None)
        .await
        .expect("seed");
    let index_id = pair.add_index_on_a().await;
    let not_exists = condition("attribute_not_exists(pk)");
    let set_n = parse_update(&tokenize("SET gk = :g").expect("tokens")).expect("update");
    let mut values = HashMap::new();
    values.insert("g".to_owned(), AttributeValue::N("5".to_owned()));
    let maps_n = ExpressionMaps::new(HashMap::new(), values);

    let writes: Vec<(&str, Item, bool)> = vec![
        ("n", with("n", AttributeValue::N("5".to_owned())), false),
        ("bool", with("bool", AttributeValue::Bool(true)), false),
        (
            "empty",
            with("empty", AttributeValue::S(String::new())),
            false,
        ),
        (
            "n-cond",
            with("n-cond", AttributeValue::N("5".to_owned())),
            true,
        ),
        (
            "bool-cond",
            with("bool-cond", AttributeValue::Bool(true)),
            true,
        ),
        (
            "empty-cond",
            with("empty-cond", AttributeValue::S(String::new())),
            true,
        ),
    ];
    for (name, it, conditional) in writes {
        pair.stale(&ki);
        let cond = conditional.then_some(&not_exists);
        pair.b
            .put_item(&ki, it, false, cond, &none, None)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e:?}"));
    }
    pair.stale(&ki);
    pair.b
        .update_item(
            &ki,
            &item("upd-n", None),
            &set_n,
            false,
            false,
            None,
            &maps_n,
            None,
        )
        .await
        .expect("native update to a number");

    let mut stored: Vec<String> = pair
        .base_items(&ki)
        .await
        .iter()
        .map(|it| text(it, "pk"))
        .collect();
    stored.sort();
    assert_eq!(
        stored,
        [
            "bool",
            "bool-cond",
            "empty",
            "empty-cond",
            "n",
            "n-cond",
            "ok",
            "upd-n",
            "warm1",
            "warm2"
        ],
        "every window write is stored"
    );
    assert_eq!(
        pair.entries(&index_id).await,
        vec![("ok".to_owned(), "g1".to_owned())],
        "no wrong-typed or empty key is indexed"
    );

    // B's cache now knows of the index: B refuses as A does.
    assert_eq!(pair.b.gsi_cache_get_fresh(&ki.table_id), Some(true));
    for (who, engine) in [("A", &pair.a), ("B", &pair.b)] {
        let refused = engine
            .put_item(
                &ki,
                with("late", AttributeValue::N("5".to_owned())),
                false,
                None,
                &none,
                None,
            )
            .await;
        assert!(
            matches!(&refused, Err(StorageError::Validation(m)) if m.contains("Type mismatch for Index Key gk")),
            "{who}: {refused:?}"
        );
    }

    // The window items can be deleted, through either engine.
    for (engine, pk) in [(&pair.b, "bool"), (&pair.a, "bool-cond"), (&pair.a, "n")] {
        engine
            .delete_item(&ki, &item(pk, None), false, None, &none, None)
            .await
            .unwrap_or_else(|e| panic!("delete {pk}: {e:?}"));
    }
    pair.finish().await;
}

/// A write of the item that commits while the repair transaction is between
/// its read of the item and its commit conflicts with the repair, which then
/// runs again from the item as it is: B's put leaves no entry when A deletes
/// the item in that interval.
#[tokio::test]
async fn a_delete_during_the_repair_leaves_no_entry() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    for pk in ["warm1", "warm2"] {
        pair.b
            .put_item(&ki, item(pk, None), false, None, &none, None)
            .await
            .expect("warm B");
    }
    let index_id = pair.add_index_on_a().await;
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    let hold = std::sync::Arc::new(super::index_recheck::RepairHold::default());
    super::index_recheck::REPAIR_HOLDS.insert(ki.table_id.clone(), hold.clone());
    pair.stale(&ki);
    let b = pair.b.clone();
    let b_ki = ki.clone();
    let put = tokio::spawn(async move {
        b.put_item(
            &b_ki,
            item("raced", Some("g1")),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("the repair reached its pause");
    pair.a
        .delete_item(&fresh_ki, &item("raced", None), false, None, &none, None)
        .await
        .expect("delete through A");
    hold.release.notify_one();
    put.await.expect("join").expect("put through B");
    assert_eq!(
        pair.entries(&index_id).await,
        Vec::<(String, String)>::new(),
        "no entry for the deleted item"
    );
    pair.finish().await;
}

/// The reconcile pass repairs what a write leaves when its process stops
/// before its check: an item stored with no entry, an entry of an item that
/// is gone, an entry under an item's old key, and an entry whose projected
/// attributes are out of date. It indexes no empty or wrong-typed key,
/// leaves a base document that does not decode alone, runs only once the
/// index is ACTIVE and [`super::index_reconcile::RECONCILE_DELAY`] (the
/// cache TTL and a 30 second margin) has passed, and clears the mark and
/// its claim.
#[tokio::test]
async fn the_reconcile_pass_repairs_writes_whose_check_never_ran() {
    use super::index_reconcile::{RECONCILE_DELAY, RECONCILE_MARGIN, reconcile_is_due};
    use std::time::{Duration, Instant};

    assert_eq!(RECONCILE_MARGIN, Duration::from_secs(30));
    assert_eq!(RECONCILE_DELAY, crate::GSI_CACHE_TTL + RECONCILE_MARGIN);
    assert_eq!(RECONCILE_DELAY, Duration::from_secs(90));

    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    for (pk, gk) in [("kept", "g1"), ("moved", "g1"), ("attr", "g1")] {
        pair.a
            .put_item(&ki, item(pk, Some(gk)), false, None, &none, None)
            .await
            .expect("seed");
    }
    let index_id = pair.add_index_on_a().await;
    let row = pair.row(&index_id).await;
    assert_eq!(row.get_bool("reconcile_pending"), Ok(true), "{row:?}");
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");

    // What sessionless writes leave when their process stops after the
    // write and before its check: a put stores `crashed` with no entry, a
    // delete removes `ghost` but not its entry, an update moves `moved` to
    // g2 but leaves its g1 entry, an update sets `v` on `attr` but leaves its
    // entry without it, and puts store `empty` and `numbered` with index
    // keys that cannot be indexed. `broken` has an entry and a base document
    // that does not decode.
    let base = pair
        .a
        .data_db
        .collection::<Document>(&data_collection_name(&ki.table_id));
    let index = pair
        .a
        .data_db
        .collection::<Document>(&data_collection_name(&index_id));
    let doc_of = |it: &Item| {
        crate::data::item_to_document(it, &fresh_ki.key_schema, &fresh_ki.attribute_definitions)
            .expect("document")
    };
    let with_gk = |pk: &str, gk: AttributeValue| {
        let mut it = item(pk, None);
        it.insert("gk".to_owned(), gk);
        it
    };
    base.insert_one(doc_of(&item("crashed", Some("g1"))))
        .await
        .expect("crashed put");
    base.insert_one(doc_of(&with_gk("empty", AttributeValue::S(String::new()))))
        .await
        .expect("empty put");
    base.insert_one(doc_of(&with_gk(
        "numbered",
        AttributeValue::N("5".to_owned()),
    )))
    .await
    .expect("numbered put");
    let entry_of = |it: &Item| {
        crate::data::index_document(
            it,
            &[extenddb_core::types::KeySchemaElement {
                attribute_name: "gk".to_owned(),
                key_type: extenddb_core::types::KeyType::Hash,
            }],
            &fresh_ki.key_schema,
            &fresh_ki.attribute_definitions,
        )
        .expect("entry")
    };
    index
        .insert_one(entry_of(&item("ghost", Some("g1"))))
        .await
        .expect("ghost entry");
    base.replace_one(doc! { "_id": "moved" }, doc_of(&item("moved", Some("g2"))))
        .await
        .expect("crashed move");
    let mut attr = item("attr", Some("g1"));
    attr.insert("v".to_owned(), AttributeValue::S("new".to_owned()));
    base.replace_one(doc! { "_id": "attr" }, doc_of(&attr))
        .await
        .expect("crashed SET v");
    base.insert_one(doc_of(&item("broken", Some("g1"))))
        .await
        .expect("broken put");
    base.update_one(
        doc! { "_id": "broken" },
        doc! { "$unset": { "item_data": "" } },
    )
    .await
    .expect("break the document");
    index
        .insert_one(entry_of(&item("broken", Some("g1"))))
        .await
        .expect("broken entry");
    let v_of_attr = |entries: Vec<Document>| -> Option<String> {
        entries.iter().find_map(|e| {
            let it = document_to_item(e).expect("entry item");
            (text(&it, "pk") == "attr").then(|| text(&it, "v"))
        })
    };
    let before = [
        ("attr", "g1"),
        ("broken", "g1"),
        ("ghost", "g1"),
        ("kept", "g1"),
        ("moved", "g1"),
    ]
    .map(|(a, b)| (a.to_owned(), b.to_owned()))
    .to_vec();
    assert_eq!(pair.entries(&index_id).await, before);

    // Not yet due: a worker that has just seen the row leaves it, and so
    // does one that saw it one second less than the delay ago.
    let mut first_seen = HashMap::new();
    let mut tasks = tokio::task::JoinSet::new();
    super::index_reconcile::run_due_reconciles(&pair.a, &mut first_seen, &mut tasks).await;
    assert!(tasks.is_empty());
    let now = Instant::now();
    let seen = |ago: Duration| now.checked_sub(ago).expect("an instant that long ago");
    assert!(!reconcile_is_due(
        &row,
        seen(RECONCILE_DELAY - Duration::from_secs(1)),
        now
    ));
    assert!(reconcile_is_due(&row, seen(RECONCILE_DELAY), now));

    // Not while the index is CREATING, however long ago it was seen.
    pair.indexes()
        .update_one(
            doc! { "index_id": &index_id },
            doc! { "$set": { "index_status": "CREATING" } },
        )
        .await
        .expect("set CREATING");
    let creating = pair.row(&index_id).await;
    assert!(!reconcile_is_due(&creating, seen(RECONCILE_DELAY), now));
    first_seen.insert(index_id.clone(), seen(RECONCILE_DELAY));
    super::index_reconcile::run_due_reconciles(&pair.a, &mut first_seen, &mut tasks).await;
    assert!(tasks.is_empty());
    assert_eq!(
        pair.row(&index_id).await.get_bool("reconcile_pending"),
        Ok(true)
    );
    assert_eq!(
        pair.entries(&index_id).await,
        before,
        "nothing repaired before the pass is due"
    );
    pair.indexes()
        .update_one(
            doc! { "index_id": &index_id },
            doc! { "$set": { "index_status": "ACTIVE" } },
        )
        .await
        .expect("set ACTIVE");

    // Due: ACTIVE, and seen RECONCILE_DELAY ago.
    first_seen.insert(index_id.clone(), seen(RECONCILE_DELAY));
    super::index_reconcile::run_due_reconciles(&pair.a, &mut first_seen, &mut tasks).await;
    assert_eq!(tasks.len(), 1, "one pass started");
    while let Some(done) = tasks.join_next().await {
        done.expect("the pass task");
    }
    assert_eq!(
        pair.entries(&index_id).await,
        [
            ("attr", "g1"),
            ("broken", "g1"),
            ("crashed", "g1"),
            ("kept", "g1"),
            ("moved", "g2")
        ]
        .map(|(a, b)| (a.to_owned(), b.to_owned()))
        .to_vec(),
        "entries after the pass"
    );
    assert_eq!(
        v_of_attr(pair.raw_entries(&index_id).await),
        Some("new".to_owned()),
        "the projected attribute is brought up to date"
    );
    let row = pair.row(&index_id).await;
    for field in [
        "reconcile_pending",
        "reconcile_claim_owner",
        "reconcile_claimed_until",
    ] {
        assert!(row.get(field).is_none(), "{field}: {row:?}");
    }

    // A second pass finds nothing to repair.
    let report = pair.a.reconcile_index(&row).await.expect("second pass");
    assert_eq!(report, super::index_reconcile::ReconcileReport::default());
    pair.finish().await;
}

/// Of two instances whose turn has come at once, one claims the pass and
/// the other leaves it; a claim whose lease has ended is taken over.
#[tokio::test]
async fn one_instance_runs_a_reconcile_pass() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let index_id = pair.add_index_on_a().await;
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    pair.a
        .data_db
        .collection::<Document>(&data_collection_name(&ki.table_id))
        .insert_one(
            crate::data::item_to_document(
                &item("crashed", Some("g1")),
                &fresh_ki.key_schema,
                &fresh_ki.attribute_definitions,
            )
            .expect("document"),
        )
        .await
        .expect("insert");
    let long_ago = std::time::Instant::now()
        .checked_sub(super::index_reconcile::RECONCILE_DELAY)
        .expect("an instant that long ago");
    let due = || HashMap::from([(index_id.clone(), long_ago)]);

    // Another instance holds a live claim: neither engine starts the pass.
    let later = bson::DateTime::from_millis(bson::DateTime::now().timestamp_millis() + 60_000);
    pair.indexes()
        .update_one(
            doc! { "index_id": &index_id },
            doc! { "$set": {
                "reconcile_claim_owner": "another",
                "reconcile_claimed_until": later,
            } },
        )
        .await
        .expect("claim elsewhere");
    for engine in [&pair.a, &pair.b] {
        let mut tasks = tokio::task::JoinSet::new();
        super::index_reconcile::run_due_reconciles(engine, &mut due(), &mut tasks).await;
        assert!(tasks.is_empty(), "a live claim is left alone");
    }

    // That claim's lease ends: A takes it over, and B, running at once,
    // leaves the pass to A.
    let past = bson::DateTime::from_millis(bson::DateTime::now().timestamp_millis() - 1_000);
    pair.indexes()
        .update_one(
            doc! { "index_id": &index_id },
            doc! { "$set": { "reconcile_claimed_until": past } },
        )
        .await
        .expect("expire the claim");
    let hold = std::sync::Arc::new(super::index_recheck::RepairHold::default());
    super::index_recheck::REPAIR_HOLDS.insert(ki.table_id.clone(), hold.clone());
    let mut tasks_a = tokio::task::JoinSet::new();
    super::index_reconcile::run_due_reconciles(&pair.a, &mut due(), &mut tasks_a).await;
    assert_eq!(tasks_a.len(), 1, "A claims the pass");
    tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("A's pass reached its repair");
    let mut tasks_b = tokio::task::JoinSet::new();
    super::index_reconcile::run_due_reconciles(&pair.b, &mut due(), &mut tasks_b).await;
    assert!(tasks_b.is_empty(), "B leaves A's pass");
    hold.release.notify_one();
    while let Some(done) = tasks_a.join_next().await {
        done.expect("the pass task");
    }
    assert_eq!(
        pair.entries(&index_id).await,
        vec![("crashed".to_owned(), "g1".to_owned())]
    );
    assert!(pair.row(&index_id).await.get("reconcile_pending").is_none());
    pair.finish().await;
}

/// Insert base documents for `pks` with index key g1 and no entry, as
/// writes whose check never ran leave them.
async fn insert_unindexed(pair: &Pair, ki: &TableKeyInfo, pks: &[String]) {
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    let base = pair
        .a
        .data_db
        .collection::<Document>(&data_collection_name(&ki.table_id));
    for pk in pks {
        base.insert_one(
            crate::data::item_to_document(
                &item(pk, Some("g1")),
                &fresh_ki.key_schema,
                &fresh_ki.attribute_definitions,
            )
            .expect("document"),
        )
        .await
        .expect("insert");
    }
}

/// The server's clock, in milliseconds.
async fn server_now_ms(pair: &Pair) -> i64 {
    let hello = pair
        .a
        .catalog_db
        .run_command(doc! { "hello": 1 })
        .await
        .expect("hello");
    hello
        .get_datetime("localTime")
        .expect("localTime")
        .timestamp_millis()
}

/// Make the pass of `index_id` due on a fresh worker record, run the step
/// of `engine`'s worker, and return the tasks it started.
async fn start_due_pass(engine: &MongoEngine, index_id: &str) -> tokio::task::JoinSet<()> {
    let long_ago = std::time::Instant::now()
        .checked_sub(super::index_reconcile::RECONCILE_DELAY)
        .expect("an instant that long ago");
    let mut first_seen = HashMap::from([(index_id.to_owned(), long_ago)]);
    let mut tasks = tokio::task::JoinSet::new();
    super::index_reconcile::run_due_reconciles(engine, &mut first_seen, &mut tasks).await;
    tasks
}

/// A pass whose claim another instance takes while it runs renews nothing
/// over the new owner and ends at its next renewal, after the batch under
/// way: the base table spans several batches and only the first is
/// repaired.
#[tokio::test]
async fn a_reconcile_pass_that_loses_its_claim_ends_at_its_next_batch() {
    let batch = super::index_reconcile::RECONCILE_BATCH as usize;
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let index_id = pair.add_index_on_a().await;
    let pks: Vec<String> = (0..batch * 2 + 2).map(|i| format!("c{i:02}")).collect();
    insert_unindexed(&pair, &ki, &pks).await;
    let hold = std::sync::Arc::new(super::index_recheck::RepairHold::default());
    super::index_recheck::REPAIR_HOLDS.insert(ki.table_id.clone(), hold.clone());
    let mut tasks = start_due_pass(&pair.a, &index_id).await;
    assert_eq!(tasks.len(), 1, "A claims the pass");
    tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("the pass reached its first repair");
    // Another instance takes the claim, as after a lease that ended.
    let until = pair
        .row(&index_id)
        .await
        .get_datetime("reconcile_claimed_until")
        .copied()
        .expect("the claim's lease");
    pair.indexes()
        .update_one(
            doc! { "index_id": &index_id },
            doc! { "$set": { "reconcile_claim_owner": "another" } },
        )
        .await
        .expect("take the claim");
    hold.release.notify_one();
    while let Some(done) = tasks.join_next().await {
        done.expect("the pass task");
    }
    assert_eq!(
        pair.raw_entries(&index_id).await.len(),
        batch,
        "only the batch under way is repaired"
    );
    let row = pair.row(&index_id).await;
    assert_eq!(row.get_bool("reconcile_pending"), Ok(true), "{row:?}");
    assert_eq!(
        row.get_str("reconcile_claim_owner"),
        Ok("another"),
        "{row:?}"
    );
    assert_eq!(
        row.get_datetime("reconcile_claimed_until").ok(),
        Some(&until),
        "the new owner's lease is not renewed: {row:?}"
    );
    pair.finish().await;
}

/// A pass that completes clears the mark and the claim only while it still
/// holds the claim, and its lease is set on the server's clock.
#[tokio::test]
async fn a_completed_pass_clears_only_its_own_claim() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let index_id = pair.add_index_on_a().await;
    let pks: Vec<String> = (0..super::index_reconcile::RECONCILE_BATCH + 1)
        .map(|i| format!("c{i:02}"))
        .collect();
    insert_unindexed(&pair, &ki, &pks).await;
    let before = server_now_ms(&pair).await;
    let hold = std::sync::Arc::new(super::index_recheck::RepairHold::default());
    super::index_recheck::REPAIR_HOLDS.insert(format!("clear:{index_id}"), hold.clone());
    let mut tasks = start_due_pass(&pair.a, &index_id).await;
    assert_eq!(tasks.len(), 1, "A claims the pass");
    tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("the pass reached its clear");
    let after = server_now_ms(&pair).await;
    let row = pair.row(&index_id).await;
    let until = row
        .get_datetime("reconcile_claimed_until")
        .expect("the claim's lease")
        .timestamp_millis();
    let lease = super::index_reconcile::RECONCILE_LEASE.as_millis() as i64;
    assert!(
        (before + lease..=after + lease).contains(&until),
        "the lease ends {lease} ms after a server time within the pass: \
         {before} + {lease} <= {until} <= {after} + {lease}"
    );
    pair.indexes()
        .update_one(
            doc! { "index_id": &index_id },
            doc! { "$set": { "reconcile_claim_owner": "another" } },
        )
        .await
        .expect("take the claim");
    hold.release.notify_one();
    while let Some(done) = tasks.join_next().await {
        done.expect("the pass task");
    }
    assert_eq!(pair.raw_entries(&index_id).await.len(), pks.len());
    let row = pair.row(&index_id).await;
    assert_eq!(row.get_bool("reconcile_pending"), Ok(true), "{row:?}");
    assert_eq!(
        row.get_str("reconcile_claim_owner"),
        Ok("another"),
        "{row:?}"
    );
    pair.finish().await;
}

/// How the index goes away during a pass.
enum Gone {
    RowDeleted,
    TableDeleting,
}

/// A pass whose index row is deleted, or whose table starts deleting, while
/// its first repair is under way writes nothing more and ends at its next
/// repair.
async fn reconcile_pass_stops_when(gone: Gone) {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let index_id = pair.add_index_on_a().await;
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    let base = pair
        .a
        .data_db
        .collection::<Document>(&data_collection_name(&ki.table_id));
    for pk in ["c1", "c2", "c3", "c4"] {
        base.insert_one(
            crate::data::item_to_document(
                &item(pk, Some("g1")),
                &fresh_ki.key_schema,
                &fresh_ki.attribute_definitions,
            )
            .expect("document"),
        )
        .await
        .expect("insert");
    }
    let hold = std::sync::Arc::new(super::index_recheck::RepairHold::default());
    super::index_recheck::REPAIR_HOLDS.insert(ki.table_id.clone(), hold.clone());
    let a = pair.a.clone();
    let row = pair.row(&index_id).await;
    let pass = tokio::spawn(async move { a.reconcile_index(&row).await });
    tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("the pass reached its first repair");
    match gone {
        Gone::RowDeleted => {
            pair.indexes()
                .delete_one(doc! { "index_id": &index_id })
                .await
                .expect("delete the row");
            pair.a
                .data_db
                .collection::<Document>(&data_collection_name(&index_id))
                .drop()
                .await
                .expect("drop the index");
        }
        Gone::TableDeleting => {
            pair.a
                .catalog_db
                .collection::<Document>("tables")
                .update_one(
                    doc! { "table_id": &ki.table_id },
                    doc! { "$set": { "table_status": "DELETING" } },
                )
                .await
                .expect("mark the table DELETING");
        }
    }
    hold.release.notify_one();
    // The repair under way may still commit, as it read the row and the
    // table before the change; the pass then ends at the next one.
    let report = pass.await.expect("join").expect("pass");
    assert!(report.ended_early, "{report:?}");
    assert_eq!(report.stale_entries, 0, "{report:?}");
    assert!(
        (1..=2).contains(&report.missing_entries),
        "the pass ends at its first or second repair: {report:?}"
    );
    let written: Vec<String> = pair
        .raw_entries(&index_id)
        .await
        .iter()
        .map(|e| text(&document_to_item(e).expect("entry item"), "pk"))
        .collect();
    assert!(
        written.is_empty() || written == ["c1"],
        "nothing written after the first repair: {written:?}"
    );
    pair.finish().await;
}

#[tokio::test]
async fn a_reconcile_pass_stops_once_its_index_row_is_gone() {
    reconcile_pass_stops_when(Gone::RowDeleted).await;
}

#[tokio::test]
async fn a_reconcile_pass_stops_once_its_table_is_deleting() {
    reconcile_pass_stops_when(Gone::TableDeleting).await;
}

/// An empty binary index key, written by B in the window, is stored and not
/// indexed, by the write's check and by the reconcile pass.
#[tokio::test]
async fn an_empty_binary_index_key_is_not_indexed() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let none = ExpressionMaps::default();
    for pk in ["warm1", "warm2"] {
        pair.b
            .put_item(&ki, item(pk, None), false, None, &none, None)
            .await
            .expect("warm B");
    }
    let index_id = pair
        .add_index_with(serde_json::json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "bk", "AttributeType": "B"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "bk-index",
                "KeySchema": [{"AttributeName": "bk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }))
        .await;
    let with_bk = |pk: &str, bk: Vec<u8>| {
        let mut it = item(pk, None);
        it.insert("bk".to_owned(), AttributeValue::B(bk));
        it
    };
    for it in [with_bk("empty", Vec::new()), with_bk("one", vec![1])] {
        pair.stale(&ki);
        pair.b
            .put_item(&ki, it, false, None, &none, None)
            .await
            .expect("put through B");
    }
    let indexed = |entries: Vec<Document>| -> Vec<String> {
        let mut pks: Vec<String> = entries
            .iter()
            .map(|e| text(&document_to_item(e).expect("entry item"), "pk"))
            .collect();
        pks.sort();
        pks
    };
    assert_eq!(indexed(pair.raw_entries(&index_id).await), ["one"]);
    assert_eq!(pair.base_items(&ki).await.len(), 4, "every write is stored");
    let row = pair.row(&index_id).await;
    pair.a.reconcile_index(&row).await.expect("pass");
    assert_eq!(indexed(pair.raw_entries(&index_id).await), ["one"]);
    pair.finish().await;
}

/// The reconcile pass's repair serializes with a write of the item as the
/// per-write repair does: an item the pass is about to index, deleted
/// through A while the pass is between its read and its commit, is left with
/// no entry.
#[tokio::test]
async fn a_delete_during_the_reconcile_pass_leaves_no_entry() {
    let Some(pair) = Pair::new().await else {
        return;
    };
    let ki = pair.create_table().await;
    let index_id = pair.add_index_on_a().await;
    let fresh_ki = pair
        .a
        .table_key_info(ACCOUNT, TABLE)
        .await
        .expect("key info");
    // An item stored with no entry, as a write whose check never ran leaves.
    pair.a
        .data_db
        .collection::<Document>(&data_collection_name(&ki.table_id))
        .insert_one(
            crate::data::item_to_document(
                &item("crashed", Some("g1")),
                &fresh_ki.key_schema,
                &fresh_ki.attribute_definitions,
            )
            .expect("document"),
        )
        .await
        .expect("insert");
    let hold = std::sync::Arc::new(super::index_recheck::RepairHold::default());
    super::index_recheck::REPAIR_HOLDS.insert(ki.table_id.clone(), hold.clone());
    let a = pair.a.clone();
    let row = pair.row(&index_id).await;
    let pass = tokio::spawn(async move { a.reconcile_index(&row).await });
    tokio::time::timeout(std::time::Duration::from_secs(30), hold.reached.notified())
        .await
        .expect("the pass reached its pause");
    pair.a
        .delete_item(
            &fresh_ki,
            &item("crashed", None),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("delete through A");
    hold.release.notify_one();
    pass.await.expect("join").expect("pass");
    assert_eq!(
        pair.entries(&index_id).await,
        Vec::<(String, String)>::new(),
        "no entry for the deleted item"
    );
    pair.finish().await;
}
