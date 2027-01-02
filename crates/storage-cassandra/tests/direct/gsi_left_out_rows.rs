// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Writes to items whose GSI key is unfit for the index (#2040).
//!
//! An item whose index key is empty or of another type than declared has no
//! row in the index. Before #2040 a backfill indexed a number or a binary
//! value for a string key under its text, so an index built then can hold a
//! row for such an item. These tests plant that state directly in the tables
//! (a valid put, then the base item rewritten to the unfit value) and check
//! that a write over the item removes the row it had, both when the write
//! updates the index itself (`index_propagation_delay_ms` 0) and when the
//! GSI worker applies the queued entry. They also check that the worker
//! leaves no row for a queued entry whose new image is unfit, and that an
//! old image with no row (a boolean or an empty string) does not fail the
//! entry.
//!
//! The GSI workers do not run here: the async test calls `run_gsi_pass` for
//! each worker partition.

use cdrs_tokio::types::IntoRustByName as _;
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{AttributeValue, Item};
use extenddb_storage::DataEngine as _;
use extenddb_storage::management_store::SettingsStore;
use extenddb_storage_cassandra::workers::run_gsi_pass;
use extenddb_storage_cassandra::{CassandraCatalogStore, CassandraEngine};

use crate::helpers::{IsolatedAccount, IsolatedEngine, isolated_engine, isolated_gsi_account};

const GSI: &str = "GsiIdx";
const GSI_PK: &str = "gpk";
/// Worker partitions, one per GSI worker (`gsi_queue::NUM_WORKERS`).
const WORKER_PARTITIONS: u64 = 4;

struct Fixture {
    engine: std::sync::Arc<CassandraEngine>,
    settings: CassandraCatalogStore,
    account: IsolatedAccount,
    index_table: String,
    _isolated: IsolatedEngine,
}

async fn fixture(tag: &str) -> Fixture {
    let isolated = isolated_engine(tag).await;
    let account = isolated_gsi_account(&isolated, "LeftOutRows", GSI, GSI_PK).await;
    let engine = isolated.engine.clone();
    let cql = format!(
        "SELECT index_id FROM {}.indexes WHERE table_id = ?",
        engine.catalog_keyspace()
    );
    let index_rows = engine
        .session()
        .query_with_values(
            &cql,
            cdrs_tokio::query_values!(account.key_info.table_id.as_str()),
        )
        .await
        .expect("indexes")
        .response_body()
        .expect("indexes body")
        .into_rows()
        .unwrap_or_default();
    assert_eq!(index_rows.len(), 1, "the table has one GSI");
    let index_id: String = index_rows[0].get_r_by_name("index_id").expect("index_id");
    Fixture {
        settings: isolated.settings(),
        index_table: format!("index_{}", index_id.replace('-', "_")),
        engine,
        account,
        _isolated: isolated,
    }
}

fn key(id: &str) -> Item {
    let mut key = Item::new();
    key.insert("id".to_owned(), AttributeValue::S(id.to_owned()));
    key
}

impl Fixture {
    async fn set_delay(&self, delay_ms: u64) {
        self.settings
            .set_setting("index_propagation_delay_ms", &delay_ms.to_string())
            .await
            .unwrap();
    }

    async fn rows(&self, cql: &str) -> Vec<cdrs_tokio::types::rows::Row> {
        self.engine
            .session()
            .query(cql)
            .await
            .expect("query")
            .response_body()
            .expect("body")
            .into_rows()
            .unwrap_or_default()
    }

    async fn put(&self, id: &str, gsi_pk: &str) {
        let mut item = key(id);
        item.insert(GSI_PK.to_owned(), AttributeValue::S(gsi_pk.to_owned()));
        self.engine
            .put_item(
                &self.account.key_info,
                item,
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .expect("put_item");
    }

    /// Rewrite the stored base item `id` so its index key holds `value`,
    /// leaving its index row as it is: the state a pre-#2040 backfill left.
    async fn rewrite_base(&self, id: &str, value: AttributeValue) {
        let table = format!(
            "{}.items_{}",
            self.account.keyspace,
            self.account.key_info.table_id.replace('-', "_")
        );
        let read = self
            .engine
            .session()
            .query_with_values(
                format!("SELECT item_data FROM {table} WHERE pk = ?"),
                cdrs_tokio::query_values!(id),
            )
            .await
            .expect("read base")
            .response_body()
            .expect("base body")
            .into_rows()
            .unwrap_or_default();
        assert_eq!(read.len(), 1, "base item {id} exists");
        let data: String = read[0].get_r_by_name("item_data").expect("item_data");
        let mut item: Item = serde_json::from_str(&data).expect("item json");
        item.insert(GSI_PK.to_owned(), value);
        let data = serde_json::to_string(&item).expect("item json");
        self.engine
            .session()
            .query_with_values(
                format!("UPDATE {table} SET item_data = ? WHERE pk = ?"),
                cdrs_tokio::query_values!(data.as_str(), id),
            )
            .await
            .expect("rewrite base");
    }

    /// Delete the index row at `(gsi_pk, id)`, for an unfit value that no
    /// backfill ever indexed.
    async fn drop_index_row(&self, gsi_pk: &str, id: &str) {
        self.engine
            .session()
            .query_with_values(
                format!(
                    "DELETE FROM {}.{} WHERE pk = ? AND base_pk = ?",
                    self.account.keyspace, self.index_table
                ),
                cdrs_tokio::query_values!(gsi_pk, id),
            )
            .await
            .expect("delete index row");
    }

    async fn set_gsi_pk(&self, id: &str, value: &str) {
        let actions = vec![UpdateAction::Set {
            path: vec![PathElement::Attribute(GSI_PK.to_owned())],
            value: Expr::Placeholder(":v".to_owned()),
        }];
        let mut values = std::collections::HashMap::new();
        values.insert(":v".to_owned(), AttributeValue::S(value.to_owned()));
        let maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
        self.engine
            .update_item(
                &self.account.key_info,
                &key(id),
                &actions,
                false,
                false,
                None,
                &maps,
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("update_item {id}: {e:?}"));
    }

    async fn delete(&self, id: &str) {
        self.engine
            .delete_item(
                &self.account.key_info,
                &key(id),
                false,
                None,
                &ExpressionMaps::default(),
                None,
            )
            .await
            .unwrap_or_else(|e| panic!("delete_item {id}: {e:?}"));
    }

    /// Every `(index key text, base item id)` row of the index, sorted.
    async fn index_rows(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = self
            .rows(&format!(
                "SELECT pk, base_pk FROM {}.{}",
                self.account.keyspace, self.index_table
            ))
            .await
            .iter()
            .map(|row| {
                (
                    row.get_r_by_name("pk").expect("pk"),
                    row.get_r_by_name("base_pk").expect("base_pk"),
                )
            })
            .collect();
        out.sort();
        out
    }

    /// Queued entries: `(worker_partition, ready_at, id, new_item)`, not
    /// counting a partition's static-only row.
    async fn pending(&self) -> Vec<(i32, i64, uuid::Uuid, Option<String>)> {
        self.rows(&format!(
            "SELECT worker_partition, ready_at, id, new_item FROM {}.gsi_pending",
            self.account.keyspace
        ))
        .await
        .iter()
        .filter_map(|row| {
            let ready_at: Option<i64> = row.get_by_name("ready_at").ok().flatten();
            Some((
                row.get_r_by_name("worker_partition").expect("partition"),
                ready_at?,
                row.get_r_by_name("id").expect("id"),
                row.get_by_name("new_item").ok().flatten(),
            ))
        })
        .collect()
    }

    /// Replace the new image of the one queued entry for item `id`.
    async fn rewrite_queued_new_image(&self, id: &str, value: AttributeValue) {
        let marker = format!("\"{id}\"");
        let entries: Vec<_> = self
            .pending()
            .await
            .into_iter()
            .filter(|(_, _, _, new)| new.as_deref().is_some_and(|n| n.contains(&marker)))
            .collect();
        assert_eq!(entries.len(), 1, "one queued entry for {id}");
        let (partition, ready_at, entry_id, new_json) = entries.into_iter().next().unwrap();
        let mut item: Item = serde_json::from_str(&new_json.unwrap()).expect("new image");
        item.insert(GSI_PK.to_owned(), value);
        let data = serde_json::to_string(&item).expect("new image json");
        self.engine
            .session()
            .query_with_values(
                format!(
                    "UPDATE {}.gsi_pending SET new_item = ? \
                     WHERE worker_partition = ? AND ready_at = ? AND id = ?",
                    self.account.keyspace
                ),
                cdrs_tokio::query_values!(data.as_str(), partition, ready_at, entry_id),
            )
            .await
            .expect("rewrite queued entry");
    }
}

fn rows(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = expected
        .iter()
        .map(|(pk, id)| ((*pk).to_owned(), (*id).to_owned()))
        .collect();
    out.sort();
    out
}

/// A number or a binary value that a pre-#2040 backfill indexed under a
/// string key loses its row when a synchronous write replaces or deletes
/// the item, and a number that becomes the string of the same text keeps
/// exactly one row. An old image with a boolean or an empty string (no row)
/// does not fail the write.
#[tokio::test]
async fn a_synchronous_write_removes_the_row_of_a_mistyped_key() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture("glos").await;
    f.set_delay(0).await;
    for (id, gsi_pk) in [
        ("R", "5"),
        ("T", "5"),
        ("D", "7"),
        ("BN", "AQ=="),
        ("A", "6"),
        ("Z", "zz"),
        ("UB", "ub"),
        ("UE", "ue"),
        ("DB", "db"),
    ] {
        f.put(id, gsi_pk).await;
    }
    f.rewrite_base("UB", AttributeValue::Bool(true)).await;
    f.drop_index_row("ub", "UB").await;
    f.rewrite_base("UE", AttributeValue::S(String::new())).await;
    f.drop_index_row("ue", "UE").await;
    f.rewrite_base("DB", AttributeValue::Bool(false)).await;
    f.drop_index_row("db", "DB").await;
    f.rewrite_base("T", AttributeValue::N("5".to_owned())).await;
    f.rewrite_base("D", AttributeValue::N("7".to_owned())).await;
    f.rewrite_base("BN", AttributeValue::B(vec![1])).await;
    f.rewrite_base("A", AttributeValue::N("6".to_owned())).await;
    assert_eq!(
        f.index_rows().await,
        rows(&[
            ("5", "R"),
            ("5", "T"),
            ("6", "A"),
            ("7", "D"),
            ("AQ==", "BN"),
            ("zz", "Z"),
        ]),
        "the planted index holds a row for each mistyped key"
    );

    f.set_gsi_pk("T", "t2").await;
    f.set_gsi_pk("A", "6").await;
    f.delete("D").await;
    f.delete("BN").await;
    f.set_gsi_pk("UB", "ub2").await;
    f.set_gsi_pk("UE", "ue2").await;
    f.delete("DB").await;

    assert_eq!(
        f.index_rows().await,
        rows(&[
            ("5", "R"),
            ("6", "A"),
            ("t2", "T"),
            ("ub2", "UB"),
            ("ue2", "UE"),
            ("zz", "Z"),
        ]),
        "the writes removed the rows of T (N 5), D (N 7) and BN (binary 0x01), \
         A (N 6 to \"6\") kept one row, and UB, UE and DB (no row) were written"
    );
}

/// The GSI worker applies queued entries whose images are unfit: an old
/// image with a boolean or an empty string (no row) does not fail the entry,
/// an old image with a number under a string key removes the row a pre-#2040
/// backfill wrote, and a new image with a boolean or an empty string leaves
/// no row.
#[tokio::test]
async fn the_worker_applies_entries_with_unfit_images() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let f = fixture("gloa").await;
    f.set_delay(0).await;
    for (id, gsi_pk) in [("UB", "ub"), ("UE", "ue"), ("T", "8"), ("DB", "db")] {
        f.put(id, gsi_pk).await;
    }
    f.rewrite_base("UB", AttributeValue::Bool(true)).await;
    f.drop_index_row("ub", "UB").await;
    f.rewrite_base("UE", AttributeValue::S(String::new())).await;
    f.drop_index_row("ue", "UE").await;
    f.rewrite_base("T", AttributeValue::N("8".to_owned())).await;
    f.rewrite_base("DB", AttributeValue::Bool(false)).await;
    f.drop_index_row("db", "DB").await;
    assert_eq!(
        f.index_rows().await,
        rows(&[("8", "T")]),
        "only T (N 8) has a planted row"
    );

    f.set_delay(1).await;
    f.set_gsi_pk("UB", "ub2").await;
    f.set_gsi_pk("UE", "ue2").await;
    f.set_gsi_pk("T", "t8").await;
    f.delete("DB").await;
    f.put("NB", "nb").await;
    f.put("NE", "ne").await;
    f.rewrite_queued_new_image("NB", AttributeValue::Bool(true))
        .await;
    f.rewrite_queued_new_image("NE", AttributeValue::S(String::new()))
        .await;
    assert_eq!(f.pending().await.len(), 6, "six entries are queued");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    for _ in 0..3 {
        for worker_id in 0..WORKER_PARTITIONS {
            run_gsi_pass(&f.engine, worker_id)
                .await
                .expect("worker pass");
        }
    }

    assert_eq!(
        f.pending().await.len(),
        0,
        "the worker applied every entry; an entry left queued failed to apply"
    );
    assert_eq!(
        f.index_rows().await,
        rows(&[("t8", "T"), ("ub2", "UB"), ("ue2", "UE")]),
        "UB and UE are indexed, T's row under \"8\" is gone, and NB and NE \
         have no row"
    );
}
