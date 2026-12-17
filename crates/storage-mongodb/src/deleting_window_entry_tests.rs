// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `create_ttl_index` and the `UpdateTable` GSI create, each held after its
//! read of the table document while a `DeleteTable` runs, then released.
//! Each test uses a table name of its own, so a hold catches only its build.
//! The replica set and the fixture come from `deleting_window_tests.rs`.

use std::collections::BTreeSet;
use std::time::Duration;

use extenddb_core::types::DescribeTableInput;
use serde_json::json;

use super::*;
use crate::data::data_collection_name;
use crate::metadata_engine::ddl_after_delete::{HoldPoint, hold};

const WAIT: Duration = Duration::from_secs(20);

impl Fixture {
    async fn create_named(&self, name: &str) -> TableDescription {
        let input: CreateTableInput = serde_json::from_value(json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("create input");
        self.engine
            .create_table(ACCOUNT, input)
            .await
            .expect("create the table")
    }

    async fn delete_named(&self, name: &str) {
        self.engine
            .delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: name.to_owned(),
                },
            )
            .await
            .expect("delete the table");
    }

    /// The `_ddb_` collections that no table or index document names.
    async fn orphans(&self) -> BTreeSet<String> {
        use futures::TryStreamExt;
        let mut named = BTreeSet::new();
        for (coll, field) in [("tables", "table_id"), ("indexes", "index_id")] {
            let docs: Vec<Document> = self
                .engine
                .catalog_db
                .collection::<Document>(coll)
                .find(doc! {})
                .await
                .expect("read the catalog")
                .try_collect()
                .await
                .expect("collect the catalog");
            for d in docs {
                named.insert(data_collection_name(d.get_str(field).expect("id")));
            }
        }
        self.engine
            .data_db
            .list_collection_names()
            .await
            .expect("list collections")
            .into_iter()
            .filter(|c| c.starts_with("_ddb_") && !named.contains(c))
            .collect()
    }

    /// Index documents whose table document is gone.
    async fn stray_index_documents(&self) -> Vec<Document> {
        use futures::TryStreamExt;
        let tables = self.engine.catalog_db.collection::<Document>("tables");
        let indexes: Vec<Document> = self
            .engine
            .catalog_db
            .collection::<Document>("indexes")
            .find(doc! {})
            .await
            .expect("read the index documents")
            .try_collect()
            .await
            .expect("collect the index documents");
        let mut stray = Vec::new();
        for d in indexes {
            let table_id = d
                .get_document("_id")
                .and_then(|id| id.get_str("table_id"))
                .expect("_id.table_id")
                .to_owned();
            if tables
                .find_one(doc! { "table_id": &table_id })
                .await
                .expect("read the table document")
                .is_none()
            {
                stray.push(d);
            }
        }
        stray
    }
}

fn gsi_update(name: &str) -> UpdateTableInput {
    let mut input = update_input();
    input.table_name = name.to_owned();
    input.deletion_protection_enabled = None;
    input.attribute_definitions = Some(
        serde_json::from_value(json!([{"AttributeName": "gk", "AttributeType": "S"}]))
            .expect("definitions"),
    );
    input.global_secondary_index_updates = Some(
        serde_json::from_value(json!([{"Create": {
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]))
        .expect("gsi updates"),
    );
    input
}

/// `create_ttl_index` held after its read while a `DeleteTable` runs to the
/// end leaves no collection and no catalog document behind.
#[tokio::test]
async fn create_ttl_index_overtaken_by_a_delete_leaves_no_orphan() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let name = "t_entry_ttl_delete";
    let desc = f.create_named(name).await;
    let (reached, release) = hold::arm(HoldPoint::TtlRead, name);
    let engine = f.engine.clone();
    let build = tokio::spawn(async move { engine.create_ttl_index(ACCOUNT, name, "ttl").await });
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("the build reaches the hold after its read")
        .expect("the hold");

    f.delete_named(name).await;
    release.send(()).expect("release the build");
    let built = build.await.expect("the build task");

    let orphans = f.orphans().await;
    assert!(orphans.is_empty(), "orphaned collections: {orphans:?}");
    assert!(
        !f.collections_named(&desc.table_id).await,
        "the data collection was created again"
    );
    assert!(
        matches!(&built, Err(StorageError::TableNotActive(n)) if n == name),
        "expected TableNotActive({name:?}), got {built:?}"
    );
    f.finish().await;
}

/// An `UpdateTable` GSI create held after its describe while a `DeleteTable`
/// runs and a table is created into the same name leaves no collection and
/// no index document of the old table, and adds nothing to the new one.
#[tokio::test]
async fn update_table_gsi_create_overtaken_by_a_delete_and_a_create_leaves_no_orphan() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let name = "t_entry_gsi_recreate";
    let old = f.create_named(name).await;
    let (reached, release) = hold::arm(HoldPoint::GsiRead, name);
    let engine = f.engine.clone();
    let update = tokio::spawn(async move { engine.update_table(ACCOUNT, gsi_update(name)).await });
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("the create reaches the hold after its describe")
        .expect("the hold");

    f.delete_named(name).await;
    let new = f.create_named(name).await;
    assert_ne!(old.table_id, new.table_id);
    release.send(()).expect("release the create");
    let updated = update.await.expect("the update task");

    let orphans = f.orphans().await;
    assert!(orphans.is_empty(), "orphaned collections: {orphans:?}");
    let stray = f.stray_index_documents().await;
    assert!(stray.is_empty(), "stray index documents: {stray:?}");
    let described = f
        .engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("describe the new table");
    assert_eq!(described.table_id, new.table_id);
    assert!(
        described
            .global_secondary_indexes
            .unwrap_or_default()
            .is_empty(),
        "the old request's GSI landed on the new table"
    );
    assert!(
        matches!(&updated, Err(StorageError::TableNotFound(n)) if n == name),
        "expected TableNotFound({name:?}), got {updated:?}"
    );
    f.finish().await;
}

/// The same create, released while the delete has marked the document and
/// dropped the data collection, removes what it made and answers as
/// `UpdateTable` answers a table being deleted.
#[tokio::test]
async fn update_table_gsi_create_during_a_delete_leaves_no_orphan() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let name = "t_entry_gsi_deleting";
    let desc = f.create_named(name).await;
    let (reached, release) = hold::arm(HoldPoint::GsiRead, name);
    let engine = f.engine.clone();
    let update = tokio::spawn(async move { engine.update_table(ACCOUNT, gsi_update(name)).await });
    tokio::time::timeout(WAIT, reached)
        .await
        .expect("the create reaches the hold after its describe")
        .expect("the hold");

    // The delete's mark and its first drop, without the rest.
    f.engine
        .catalog_db
        .collection::<Document>("tables")
        .update_one(
            doc! { "table_id": &desc.table_id },
            doc! { "$set": { "table_status": "DELETING" } },
        )
        .await
        .expect("mark the table DELETING");
    f.engine
        .drop_collection_if_exists(&data_collection_name(&desc.table_id))
        .await
        .expect("drop the data collection");
    release.send(()).expect("release the create");
    let updated = update.await.expect("the update task");

    let index_docs = f.index_documents_of(&desc.table_id).await;
    assert!(
        index_docs.is_empty(),
        "index documents left: {index_docs:?}"
    );
    let collections = f.collections_all().await;
    assert!(
        !collections.iter().any(|c| c.starts_with("_ddb_")),
        "a collection was left: {collections:?}"
    );
    assert!(
        matches!(&updated, Err(StorageError::TableBeingDeleted(n)) if n == name),
        "expected TableBeingDeleted({name:?}), got {updated:?}"
    );
    f.finish().await;
}

impl Fixture {
    async fn collections_all(&self) -> Vec<String> {
        self.engine
            .data_db
            .list_collection_names()
            .await
            .expect("list collections")
    }

    async fn collections_named(&self, table_id: &str) -> bool {
        self.collections_all()
            .await
            .contains(&data_collection_name(table_id))
    }

    async fn index_documents_of(&self, table_id: &str) -> Vec<Document> {
        use futures::TryStreamExt;
        self.engine
            .catalog_db
            .collection::<Document>("indexes")
            .find(doc! { "_id.table_id": table_id })
            .await
            .expect("read the index documents")
            .try_collect()
            .await
            .expect("collect the index documents")
    }
}
