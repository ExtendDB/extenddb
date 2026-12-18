// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A TTL index build and an `UpdateTable` GSI create that a `DeleteTable`
//! overtakes between their read of the table document and their collection
//! DDL. Each test reads the document, runs the delete (or the part of it the
//! window needs), then runs the build with what it read, the order a build
//! paused after its read takes. The replica set and the fixture come from
//! `deleting_window_tests.rs`.

use extenddb_core::types::CreateGsiAction;
use serde_json::json;

use super::*;
use crate::data::data_collection_name;

impl Fixture {
    /// Create `TABLE` with key `pk` and a definition for `gk`, and return
    /// its description.
    async fn create_plain_table(&self) -> TableDescription {
        let input: CreateTableInput = serde_json::from_value(json!({
            "TableName": TABLE,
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

    async fn collections(&self) -> Vec<String> {
        self.engine
            .data_db
            .list_collection_names()
            .await
            .expect("list collections")
    }

    async fn index_documents(&self, table_id: &str) -> Vec<Document> {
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

fn gsi_create() -> CreateGsiAction {
    serde_json::from_value(json!({
        "IndexName": "gsi1",
        "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    }))
    .expect("gsi create")
}

fn gsi_definitions() -> Vec<AttributeDefinition> {
    serde_json::from_value(json!([
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "gk", "AttributeType": "S"}
    ]))
    .expect("definitions")
}

/// A TTL build whose `create_index` lands after a `DeleteTable` finished
/// leaves no data collection, and answers `TableNotActive`.
#[tokio::test]
async fn a_ttl_build_after_a_finished_delete_leaves_no_collection() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    let data_coll = data_collection_name(&desc.table_id);
    f.engine
        .delete_table(ACCOUNT, delete_input())
        .await
        .expect("delete the table");
    assert!(!f.collections().await.contains(&data_coll));

    let built = f
        .engine
        .build_ttl_index(ACCOUNT, TABLE, &desc.table_id, "ttl")
        .await;
    let collections = f.collections().await;
    assert!(
        !collections.contains(&data_coll),
        "{data_coll} was left behind: {collections:?}"
    );
    assert!(
        matches!(&built, Err(StorageError::TableNotActive(name)) if name == TABLE),
        "expected TableNotActive({TABLE:?}), got {built:?}"
    );
    f.finish().await;
}

/// A TTL build whose `create_index` lands after the delete dropped the
/// collection, with the document still `DELETING`, drops the collection it
/// made, so the delete's last step leaves nothing that names no document.
#[tokio::test]
async fn a_ttl_build_during_a_delete_drops_what_it_made() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    let data_coll = data_collection_name(&desc.table_id);
    f.set_status("DELETING").await;
    f.engine
        .drop_collection_if_exists(&data_coll)
        .await
        .expect("drop the data collection, as the delete does");

    let built = f
        .engine
        .build_ttl_index(ACCOUNT, TABLE, &desc.table_id, "ttl")
        .await;
    let collections = f.collections().await;
    assert!(
        !collections.contains(&data_coll),
        "{data_coll} was created again: {collections:?}"
    );
    assert!(
        matches!(&built, Err(StorageError::TableNotActive(name)) if name == TABLE),
        "expected TableNotActive({TABLE:?}), got {built:?}"
    );
    assert_eq!(f.status().await.as_deref(), Some("DELETING"));
    f.finish().await;
}

/// A stale TTL build of a deleted table, after a table was created into the
/// same name, removes only the old table's collection: the new table keeps
/// its collection, gets no TTL index, and is not marked ready.
#[tokio::test]
async fn a_stale_ttl_build_leaves_a_table_created_into_the_name_alone() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let old = f.create_plain_table().await;
    f.engine
        .delete_table(ACCOUNT, delete_input())
        .await
        .expect("delete the table");
    let new = f.create_plain_table().await;
    assert_ne!(old.table_id, new.table_id);

    let built = f
        .engine
        .build_ttl_index(ACCOUNT, TABLE, &old.table_id, "ttl")
        .await;
    let collections = f.collections().await;
    assert!(!collections.contains(&data_collection_name(&old.table_id)));
    let new_coll = data_collection_name(&new.table_id);
    assert!(collections.contains(&new_coll), "{collections:?}");
    let indexes = f
        .engine
        .data_db
        .collection::<Document>(&new_coll)
        .list_index_names()
        .await
        .expect("list the new table's indexes");
    assert!(!indexes.contains(&"idx_ttl_ttl".to_owned()), "{indexes:?}");
    let doc = f
        .engine
        .catalog_db
        .collection::<Document>("tables")
        .find_one(doc! { "table_id": &new.table_id })
        .await
        .expect("read the new document")
        .expect("the new document");
    assert_ne!(doc.get_bool("ttl_index_ready").ok(), Some(true));
    assert!(
        matches!(&built, Err(StorageError::TableNotActive(_))),
        "{built:?}"
    );
    f.finish().await;
}

/// The same build on a table that is still there builds the index and marks
/// the document ready.
#[tokio::test]
async fn a_ttl_build_on_a_live_table_is_kept() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    f.engine
        .build_ttl_index(ACCOUNT, TABLE, &desc.table_id, "ttl")
        .await
        .expect("the build");
    let indexes = f
        .engine
        .data_db
        .collection::<Document>(&data_collection_name(&desc.table_id))
        .list_index_names()
        .await
        .expect("list indexes");
    assert!(indexes.contains(&"idx_ttl_ttl".to_owned()), "{indexes:?}");
    let doc = f
        .engine
        .catalog_db
        .collection::<Document>("tables")
        .find_one(doc! { "table_id": &desc.table_id })
        .await
        .expect("read the document")
        .expect("the document");
    assert_eq!(doc.get_bool("ttl_index_ready").ok(), Some(true));
    f.finish().await;
}

/// A TTL build on a live table whose re-read of the table document fails
/// removes nothing: the data collection keeps its documents, the document
/// stays `ACTIVE` and is not marked ready, and the build answers the read's
/// `Internal` error.
#[tokio::test]
async fn a_ttl_build_whose_re_read_fails_keeps_the_table() {
    use crate::metadata_engine::ddl_after_delete::hold;
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    let data_coll = data_collection_name(&desc.table_id);
    let items = f.engine.data_db.collection::<Document>(&data_coll);
    items
        .insert_one(doc! { "_id": "kept", "pk": "kept" })
        .await
        .expect("write an item");
    hold::fail_reread(&desc.table_id);

    let built = f
        .engine
        .build_ttl_index(ACCOUNT, TABLE, &desc.table_id, "ttl")
        .await;
    assert!(
        matches!(&built, Err(StorageError::Internal(m)) if m == "injected re-read fault"),
        "expected the re-read's Internal error, got {built:?}"
    );
    let collections = f.collections().await;
    assert!(
        collections.contains(&data_coll),
        "{data_coll} was dropped: {collections:?}"
    );
    assert_eq!(
        items
            .count_documents(doc! {})
            .await
            .expect("count the items"),
        1
    );
    assert_eq!(f.status().await.as_deref(), Some("ACTIVE"));
    let doc = f
        .engine
        .catalog_db
        .collection::<Document>("tables")
        .find_one(doc! { "table_id": &desc.table_id })
        .await
        .expect("read the document")
        .expect("the document");
    assert_ne!(doc.get_bool("ttl_index_ready").ok(), Some(true));
    f.finish().await;
}

/// An `UpdateTable` GSI create that lands after a `DeleteTable` finished
/// leaves no index document and no index collection, and answers
/// `TableNotFound`.
#[tokio::test]
async fn a_gsi_create_after_a_finished_delete_leaves_nothing() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    f.engine
        .delete_table(ACCOUNT, delete_input())
        .await
        .expect("delete the table");
    let before = f.collections().await;

    let added = f
        .engine
        .add_gsi_for_update(ACCOUNT, &desc, &gsi_create(), &gsi_definitions())
        .await;
    let index_docs = f.index_documents(&desc.table_id).await;
    assert!(
        index_docs.is_empty(),
        "index documents left: {index_docs:?}"
    );
    let after = f.collections().await;
    assert_eq!(after, before, "a collection was left behind");
    assert!(
        matches!(&added, Err(StorageError::TableNotFound(name)) if name == TABLE),
        "expected TableNotFound({TABLE:?}), got {added:?}"
    );
    f.finish().await;
}

/// The same create with the document still `DELETING`, after the delete read
/// the index documents, removes its index document and collection itself and
/// answers as `UpdateTable` answers a table being deleted.
#[tokio::test]
async fn a_gsi_create_during_a_delete_removes_what_it_made() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    f.set_status("DELETING").await;
    let before = f.collections().await;

    let added = f
        .engine
        .add_gsi_for_update(ACCOUNT, &desc, &gsi_create(), &gsi_definitions())
        .await;
    let index_docs = f.index_documents(&desc.table_id).await;
    assert!(
        index_docs.is_empty(),
        "index documents left: {index_docs:?}"
    );
    assert_eq!(
        f.collections().await,
        before,
        "an index collection was left"
    );
    assert!(
        matches!(&added, Err(StorageError::TableBeingDeleted(name)) if name == TABLE),
        "expected TableBeingDeleted({TABLE:?}), got {added:?}"
    );
    f.finish().await;
}

/// The same create on a table that is still there keeps its `CREATING`
/// index document and its collection.
#[tokio::test]
async fn a_gsi_create_on_a_live_table_is_kept() {
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    f.engine
        .add_gsi_for_update(ACCOUNT, &desc, &gsi_create(), &gsi_definitions())
        .await
        .expect("the create");
    let index_docs = f.index_documents(&desc.table_id).await;
    assert_eq!(index_docs.len(), 1, "{index_docs:?}");
    assert_eq!(index_docs[0].get_str("index_status"), Ok("CREATING"));
    let index_id = index_docs[0].get_str("index_id").expect("index_id");
    assert!(
        f.collections()
            .await
            .contains(&data_collection_name(index_id))
    );
    f.finish().await;
}

/// A GSI create on a live table whose re-read of the table document fails
/// removes nothing: the `CREATING` index document, its collection and the
/// data collection with its documents stay, and the create answers the
/// read's `Internal` error.
#[tokio::test]
async fn a_gsi_create_whose_re_read_fails_keeps_the_index() {
    use crate::metadata_engine::ddl_after_delete::hold;
    let Some(f) = Fixture::new().await else {
        return;
    };
    let desc = f.create_plain_table().await;
    let data_coll = data_collection_name(&desc.table_id);
    let items = f.engine.data_db.collection::<Document>(&data_coll);
    items
        .insert_one(doc! { "_id": "kept", "pk": "kept", "gk": "g" })
        .await
        .expect("write an item");
    hold::fail_reread(&desc.table_id);

    let added = f
        .engine
        .add_gsi_for_update(ACCOUNT, &desc, &gsi_create(), &gsi_definitions())
        .await;
    assert!(
        matches!(&added, Err(StorageError::Internal(m)) if m == "injected re-read fault"),
        "expected the re-read's Internal error, got {added:?}"
    );
    let index_docs = f.index_documents(&desc.table_id).await;
    assert_eq!(index_docs.len(), 1, "{index_docs:?}");
    assert_eq!(index_docs[0].get_str("index_status"), Ok("CREATING"));
    let index_id = index_docs[0].get_str("index_id").expect("index_id");
    let collections = f.collections().await;
    assert!(
        collections.contains(&data_collection_name(index_id)),
        "the index collection was dropped: {collections:?}"
    );
    assert!(
        collections.contains(&data_coll),
        "{data_coll} was dropped: {collections:?}"
    );
    assert_eq!(
        items
            .count_documents(doc! {})
            .await
            .expect("count the items"),
        1
    );
    assert_eq!(f.status().await.as_deref(), Some("ACTIVE"));
    f.finish().await;
}

/// The GSI create's removal path tries both removals when one fails, and
/// answers the first failure: with the index document's delete failing the
/// collection is still dropped, with the drop failing the document is still
/// removed, and with both failing the answer is the document's failure.
#[tokio::test]
async fn a_gsi_create_removal_path_tries_both_removals() {
    use crate::metadata_engine::ddl_after_delete::{Removal, hold};
    let Some(f) = Fixture::new().await else {
        return;
    };
    let cases: [(&[Removal], Removal); 3] = [
        (&[Removal::IndexDocument], Removal::IndexDocument),
        (&[Removal::IndexCollection], Removal::IndexCollection),
        (
            &[Removal::IndexDocument, Removal::IndexCollection],
            Removal::IndexDocument,
        ),
    ];
    for (faults, first) in cases {
        let desc = f.create_plain_table().await;
        f.engine
            .delete_table(ACCOUNT, delete_input())
            .await
            .expect("delete the table");
        let before = f.collections().await;
        for step in faults {
            hold::fail(*step, &desc.table_id);
        }

        let added = f
            .engine
            .add_gsi_for_update(ACCOUNT, &desc, &gsi_create(), &gsi_definitions())
            .await;
        let index_docs = f.index_documents(&desc.table_id).await;
        let new_collections: Vec<String> = f
            .collections()
            .await
            .into_iter()
            .filter(|c| !before.contains(c))
            .collect();
        let doc_failed = faults.contains(&Removal::IndexDocument);
        let drop_failed = faults.contains(&Removal::IndexCollection);
        assert_eq!(
            index_docs.len(),
            usize::from(doc_failed),
            "{faults:?}: index documents {index_docs:?}"
        );
        assert_eq!(
            new_collections.len(),
            usize::from(drop_failed),
            "{faults:?}: collections left {new_collections:?}"
        );
        let expected = format!("injected {first:?} fault");
        assert!(
            matches!(&added, Err(StorageError::Internal(m)) if *m == expected),
            "{faults:?}: expected Internal({expected:?}), got {added:?}"
        );
        // What the fault left, removed for the next case.
        for d in index_docs {
            let id = d.get_str("index_id").expect("index_id").to_owned();
            f.engine
                .catalog_db
                .collection::<Document>("indexes")
                .delete_one(doc! { "index_id": &id })
                .await
                .expect("remove the left index document");
            f.engine
                .drop_index_collection(&id)
                .await
                .expect("drop its collection");
        }
        for c in new_collections {
            f.engine
                .drop_collection_if_exists(&c)
                .await
                .expect("drop the left collection");
        }
    }
    f.finish().await;
}
