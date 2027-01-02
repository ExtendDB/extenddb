// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests of DeleteTable's tags (issue #604): the table's tags
//! stay in storage, where authorization reads `aws:ResourceTag`, for as long
//! as its catalog document says DELETING, and go with the document.

use bson::doc;
use extenddb_core::types::{
    CreateTableInput, DeleteTableInput, KeyType, ScalarAttributeType, TableStatus, Tag,
};
use extenddb_storage::{MetadataEngine, TableEngine};

use super::{def, finish, key, scratch_engine};
use crate::MongoEngine;

const ACCOUNT: &str = "111111111111";

/// Set `control_plane_delay_seconds` to 0 in the scratch catalog, so that
/// CreateTable makes a table `ACTIVE` at once: DeleteTable refuses a table
/// that is still `CREATING`.
async fn no_delay(engine: &MongoEngine) {
    engine
        .catalog_db
        .collection::<bson::Document>("settings")
        .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
        .await
        .expect("settings");
}

/// A DeleteTable that stops after the collection drops, while the document
/// says DELETING, leaves the tags in place; the run of the remaining steps
/// that the control plane makes for such a delete removes the document and
/// the tags together, and a table created again under the name has none. The
/// stop is made by turning `stream_shards` into a view, so the stream
/// cleanup's `delete_many` on it fails.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_delete_table_keeps_tags_while_deleting() {
    let engine = scratch_engine().await;
    no_delay(&engine).await;
    let tags = vec![Tag {
        key: "team".to_owned(),
        value: "a".to_owned(),
    }];
    let input = || CreateTableInput {
        table_name: "t".to_owned(),
        key_schema: vec![key("pk", KeyType::Hash)],
        attribute_definitions: vec![def("pk", ScalarAttributeType::S)],
        ..Default::default()
    };
    let desc = engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                tags: Some(tags.clone()),
                ..input()
            },
        )
        .await
        .expect("create");
    let arn = desc.table_arn.clone();
    let delete = || {
        engine.delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: "t".to_owned(),
            },
        )
    };

    let shards = engine.data_db.collection::<bson::Document>("stream_shards");
    shards.drop().await.expect("drop stream_shards");
    engine
        .data_db
        .run_command(doc! { "create": "stream_shards", "viewOn": "none", "pipeline": [] })
        .await
        .expect("stream_shards view");
    delete()
        .await
        .expect_err("the stream cleanup fails on a view");
    let deleting = engine
        .describe_table_impl(ACCOUNT, "t")
        .await
        .expect("the document is still there");
    assert_eq!(deleting.table_status, TableStatus::Deleting);
    assert_eq!(
        engine.list_tags(&arn).await.expect("list"),
        tags,
        "the tags are readable while the table is DELETING"
    );

    shards.drop().await.expect("drop the view");
    engine
        .finish_table_delete(ACCOUNT, "t", &desc.table_id, &arn)
        .await
        .expect("the remaining steps");
    assert!(engine.describe_table_impl(ACCOUNT, "t").await.is_err());
    assert_eq!(engine.list_tags(&arn).await.expect("list"), vec![]);
    engine.create_table(ACCOUNT, input()).await.expect("again");
    assert_eq!(
        engine.list_tags(&arn).await.expect("list"),
        vec![],
        "the table created again does not inherit the tags"
    );
    finish(engine).await;
}

/// Concurrent DeleteTable calls race a CreateTable that reuses the name as
/// soon as the first delete returns. A delete re-run after a write conflict
/// must not remove the new table's document or its tags (LJMart11's review
/// of #1446: 10 of 60 trials lost the new table when the delete matched the
/// document by name alone).
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_delete_retry_spares_a_table_created_again() {
    use futures::StreamExt;
    use futures::stream::FuturesUnordered;

    let engine = scratch_engine().await;
    no_delay(&engine).await;
    let tag = |value: &str| Tag {
        key: "gen".to_owned(),
        value: value.to_owned(),
    };
    let create = |value: &str| {
        engine.create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: "r".to_owned(),
                key_schema: vec![key("pk", KeyType::Hash)],
                attribute_definitions: vec![def("pk", ScalarAttributeType::S)],
                tags: Some(vec![tag(value)]),
                ..Default::default()
            },
        )
    };
    for trial in 0..30 {
        let arn = create("old").await.expect("create").table_arn;
        let mut deletes: FuturesUnordered<_> = (0..8)
            .map(|_| {
                engine.delete_table(
                    ACCOUNT,
                    DeleteTableInput {
                        table_name: "r".to_owned(),
                    },
                )
            })
            .collect();
        // Wait for the first delete to finish, then create while the rest
        // may still be retrying.
        while let Some(result) = deletes.next().await {
            if result.is_ok() {
                break;
            }
        }
        let (created, ()) = tokio::join!(create("new"), async {
            while deletes.next().await.is_some() {}
        });
        created.expect("create again");
        let survivor = engine
            .describe_table_impl(ACCOUNT, "r")
            .await
            .unwrap_or_else(|e| panic!("trial {trial}: the new table is gone: {e:?}"));
        assert_ne!(
            survivor.table_status,
            TableStatus::Deleting,
            "trial {trial}"
        );
        assert_eq!(
            engine.list_tags(&arn).await.expect("list"),
            vec![tag("new")],
            "trial {trial}: the new table keeps its own tags"
        );
        engine
            .delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: "r".to_owned(),
                },
            )
            .await
            .expect("clean up");
    }
    finish(engine).await;
}
